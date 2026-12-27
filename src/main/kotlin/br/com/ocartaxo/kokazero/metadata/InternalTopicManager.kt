package br.com.ocartaxo.kokazero.metadata

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.raft.InterBrokerRpcClient
import br.com.ocartaxo.kokazero.raft.KRaftController
import br.com.ocartaxo.kokazero.raft.NotControllerException
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import java.util.UUID

/**
 * Coordinates lazy, replicated creation of internal Kafka topics (`__consumer_offsets`,
 * `__transaction_state`) across a single-node or multi-broker KRaft cluster.
 */
class InternalTopicManager(
    private val brokerId: Int,
    private val clusterMetadata: ClusterMetadata,
    private val kraftController: KRaftController? = null,
    private val rpcClient: InterBrokerRpcClient? = null,
) {
    private val creationMutex = Mutex()

    suspend fun ensureInternalTopic(
        topicName: TopicName,
        numPartitions: Int,
        desiredReplicationFactor: Short,
        uuidSeedPrefix: String = "",
    ): TopicMetadata? {
        clusterMetadata.getTopic(topicName)?.let { return it }

        return creationMutex.withLock {
            clusterMetadata.getTopic(topicName)?.let { return@withLock it }

            val controller = kraftController
            if (controller == null || controller.isSingleNodeQuorum()) {
                return@withLock createSingleNodeInternalTopic(
                    topicName = topicName,
                    numPartitions = numPartitions,
                    uuidSeedPrefix = uuidSeedPrefix,
                )
            }

            val activeLeaderId = controller.currentLeaderId() ?: return@withLock null
            val liveBrokerIds = clusterMetadata.currentSnapshot()
                .liveBrokers()
                .map { it.nodeId }
                .sorted()

            val voterCount = controller.quorumVoters().size.coerceAtLeast(1)
            val effectiveRf = resolveEffectiveReplicationFactor(
                desiredReplicationFactor = desiredReplicationFactor,
                voterCount = voterCount,
                liveBrokerCount = liveBrokerIds.size,
            ) ?: return@withLock null
            if (controller.isControllerLeader()) {
                val topicId = deterministicTopicId(topicName, uuidSeedPrefix)
                val partitions = buildRoundRobinPartitions(
                    topicName = topicName,
                    topicId = topicId,
                    numPartitions = numPartitions,
                    replicationFactor = effectiveRf,
                    liveBrokerIds = liveBrokerIds,
                )
                return@withLock try {
                    clusterMetadata.registerTopic(
                        name = topicName,
                        topicId = topicId,
                        partitions = partitions,
                    )
                } catch (_: TopicAlreadyExistsException) {
                    clusterMetadata.getTopic(topicName)
                } catch (_: NotControllerException) {
                    clusterMetadata.getTopic(topicName)
                }
            }

            val leaderEndpoint = controller.resolveBrokerEndpoint(activeLeaderId) ?: return@withLock null
            val client = rpcClient ?: return@withLock null

            val respReader = client.sendFlexibleRequest(
                host = leaderEndpoint.first,
                port = leaderEndpoint.second,
                lane = InterBrokerRpcClient.ChannelLane.CONTROL,
                apiKey = ApiKey.CREATE_TOPICS,
                apiVersion = 7,
                timeoutMs = DEFAULT_CREATE_RPC_TIMEOUT_MS,
            ) {
                writeCompactArray(listOf(Unit)) {
                    writeCompactString(topicName.value)
                    writeInt32(numPartitions)
                    writeInt16(effectiveRf.toShort())
                    writeCompactArray(emptyList<Unit>()) {} // manual assignments
                    writeCompactArray(emptyList<Unit>()) {} // configs
                    writeEmptyTagBuffer()
                }
                writeInt32(DEFAULT_CREATE_RPC_TIMEOUT_MS.toInt())
                writeBoolean(false) // validate_only
                writeEmptyTagBuffer()
            } ?: return@withLock clusterMetadata.getTopic(topicName)

            respReader.readInt32() // throttle_time_ms
            val createdResults = respReader.readCompactArray(minElementBytes = 10) {
                readCompactString() // name
                readUuid() // topic_id
                val err = ErrorCode.fromCode(readInt16()) ?: ErrorCode.UNKNOWN_SERVER_ERROR
                readCompactNullableString() // error_message
                readInt32() // num_partitions
                readInt16() // replication_factor
                readCompactArray { skipTagBuffer() } // configs
                skipTagBuffer()
                err
            }
            respReader.skipTagBuffer()

            val err = createdResults.firstOrNull() ?: ErrorCode.UNKNOWN_SERVER_ERROR
            if (err != ErrorCode.NONE && err != ErrorCode.TOPIC_ALREADY_EXISTS) {
                return@withLock clusterMetadata.getTopic(topicName)
            }

            clusterMetadata.getTopic(topicName)?.let { return@withLock it }

            withTimeoutOrNull(DEFAULT_METADATA_SYNC_WAIT_MS) {
                clusterMetadata.snapshot.first { it.topicsByName.containsKey(topicName) }
            }
            clusterMetadata.getTopic(topicName)
        }
    }

    private suspend fun createSingleNodeInternalTopic(
        topicName: TopicName,
        numPartitions: Int,
        uuidSeedPrefix: String,
    ): TopicMetadata {
        val topicId = deterministicTopicId(topicName, uuidSeedPrefix)
        val partitions = (0 until numPartitions).map { idx ->
            PartitionMetadata(
                partitionId = PartitionId(idx),
                topicId = topicId,
                leaderId = brokerId,
                leaderEpoch = 0,
                partitionEpoch = 0,
                replicas = listOf(brokerId),
                isr = listOf(brokerId),
            )
        }
        return try {
            clusterMetadata.registerTopic(
                name = topicName,
                topicId = topicId,
                partitions = partitions,
            )
        } catch (_: TopicAlreadyExistsException) {
            clusterMetadata.getTopic(topicName)
                ?: TopicMetadata(topicId = topicId, name = topicName, partitions = partitions)
        }
    }

    private fun buildRoundRobinPartitions(
        topicName: TopicName,
        topicId: UUID,
        numPartitions: Int,
        replicationFactor: Int,
        liveBrokerIds: List<Int>,
    ): List<PartitionMetadata> {
        val startOffset = (topicName.value.hashCode() and Int.MAX_VALUE) % liveBrokerIds.size
        return (0 until numPartitions).map { idx ->
            val leaderIdxInPool = (startOffset + idx) % liveBrokerIds.size
            val replicas = (0 until replicationFactor).map { step ->
                liveBrokerIds[(leaderIdxInPool + step) % liveBrokerIds.size]
            }
            PartitionMetadata(
                partitionId = PartitionId(idx),
                topicId = topicId,
                leaderId = replicas.first(),
                leaderEpoch = 0,
                partitionEpoch = 0,
                replicas = replicas,
                isr = replicas,
            )
        }
    }

    private fun deterministicTopicId(topicName: TopicName, uuidSeedPrefix: String): UUID =
        UUID.nameUUIDFromBytes((uuidSeedPrefix + topicName.value).encodeToByteArray())

    companion object {
        private const val DEFAULT_CREATE_RPC_TIMEOUT_MS: Long = 3_000L
        private const val DEFAULT_METADATA_SYNC_WAIT_MS: Long = 2_000L

        /**
         * Resolves the effective replication factor for lazy internal topic creation.
         *
         * Requiring a KRaft majority (`(voterCount / 2) + 1`, capped by `desiredReplicationFactor`)
         * preserves full `RF=3` on healthy 3-node clusters and blocks premature `RF=1` creation during
         * bootstrap, while allowing degraded-but-quorum-healthy clusters (e.g., 2 of 3 brokers live)
         * to create `__consumer_offsets` / `__transaction_state` at `RF=2` instead of returning
         * `COORDINATOR_NOT_AVAILABLE` indefinitely.
         */
        internal fun resolveEffectiveReplicationFactor(
            desiredReplicationFactor: Short,
            voterCount: Int,
            liveBrokerCount: Int,
        ): Int? {
            if (liveBrokerCount <= 0) return null
            val desiredRf = desiredReplicationFactor.toInt().coerceAtLeast(1)
            val normalizedVoters = voterCount.coerceAtLeast(1)
            val quorumMajority = (normalizedVoters / 2) + 1
            val minRequiredLive = minOf(desiredRf, quorumMajority)
            if (liveBrokerCount < minRequiredLive) {
                return null
            }
            return desiredRf.coerceIn(1, liveBrokerCount)
        }
    }
}
