package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.raft.KRaftController
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator
import br.com.ocartaxo.kokazero.transaction.TransactionalId

/**
 * Handler for `FindCoordinator` (API Key 10, flexible versions `3..6`).
 *
 * Supports both single-key lookup (`v3`: `key` + `key_type`) and batched lookup (`v4..v6`, KIP-699:
 * `key_type` + `coordinator_keys`), lazily creating `__consumer_offsets` / `__transaction_state`
 * when needed and routing each key to the live partition leader hosting its coordinator partition.
 */
class FindCoordinatorApi(
    private val brokerId: Int,
    private val advertisedHost: String,
    private val portProvider: () -> Int,
    private val clusterMetadata: ClusterMetadata? = null,
    private val groupCoordinator: GroupCoordinator? = null,
    private val transactionCoordinator: TransactionCoordinator? = null,
    private val kraftController: KRaftController? = null,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.FIND_COORDINATOR
    override val minVersion: Short = 3
    override val maxVersion: Short = 6

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val version = header.apiVersion
        val keyType: Byte
        val keys: List<String>

        if (version <= 3) {
            val singleKey = reader.readCompactString()
            keyType = reader.readInt8()
            reader.skipTagBuffer()
            keys = listOf(singleKey)
        } else {
            keyType = reader.readInt8()
            keys = reader.readCompactArray(minElementBytes = 1) {
                readCompactString()
            }
            reader.skipTagBuffer()
        }

        val validType = keyType == KEY_TYPE_GROUP || keyType == KEY_TYPE_TRANSACTION

        val resolved = keys.map { key ->
            when {
                !validType -> CoordinatorEntry(
                    key = key,
                    nodeId = -1,
                    host = "",
                    port = -1,
                    errorCode = ErrorCode.INVALID_REQUEST,
                )
                key.isBlank() -> CoordinatorEntry(
                    key = key,
                    nodeId = -1,
                    host = "",
                    port = -1,
                    errorCode = if (keyType == KEY_TYPE_GROUP) ErrorCode.INVALID_GROUP_ID else ErrorCode.INVALID_REQUEST,
                )
                else -> resolveCoordinatorForKey(key = key, keyType = keyType)
            }
        }

        return FindCoordinatorResponse(
            header = ResponseHeader.V1(header.correlationId),
            apiVersion = version,
            coordinators = resolved,
        )
    }

    private suspend fun resolveCoordinatorForKey(
        key: String,
        keyType: Byte,
    ): CoordinatorEntry {
        val targetLeaderId: Int = when (keyType) {
            KEY_TYPE_GROUP -> {
                val gc = groupCoordinator
                if (gc == null) {
                    brokerId
                } else {
                    val topicMeta = gc.ensureOffsetsTopicExists()
                        ?: return unavailableEntry(key, "Offsets topic __consumer_offsets is not yet available")
                    val partitionId = GroupCoordinator.partitionForGroup(
                        groupId = GroupId(key),
                        numPartitions = topicMeta.partitions.size,
                    )
                    val partMeta = topicMeta.findPartition(partitionId)
                    val leader = partMeta?.leaderId ?: -1
                    if (leader < 0) {
                        return unavailableEntry(key, "No active leader for __consumer_offsets-${partitionId.value}")
                    }
                    leader
                }
            }
            KEY_TYPE_TRANSACTION -> {
                val tc = transactionCoordinator
                if (tc == null) {
                    brokerId
                } else {
                    val topicMeta = tc.ensureTransactionStateTopicExists()
                        ?: return unavailableEntry(key, "Transaction state topic __transaction_state is not yet available")
                    val partitionId = TransactionCoordinator.partitionForTransactionalId(
                        transactionalId = TransactionalId(key),
                        numPartitions = topicMeta.partitions.size,
                    )
                    val partMeta = topicMeta.findPartition(partitionId)
                    val leader = partMeta?.leaderId ?: -1
                    if (leader < 0) {
                        return unavailableEntry(key, "No active leader for __transaction_state-${partitionId.value}")
                    }
                    leader
                }
            }
            else -> return CoordinatorEntry(
                key = key,
                nodeId = -1,
                host = "",
                port = -1,
                errorCode = ErrorCode.INVALID_REQUEST,
            )
        }

        val endpoint = resolveLeaderEndpoint(targetLeaderId)
            ?: return unavailableEntry(key, "Coordinator broker $targetLeaderId is currently unavailable or fenced")

        return CoordinatorEntry(
            key = key,
            nodeId = targetLeaderId,
            host = endpoint.first,
            port = endpoint.second,
            errorCode = ErrorCode.NONE,
        )
    }

    private fun resolveLeaderEndpoint(targetLeaderId: Int): Pair<String, Int>? {
        val registered = clusterMetadata?.currentSnapshot()?.brokersById?.get(targetLeaderId)
        if (registered != null) {
            if (registered.fenced || registered.port <= 0) return null
            return registered.host to registered.port
        }
        if (targetLeaderId == brokerId) {
            val port = portProvider()
            if (port > 0) return advertisedHost to port
        }
        return kraftController?.resolveBrokerEndpoint(targetLeaderId)
    }

    private fun unavailableEntry(key: String, message: String): CoordinatorEntry =
        CoordinatorEntry(
            key = key,
            nodeId = -1,
            host = "",
            port = -1,
            errorCode = ErrorCode.COORDINATOR_NOT_AVAILABLE,
            errorMessage = message,
        )

    private data class CoordinatorEntry(
        val key: String,
        val nodeId: Int,
        val host: String,
        val port: Int,
        val errorCode: ErrorCode,
        val errorMessage: String? = null,
    )

    private data class FindCoordinatorResponse(
        override val header: ResponseHeader.V1,
        val apiVersion: Short,
        val coordinators: List<CoordinatorEntry>,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = coordinators.any { it.errorCode != ErrorCode.NONE }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            if (apiVersion <= 3) {
                val single = coordinators.firstOrNull() ?: CoordinatorEntry(
                    key = "",
                    nodeId = -1,
                    host = "",
                    port = -1,
                    errorCode = ErrorCode.INVALID_REQUEST,
                )
                writer.writeInt16(single.errorCode.code)
                writer.writeCompactNullableString(single.errorMessage)
                writer.writeInt32(single.nodeId)
                writer.writeCompactString(single.host)
                writer.writeInt32(single.port)
                writer.writeEmptyTagBuffer()
            } else {
                writer.writeCompactArray(coordinators) { entry ->
                    writer.writeCompactString(entry.key)
                    writer.writeInt32(entry.nodeId)
                    writer.writeCompactString(entry.host)
                    writer.writeInt32(entry.port)
                    writer.writeInt16(entry.errorCode.code)
                    writer.writeCompactNullableString(entry.errorMessage)
                    writer.writeEmptyTagBuffer()
                }
                writer.writeEmptyTagBuffer()
            }
        }
    }

    companion object {
        const val KEY_TYPE_GROUP: Byte = 0
        const val KEY_TYPE_TRANSACTION: Byte = 1
    }
}
