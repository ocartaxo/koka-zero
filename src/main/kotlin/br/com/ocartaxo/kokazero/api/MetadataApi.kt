package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.metadata.RegisteredBroker
import br.com.ocartaxo.kokazero.metadata.TopicMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.raft.KRaftController
import br.com.ocartaxo.kokazero.storage.TopicName
import java.util.UUID

/**
 * Handler for `Metadata` (API Key 3, flexible versions `9..12`).
 *
 * Exposes live multi-broker topology, active KRaft controller identity, and lock-free topic/partition
 * metadata (`leader_id`, `leader_epoch`, `replicas`, `isr`, `offline_replicas`) for standard Kafka client discovery.
 */
class MetadataApi(
    private val clusterMetadata: ClusterMetadata,
    private val brokerId: Int,
    private val advertisedHost: String,
    private val portProvider: () -> Int,
    private val clusterId: String = DEFAULT_CLUSTER_ID,
    private val kraftController: KRaftController? = null,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.METADATA
    override val minVersion: Short = 9
    override val maxVersion: Short = 12

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val version = header.apiVersion
        val requestedTopics = reader.readCompactNullableArray(minElementBytes = 2) {
            val topicId = if (version >= 10) readUuid() else ZERO_UUID
            val name = readCompactNullableString()
            skipTagBuffer()
            RequestedTopicQuery(topicId = topicId, name = name)
        }
        reader.readBoolean() // allow_auto_topic_creation
        val includeClusterAuthOps = if (version in 9..10) reader.readBoolean() else false
        val includeTopicAuthOps = reader.readBoolean()
        reader.skipTagBuffer()

        val snapshot = clusterMetadata.currentSnapshot()
        val topicOps = if (includeTopicAuthOps) ALLOWED_OPERATIONS else OMITTED_AUTHORIZED_OPERATIONS
        val clusterOps = if (includeClusterAuthOps) ALLOWED_OPERATIONS else OMITTED_AUTHORIZED_OPERATIONS

        val resolvedTopics = if (requestedTopics == null) {
            snapshot.topicsByName.values
                .filterNot { it.isInternal }
                .sortedBy { it.name.value }
                .map { it.toTopicView(topicOps) }
        } else {
            requestedTopics.map { query ->
                resolveQueriedTopic(query, snapshot.topicsByName, snapshot.topicsById, topicOps)
            }
        }

        val brokersById = LinkedHashMap<Int, RegisteredBroker>()
        for (broker in snapshot.liveBrokers()) {
            brokersById[broker.nodeId] = broker
        }
        val localPort = portProvider()
        brokersById.putIfAbsent(
            brokerId,
            RegisteredBroker(
                nodeId = brokerId,
                host = advertisedHost,
                port = localPort,
            ),
        )
        val advertisedBrokers = brokersById.values.sortedBy { it.nodeId }
        val activeControllerId = kraftController?.currentLeaderId() ?: brokerId

        return MetadataResponse(
            header = ResponseHeader.V1(header.correlationId),
            apiVersion = version,
            brokers = advertisedBrokers,
            controllerId = activeControllerId,
            clusterId = clusterId,
            topics = resolvedTopics,
            clusterAuthorizedOperations = clusterOps,
        )
    }

    private fun resolveQueriedTopic(
        query: RequestedTopicQuery,
        byName: Map<TopicName, TopicMetadata>,
        byId: Map<UUID, TopicMetadata>,
        topicAuthorizedOps: Int,
    ): MetadataTopicView {
        if (query.topicId != ZERO_UUID && query.name.isNullOrEmpty()) {
            val foundById = byId[query.topicId]
            return if (foundById != null) {
                foundById.toTopicView(topicAuthorizedOps)
            } else {
                MetadataTopicView(
                    errorCode = ErrorCode.UNKNOWN_TOPIC_ID,
                    name = null,
                    topicId = query.topicId,
                    isInternal = false,
                    partitions = emptyList(),
                    topicAuthorizedOperations = OMITTED_AUTHORIZED_OPERATIONS,
                )
            }
        }

        val rawName = query.name.orEmpty()
        val foundByName = byName[TopicName(rawName)]
        return if (foundByName != null) {
            foundByName.toTopicView(topicAuthorizedOps)
        } else {
            MetadataTopicView(
                errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                name = rawName,
                topicId = ZERO_UUID,
                isInternal = false,
                partitions = emptyList(),
                topicAuthorizedOperations = OMITTED_AUTHORIZED_OPERATIONS,
            )
        }
    }

    private fun TopicMetadata.toTopicView(topicAuthorizedOps: Int): MetadataTopicView =
        MetadataTopicView(
            errorCode = ErrorCode.NONE,
            name = name.value,
            topicId = topicId,
            isInternal = isInternal,
            partitions = partitions,
            topicAuthorizedOperations = topicAuthorizedOps,
        )

    private data class RequestedTopicQuery(
        val topicId: UUID,
        val name: String?,
    )

    private data class MetadataTopicView(
        val errorCode: ErrorCode,
        val name: String?,
        val topicId: UUID,
        val isInternal: Boolean,
        val partitions: List<PartitionMetadata>,
        val topicAuthorizedOperations: Int,
    )

    private data class MetadataResponse(
        override val header: ResponseHeader.V1,
        val apiVersion: Short,
        val brokers: List<RegisteredBroker>,
        val controllerId: Int,
        val clusterId: String,
        val topics: List<MetadataTopicView>,
        val clusterAuthorizedOperations: Int,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = topics.any { it.errorCode != ErrorCode.NONE }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeCompactArray(brokers) { broker ->
                writeInt32(broker.nodeId)
                writeCompactString(broker.host)
                writeInt32(broker.port)
                writeCompactNullableString(null) // rack
                writeEmptyTagBuffer()
            }
            writer.writeCompactNullableString(clusterId)
            writer.writeInt32(controllerId)

            writer.writeCompactArray(topics) { topic ->
                writeInt16(topic.errorCode.code)
                writeCompactNullableString(topic.name)
                if (apiVersion >= 10) {
                    writeUuid(topic.topicId)
                }
                writeBoolean(topic.isInternal)
                writeCompactArray(topic.partitions) { partition ->
                    writeInt16(ErrorCode.NONE.code)
                    writeInt32(partition.partitionId.value)
                    writeInt32(partition.leaderId)
                    writeInt32(partition.leaderEpoch)
                    writeCompactArray(partition.replicas) { writeInt32(it) }
                    writeCompactArray(partition.isr) { writeInt32(it) }
                    writeCompactArray(partition.offlineReplicas) { writeInt32(it) }
                    writeEmptyTagBuffer()
                }
                writeInt32(topic.topicAuthorizedOperations)
                writeEmptyTagBuffer()
            }

            if (apiVersion in 9..10) {
                writer.writeInt32(clusterAuthorizedOperations)
            }
            writer.writeEmptyTagBuffer()
        }
    }

    companion object {
        const val DEFAULT_CLUSTER_ID: String = "koka-zero-cluster"
        private const val OMITTED_AUTHORIZED_OPERATIONS: Int = Int.MIN_VALUE
        private const val ALLOWED_OPERATIONS: Int = 0x0000_0DF8
        private val ZERO_UUID = UUID(0L, 0L)
    }
}
