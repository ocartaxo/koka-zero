package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.TopicName
import java.util.UUID

/**
 * Handler for `DescribeTopicPartitions` (API Key 75, v0 — KIP-966).
 *
 * Uses flexible [ResponseHeader.V1] and returns requested topics sorted alphabetically by `topic_name`.
 */
class DescribeTopicPartitionsApi(
    private val clusterMetadata: ClusterMetadata,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.DESCRIBE_TOPIC_PARTITIONS
    override val minVersion: Short = 0
    override val maxVersion: Short = 0

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val requestedTopicNames = reader.readCompactArray(minElementBytes = 2) {
            val name = readCompactString()
            skipTagBuffer()
            name
        }
        reader.readInt32() // response_partition_limit
        val cursorMarker = reader.readInt8()
        if (cursorMarker >= 0) {
            reader.readCompactString() // cursor.topic_name
            reader.readInt32() // cursor.partition_index
            reader.skipTagBuffer()
        }
        reader.skipTagBuffer()

        val snapshot = clusterMetadata.currentSnapshot()
        val sortedNames = requestedTopicNames.sorted()

        val describedTopics = sortedNames.map { rawName ->
            val topicMeta = snapshot.topicsByName[TopicName(rawName)]
            if (topicMeta == null) {
                DescribedTopic(
                    errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                    name = rawName,
                    topicId = ZERO_UUID,
                    isInternal = false,
                    partitions = emptyList(),
                )
            } else {
                DescribedTopic(
                    errorCode = ErrorCode.NONE,
                    name = topicMeta.name.value,
                    topicId = topicMeta.topicId,
                    isInternal = topicMeta.isInternal,
                    partitions = topicMeta.partitions,
                )
            }
        }

        return DescribeTopicPartitionsResponse(
            header = ResponseHeader.V1(header.correlationId),
            topics = describedTopics,
        )
    }

    private data class DescribedTopic(
        val errorCode: ErrorCode,
        val name: String,
        val topicId: UUID,
        val isInternal: Boolean,
        val partitions: List<PartitionMetadata>,
    )

    private data class DescribeTopicPartitionsResponse(
        override val header: ResponseHeader.V1,
        val topics: List<DescribedTopic>,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = topics.any { it.errorCode != ErrorCode.NONE }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeCompactArray(topics) { topic ->
                writeInt16(topic.errorCode.code)
                writeCompactNullableString(topic.name)
                writeUuid(topic.topicId)
                writeBoolean(topic.isInternal)
                writeCompactArray(topic.partitions) { partition ->
                    writeInt16(ErrorCode.NONE.code)
                    writeInt32(partition.partitionId.value)
                    writeInt32(partition.leaderId)
                    writeInt32(partition.leaderEpoch)
                    writeCompactArray(partition.replicas) { writeInt32(it) }
                    writeCompactArray(partition.isr) { writeInt32(it) }
                    writeCompactArray(emptyList<Int>()) { writeInt32(it) } // eligible_leader_replicas
                    writeCompactArray(emptyList<Int>()) { writeInt32(it) } // last_known_elr
                    writeCompactArray(partition.offlineReplicas) { writeInt32(it) } // offline_replicas
                    writeEmptyTagBuffer()
                }
                writeInt32(DEFAULT_TOPIC_AUTHORIZED_OPERATIONS)
                writeEmptyTagBuffer()
            }
            writer.writeInt8(-1) // next_cursor = -1 (null)
            writer.writeEmptyTagBuffer()
        }
    }

    companion object {
        private val ZERO_UUID = UUID(0L, 0L)
        private const val DEFAULT_TOPIC_AUTHORIZED_OPERATIONS: Int = 0x0000_0DF8
    }
}
