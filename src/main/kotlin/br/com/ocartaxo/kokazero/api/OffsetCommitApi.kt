package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.coordinator.PartitionOffsetCommitInput
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName

/**
 * Handler for `OffsetCommit` (API Key 8, flexible versions `8..9`).
 *
 * Validates group membership / generation and durably appends committed offset records
 * to the internal compacted topic `__consumer_offsets`.
 */
class OffsetCommitApi(
    private val groupCoordinator: GroupCoordinator,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.OFFSET_COMMIT
    override val minVersion: Short = 8
    override val maxVersion: Short = 9

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val groupId = reader.readCompactString()
        val generationIdOrMemberEpoch = reader.readInt32()
        val memberId = reader.readCompactString()
        val groupInstanceId = reader.readCompactNullableString()

        val topicRequests = reader.readCompactArray(minElementBytes = 3) {
            val topicName = readCompactString()
            val partitions = readCompactArray(minElementBytes = 18) {
                val partitionIndex = readInt32()
                val committedOffset = readInt64()
                val committedLeaderEpoch = readInt32()
                val committedMetadata = readCompactNullableString()
                skipTagBuffer()
                PartitionCommitWire(
                    partitionIndex = partitionIndex,
                    committedOffset = committedOffset,
                    committedLeaderEpoch = committedLeaderEpoch,
                    committedMetadata = committedMetadata,
                )
            }
            skipTagBuffer()
            TopicCommitWire(
                topicName = topicName,
                partitions = partitions,
            )
        }
        reader.skipTagBuffer()

        val flatInputs = buildList {
            for (topicReq in topicRequests) {
                val topic = TopicName(topicReq.topicName)
                for (part in topicReq.partitions) {
                    add(
                        PartitionOffsetCommitInput(
                            topic = topic,
                            partition = PartitionId(part.partitionIndex),
                            committedOffset = part.committedOffset,
                            committedLeaderEpoch = part.committedLeaderEpoch,
                            committedMetadata = part.committedMetadata,
                        ),
                    )
                }
            }
        }

        val commitResults = groupCoordinator.commitOffsets(
            groupId = GroupId(groupId),
            generationIdOrMemberEpoch = generationIdOrMemberEpoch,
            memberId = memberId,
            groupInstanceId = groupInstanceId,
            partitions = flatInputs,
        )

        var cursor = 0
        val topicResponses = topicRequests.map { topicReq ->
            val partResponses = topicReq.partitions.map {
                val res = commitResults[cursor++]
                PartitionCommitWireResponse(
                    partitionIndex = res.partition.value,
                    errorCode = res.errorCode,
                )
            }
            TopicCommitWireResponse(
                topicName = topicReq.topicName,
                partitions = partResponses,
            )
        }

        return OffsetCommitResponse(
            header = ResponseHeader.V1(header.correlationId),
            topics = topicResponses,
        )
    }

    private data class PartitionCommitWire(
        val partitionIndex: Int,
        val committedOffset: Long,
        val committedLeaderEpoch: Int,
        val committedMetadata: String?,
    )

    private data class TopicCommitWire(
        val topicName: String,
        val partitions: List<PartitionCommitWire>,
    )

    private data class PartitionCommitWireResponse(
        val partitionIndex: Int,
        val errorCode: ErrorCode,
    )

    private data class TopicCommitWireResponse(
        val topicName: String,
        val partitions: List<PartitionCommitWireResponse>,
    )

    private data class OffsetCommitResponse(
        override val header: ResponseHeader.V1,
        val topics: List<TopicCommitWireResponse>,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = topics.any { topic -> topic.partitions.any { it.errorCode != ErrorCode.NONE } }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeCompactArray(topics) { topic ->
                writer.writeCompactString(topic.topicName)
                writer.writeCompactArray(topic.partitions) { part ->
                    writer.writeInt32(part.partitionIndex)
                    writer.writeInt16(part.errorCode.code)
                    writer.writeEmptyTagBuffer()
                }
                writer.writeEmptyTagBuffer()
            }
            writer.writeEmptyTagBuffer()
        }
    }
}
