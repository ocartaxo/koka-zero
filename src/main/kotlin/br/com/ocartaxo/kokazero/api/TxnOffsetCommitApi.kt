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
 * Handler for `TxnOffsetCommit` (API Key 28, flexible versions `3..4`).
 *
 * Appends transactional consumer offsets into `__consumer_offsets` with `acks = -1`,
 * keeping them pending until `WriteTxnMarkers` (`COMMIT` or `ABORT`) arrives from the
 * `TransactionCoordinator`.
 */
class TxnOffsetCommitApi(
    private val groupCoordinator: GroupCoordinator,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.TXN_OFFSET_COMMIT
    override val minVersion: Short = 3
    override val maxVersion: Short = 4

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val transactionalId = reader.readCompactString()
        val groupId = reader.readCompactString()
        val producerId = reader.readInt64()
        val producerEpoch = reader.readInt16()
        val generationId = reader.readInt32()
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
                PartitionTxnCommitWire(
                    partitionIndex = partitionIndex,
                    committedOffset = committedOffset,
                    committedLeaderEpoch = committedLeaderEpoch,
                    committedMetadata = committedMetadata,
                )
            }
            skipTagBuffer()
            TopicTxnCommitWire(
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

        val commitResults = groupCoordinator.commitTransactionalOffsets(
            transactionalIdRaw = transactionalId,
            groupId = GroupId(groupId),
            producerId = producerId,
            producerEpoch = producerEpoch,
            generationId = generationId,
            memberId = memberId,
            groupInstanceId = groupInstanceId,
            partitions = flatInputs,
        )

        var cursor = 0
        val topicResponses = topicRequests.map { topicReq ->
            val partResponses = topicReq.partitions.map {
                val res = commitResults[cursor++]
                PartitionTxnCommitWireResponse(
                    partitionIndex = res.partition.value,
                    errorCode = res.errorCode,
                )
            }
            TopicTxnCommitWireResponse(
                topicName = topicReq.topicName,
                partitions = partResponses,
            )
        }

        return TxnOffsetCommitResponse(
            header = ResponseHeader.V1(header.correlationId),
            topics = topicResponses,
        )
    }

    private data class PartitionTxnCommitWire(
        val partitionIndex: Int,
        val committedOffset: Long,
        val committedLeaderEpoch: Int,
        val committedMetadata: String?,
    )

    private data class TopicTxnCommitWire(
        val topicName: String,
        val partitions: List<PartitionTxnCommitWire>,
    )

    private data class PartitionTxnCommitWireResponse(
        val partitionIndex: Int,
        val errorCode: ErrorCode,
    )

    private data class TopicTxnCommitWireResponse(
        val topicName: String,
        val partitions: List<PartitionTxnCommitWireResponse>,
    )

    private data class TxnOffsetCommitResponse(
        override val header: ResponseHeader.V1,
        val topics: List<TopicTxnCommitWireResponse>,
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
