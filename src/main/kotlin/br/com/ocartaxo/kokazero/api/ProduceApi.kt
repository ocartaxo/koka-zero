package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.MetadataSnapshot
import br.com.ocartaxo.kokazero.metadata.TopicMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.CorruptRecordBatchException
import br.com.ocartaxo.kokazero.storage.InvalidTopicPartitionException
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.TopicName

/**
 * Handler for `Produce` (API Key 0, flexible versions `9..11`).
 *
 * Performs a lock-free two-stage validation against the current [ClusterMetadata] snapshot:
 * 1. Topic existence & internal-topic protection (`__cluster_metadata` is rejected with [ErrorCode.INVALID_TOPIC_EXCEPTION]).
 * 2. Partition existence within the resolved [TopicMetadata] ([ErrorCode.UNKNOWN_TOPIC_OR_PARTITION] with `-1` offsets
 *    without touching the filesystem).
 *
 * Validated `RecordBatch` v2 payloads are appended asynchronously via [PartitionLogStore], assigning sequential
 * partition offsets and recalculating Castagnoli `CRC32C` checksums before writing to `.log` segments.
 */
class ProduceApi(
    private val clusterMetadata: ClusterMetadata,
    private val logStore: PartitionLogStore,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.PRODUCE
    override val minVersion: Short = 9
    override val maxVersion: Short = 11

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        reader.readCompactNullableString() // transactional_id
        reader.readInt16() // acks
        reader.readInt32() // timeout_ms

        val topicRequests = reader.readCompactArray(minElementBytes = 3) {
            val topicName = readCompactString()
            val partitions = readCompactArray(minElementBytes = 6) {
                val partitionIndex = readInt32()
                val recordsBytes = readCompactNullableBytes()
                skipTagBuffer()
                PartitionProduceRequest(
                    partitionIndex = partitionIndex,
                    recordsBytes = recordsBytes,
                )
            }
            skipTagBuffer()
            TopicProduceRequest(
                name = topicName,
                partitions = partitions,
            )
        }
        reader.skipTagBuffer()

        val snapshot = clusterMetadata.currentSnapshot()
        val topicResponses = ArrayList<TopicProduceResult>(topicRequests.size)

        for (topicReq in topicRequests) {
            topicResponses.add(processTopicProduce(topicReq, snapshot))
        }

        return ProduceResponse(
            header = ResponseHeader.V1(header.correlationId),
            topics = topicResponses,
        )
    }

    private suspend fun processTopicProduce(
        topicReq: TopicProduceRequest,
        snapshot: MetadataSnapshot,
    ): TopicProduceResult {
        val rawTopicName = topicReq.name

        if (rawTopicName == ClusterMetadata.METADATA_TOPIC.value) {
            return TopicProduceResult(
                name = rawTopicName,
                partitions = topicReq.partitions.map { part ->
                    PartitionProduceResult.failure(
                        partitionIndex = part.partitionIndex,
                        errorCode = ErrorCode.INVALID_TOPIC_EXCEPTION,
                        errorMessage = "Cannot produce directly to internal metadata topic '$rawTopicName'",
                    )
                },
            )
        }

        // Stage 1: Validate topic existence in ClusterMetadata without touching disk
        val topicMeta = snapshot.topicsByName[TopicName(rawTopicName)]
            ?: return TopicProduceResult(
                name = rawTopicName,
                partitions = topicReq.partitions.map { part ->
                    PartitionProduceResult.failure(
                        partitionIndex = part.partitionIndex,
                        errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                        errorMessage = "Unknown topic '$rawTopicName'",
                    )
                },
            )

        // Stage 2: Validate each partition and append valid RecordBatch payloads
        val partitionResults = ArrayList<PartitionProduceResult>(topicReq.partitions.size)
        for (partReq in topicReq.partitions) {
            partitionResults.add(processPartitionProduce(topicMeta, partReq))
        }

        return TopicProduceResult(
            name = rawTopicName,
            partitions = partitionResults,
        )
    }

    private suspend fun processPartitionProduce(
        topicMeta: TopicMetadata,
        partReq: PartitionProduceRequest,
    ): PartitionProduceResult {
        val partitionId = PartitionId(partReq.partitionIndex)
        val partitionMeta = topicMeta.findPartition(partitionId)
            ?: return PartitionProduceResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                errorMessage = "Unknown partition ${topicMeta.name.value}-${partReq.partitionIndex}",
            )

        val rawBytes = partReq.recordsBytes
        if (rawBytes == null || rawBytes.isEmpty()) {
            return PartitionProduceResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.CORRUPT_MESSAGE,
                errorMessage = "Empty or null RecordBatch payload for ${topicMeta.name.value}-${partReq.partitionIndex}",
            )
        }

        return try {
            val appendResult = logStore.append(
                topic = topicMeta.name,
                partition = partitionMeta.partitionId,
                rawRecordsBytes = rawBytes,
            )
            PartitionProduceResult(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.NONE,
                baseOffset = appendResult.baseOffset.value,
                logAppendTimeMs = NO_TIMESTAMP,
                logStartOffset = DEFAULT_LOG_START_OFFSET,
                errorMessage = null,
            )
        } catch (e: CorruptRecordBatchException) {
            PartitionProduceResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.CORRUPT_MESSAGE,
                errorMessage = e.message,
            )
        } catch (e: InvalidTopicPartitionException) {
            PartitionProduceResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.INVALID_TOPIC_EXCEPTION,
                errorMessage = e.message,
            )
        }
    }

    private class PartitionProduceRequest(
        val partitionIndex: Int,
        val recordsBytes: ByteArray?,
    )

    private class TopicProduceRequest(
        val name: String,
        val partitions: List<PartitionProduceRequest>,
    )

    private data class PartitionProduceResult(
        val partitionIndex: Int,
        val errorCode: ErrorCode,
        val baseOffset: Long,
        val logAppendTimeMs: Long,
        val logStartOffset: Long,
        val errorMessage: String?,
    ) {
        companion object {
            fun failure(
                partitionIndex: Int,
                errorCode: ErrorCode,
                errorMessage: String?,
            ): PartitionProduceResult = PartitionProduceResult(
                partitionIndex = partitionIndex,
                errorCode = errorCode,
                baseOffset = INVALID_OFFSET,
                logAppendTimeMs = NO_TIMESTAMP,
                logStartOffset = INVALID_OFFSET,
                errorMessage = errorMessage,
            )
        }
    }

    private data class TopicProduceResult(
        val name: String,
        val partitions: List<PartitionProduceResult>,
    )

    private data class ProduceResponse(
        override val header: ResponseHeader.V1,
        val topics: List<TopicProduceResult>,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = topics.any { topic -> topic.partitions.any { it.errorCode != ErrorCode.NONE } }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeCompactArray(topics) { topic ->
                writeCompactString(topic.name)
                writeCompactArray(topic.partitions) { part ->
                    writeInt32(part.partitionIndex)
                    writeInt16(part.errorCode.code)
                    writeInt64(part.baseOffset)
                    writeInt64(part.logAppendTimeMs)
                    writeInt64(part.logStartOffset)
                    writeCompactArray(emptyList<Unit>()) {} // record_errors
                    writeCompactNullableString(part.errorMessage)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writer.writeInt32(0) // throttle_time_ms (encoded AFTER responses in ProduceResponse)
            writer.writeEmptyTagBuffer()
        }
    }

    companion object {
        private const val INVALID_OFFSET: Long = -1L
        private const val NO_TIMESTAMP: Long = -1L
        private const val DEFAULT_LOG_START_OFFSET: Long = 0L
    }
}
