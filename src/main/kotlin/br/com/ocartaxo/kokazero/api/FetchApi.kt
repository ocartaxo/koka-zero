package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.TopicMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.CorruptRecordBatchException
import br.com.ocartaxo.kokazero.storage.InvalidTopicPartitionException
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.LogReadResult
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import java.util.UUID

/**
 * Handler for `Fetch` (API Key 1, flexible versions `13..16`, KIP-516 UUID-based & KIP-903 `v15+` aware).
 *
 * Resolves topics lock-free by `topic_id` ([UUID]) via [ClusterMetadata]:
 * - Empty `topics` list returns immediately with `error_code = 0` and an empty `responses` array.
 * - Unknown `topic_id` returns [ErrorCode.UNKNOWN_TOPIC_ID] (`100`) per requested partition.
 * - Known `topic_id` with unknown partition index returns [ErrorCode.UNKNOWN_TOPIC_OR_PARTITION] (`3`).
 * - Valid partitions stream sequential `RecordBatch` v2 frames directly from [PartitionLogStore] bounded by
 *   `fetch_offset`, `partition_max_bytes`, and the request-level `max_bytes` budget.
 */
class FetchApi(
    private val clusterMetadata: ClusterMetadata,
    private val logStore: PartitionLogStore,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.FETCH
    override val minVersion: Short = 13
    override val maxVersion: Short = 16

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        if (header.apiVersion <= 14) {
            reader.readInt32() // replica_id (deprecated inline in v15+, moved to tagged ReplicaState)
        }
        reader.readInt32() // max_wait_ms
        reader.readInt32() // min_bytes
        val requestMaxBytes = reader.readInt32().coerceAtLeast(0)
        reader.readInt8() // isolation_level
        reader.readInt32() // session_id
        reader.readInt32() // session_epoch

        val topicRequests = reader.readCompactArray(minElementBytes = 18) {
            val topicId = readUuid()
            val partitions = readCompactArray(minElementBytes = 33) {
                val partitionIndex = readInt32()
                readInt32() // current_leader_epoch
                val fetchOffset = readInt64()
                readInt32() // last_fetched_epoch
                readInt64() // log_start_offset
                val partitionMaxBytes = readInt32()
                skipTagBuffer()
                PartitionFetchRequest(
                    partitionIndex = partitionIndex,
                    fetchOffset = fetchOffset,
                    partitionMaxBytes = partitionMaxBytes,
                )
            }
            skipTagBuffer()
            TopicFetchRequest(
                topicId = topicId,
                partitions = partitions,
            )
        }

        // forgotten_topics_data
        reader.readCompactArray(minElementBytes = 18) {
            readUuid()
            readCompactArray(minElementBytes = 4) { readInt32() }
            skipTagBuffer()
        }
        reader.readCompactString() // rack_id
        reader.skipTagBuffer()

        if (topicRequests.isEmpty()) {
            return FetchResponse(
                header = ResponseHeader.V1(header.correlationId),
                responses = emptyList(),
            )
        }

        val snapshot = clusterMetadata.currentSnapshot()
        var remainingBytesBudget = requestMaxBytes
        val topicResponses = ArrayList<TopicFetchResult>(topicRequests.size)

        for (topicReq in topicRequests) {
            val topicMeta = snapshot.topicsById[topicReq.topicId]
            if (topicMeta == null) {
                topicResponses.add(
                    TopicFetchResult(
                        topicId = topicReq.topicId,
                        partitions = topicReq.partitions.map { part ->
                            PartitionFetchResult.failure(
                                partitionIndex = part.partitionIndex,
                                errorCode = ErrorCode.UNKNOWN_TOPIC_ID,
                            )
                        },
                    ),
                )
                continue
            }

            val partitionResults = ArrayList<PartitionFetchResult>(topicReq.partitions.size)
            for (partReq in topicReq.partitions) {
                val result = fetchSinglePartition(
                    topicMeta = topicMeta,
                    partReq = partReq,
                    remainingRequestBudget = remainingBytesBudget,
                )
                remainingBytesBudget = (remainingBytesBudget - result.bytesRead).coerceAtLeast(0)
                partitionResults.add(result)
            }

            topicResponses.add(
                TopicFetchResult(
                    topicId = topicReq.topicId,
                    partitions = partitionResults,
                ),
            )
        }

        return FetchResponse(
            header = ResponseHeader.V1(header.correlationId),
            responses = topicResponses,
        )
    }

    private suspend fun fetchSinglePartition(
        topicMeta: TopicMetadata,
        partReq: PartitionFetchRequest,
        remainingRequestBudget: Int,
    ): PartitionFetchResult {
        val partitionId = PartitionId(partReq.partitionIndex)
        if (topicMeta.findPartition(partitionId) == null) {
            return PartitionFetchResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
            )
        }

        if (partReq.fetchOffset < 0L) {
            return PartitionFetchResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.OFFSET_OUT_OF_RANGE,
            )
        }

        val effectiveMaxBytes = minOf(
            remainingRequestBudget,
            partReq.partitionMaxBytes.coerceAtLeast(0),
        )

        return try {
            val readResult = logStore.read(
                topic = topicMeta.name,
                partition = partitionId,
                fetchOffset = LogOffset(partReq.fetchOffset),
                maxBytes = effectiveMaxBytes,
            )
            PartitionFetchResult.success(
                partitionIndex = partReq.partitionIndex,
                readResult = readResult,
            )
        } catch (_: CorruptRecordBatchException) {
            PartitionFetchResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.CORRUPT_MESSAGE,
            )
        } catch (_: InvalidTopicPartitionException) {
            PartitionFetchResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.INVALID_TOPIC_EXCEPTION,
            )
        }
    }

    private data class PartitionFetchRequest(
        val partitionIndex: Int,
        val fetchOffset: Long,
        val partitionMaxBytes: Int,
    )

    private data class TopicFetchRequest(
        val topicId: UUID,
        val partitions: List<PartitionFetchRequest>,
    )

    private data class PartitionFetchResult(
        val partitionIndex: Int,
        val errorCode: ErrorCode,
        val highWatermark: Long,
        val lastStableOffset: Long,
        val logStartOffset: Long,
        val readResult: LogReadResult?,
    ) {
        val bytesRead: Int
            get() = readResult?.sizeInBytes ?: 0

        companion object {
            fun success(
                partitionIndex: Int,
                readResult: LogReadResult,
            ): PartitionFetchResult {
                val hw = readResult.highWatermark.value
                return PartitionFetchResult(
                    partitionIndex = partitionIndex,
                    errorCode = ErrorCode.NONE,
                    highWatermark = hw,
                    lastStableOffset = hw,
                    logStartOffset = readResult.logStartOffset.value,
                    readResult = readResult,
                )
            }

            fun failure(
                partitionIndex: Int,
                errorCode: ErrorCode,
            ): PartitionFetchResult = PartitionFetchResult(
                partitionIndex = partitionIndex,
                errorCode = errorCode,
                highWatermark = INVALID_OFFSET,
                lastStableOffset = INVALID_OFFSET,
                logStartOffset = INVALID_OFFSET,
                readResult = null,
            )
        }
    }

    private data class TopicFetchResult(
        val topicId: UUID,
        val partitions: List<PartitionFetchResult>,
    )

    private data class FetchResponse(
        override val header: ResponseHeader.V1,
        val responses: List<TopicFetchResult>,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = responses.any { topic -> topic.partitions.any { it.errorCode != ErrorCode.NONE } }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeInt16(ErrorCode.NONE.code) // top-level error_code
            writer.writeInt32(NO_FETCH_SESSION_ID) // session_id
            writer.writeCompactArray(responses) { topic ->
                writeUuid(topic.topicId)
                writeCompactArray(topic.partitions) { part ->
                    writeInt32(part.partitionIndex)
                    writeInt16(part.errorCode.code)
                    writeInt64(part.highWatermark)
                    writeInt64(part.lastStableOffset)
                    writeInt64(part.logStartOffset)
                    writeCompactNullableArray<Unit>(emptyList()) {} // aborted_transactions
                    writeInt32(NO_PREFERRED_REPLICA) // preferred_read_replica
                    if (part.readResult != null) {
                        part.readResult.writeRecordsTo(this)
                    } else {
                        writeCompactNullableBytes(null)
                    }
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writer.writeEmptyTagBuffer()
        }
    }

    companion object {
        private const val INVALID_OFFSET: Long = -1L
        private const val NO_FETCH_SESSION_ID: Int = 0
        private const val NO_PREFERRED_REPLICA: Int = -1
    }
}
