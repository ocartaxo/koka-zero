package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.TopicMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.replication.ReplicaManager
import br.com.ocartaxo.kokazero.storage.CorruptRecordBatchException
import br.com.ocartaxo.kokazero.storage.InvalidTopicPartitionException
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.LogReadResult
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RemoteSegmentUnavailableException
import br.com.ocartaxo.kokazero.storage.TopicPartition
import br.com.ocartaxo.kokazero.transaction.AbortedTransactionEntry
import br.com.ocartaxo.kokazero.transaction.IsolationLevel
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.isActive
import kotlinx.coroutines.withTimeoutOrNull
import java.util.UUID

/**
 * Handler for `Fetch` (API Key 1, flexible versions `13..16`, KIP-516 UUID-based & KIP-903 `v15+` aware)
 * with cooperative coroutine Long Polling (`max_wait_ms` and `min_bytes`), `READ_COMMITTED` isolation,
 * and inter-broker follower replication (`replica_id >= 0`).
 */
class FetchApi(
    private val clusterMetadata: ClusterMetadata,
    private val logStore: PartitionLogStore,
    private val transactionCoordinator: TransactionCoordinator? = null,
    private val replicaManager: ReplicaManager? = null,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.FETCH
    override val minVersion: Short = 13
    override val maxVersion: Short = 16

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        var replicaId = if (header.apiVersion <= 14) {
            reader.readInt32()
        } else {
            CONSUMER_REPLICA_ID
        }
        val maxWaitMs = reader.readInt32()
        val minBytes = reader.readInt32()
        val requestMaxBytes = reader.readInt32().coerceAtLeast(0)
        val isolationLevel = IsolationLevel.fromCode(reader.readInt8())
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
        val topTags = reader.readTagBuffer()
        if (header.apiVersion >= 15) {
            val replicaStateTag = topTags.firstOrNull { it.tag == REPLICA_STATE_TAG && it.size >= 4 }
            if (replicaStateTag != null) {
                replicaId = BinaryReader(replicaStateTag.toByteArray()).readInt32()
            }
        }

        if (topicRequests.isEmpty()) {
            return FetchResponse(
                header = ResponseHeader.V1(header.correlationId),
                responses = emptyList(),
            )
        }

        var latestPass = executeFetchPass(
            topicRequests = topicRequests,
            requestMaxBytes = requestMaxBytes,
            isolationLevel = isolationLevel,
            replicaId = replicaId,
        )

        val needsLongPoll = minBytes > 0 &&
            maxWaitMs > 0 &&
            latestPass.totalBytesRead < minBytes &&
            !latestPass.hasAnyError &&
            latestPass.canReadMoreBytes &&
            latestPass.observedWatermarks.isNotEmpty()

        if (needsLongPoll) {
            val isFollowerFetch = replicaId >= 0
            val repMgr = replicaManager

            val satisfiedWithinTimeout = withTimeoutOrNull(maxWaitMs.toLong()) {
                while (currentCoroutineContext().isActive) {
                    val wakeupFlow = if (!isFollowerFetch && repMgr != null) {
                        merge(
                            logStore.watchAppends(latestPass.observedLogEndOffsets),
                            repMgr.watchHighWatermarkAdvances(latestPass.observedWatermarks),
                        )
                    } else {
                        logStore.watchAppends(latestPass.observedLogEndOffsets)
                    }
                    wakeupFlow.first()

                    latestPass = executeFetchPass(
                        topicRequests = topicRequests,
                        requestMaxBytes = requestMaxBytes,
                        isolationLevel = isolationLevel,
                        replicaId = replicaId,
                    )
                    if (
                        latestPass.totalBytesRead >= minBytes ||
                        latestPass.hasAnyError ||
                        !latestPass.canReadMoreBytes ||
                        latestPass.observedWatermarks.isEmpty()
                    ) {
                        return@withTimeoutOrNull true
                    }
                }
                false
            }

            if (satisfiedWithinTimeout == null && logStore.hasAnyAdvancedOffset(latestPass.observedLogEndOffsets)) {
                latestPass = executeFetchPass(
                    topicRequests = topicRequests,
                    requestMaxBytes = requestMaxBytes,
                    isolationLevel = isolationLevel,
                    replicaId = replicaId,
                )
            }
        }

        return FetchResponse(
            header = ResponseHeader.V1(header.correlationId),
            responses = latestPass.responses,
        )
    }

    private suspend fun executeFetchPass(
        topicRequests: List<TopicFetchRequest>,
        requestMaxBytes: Int,
        isolationLevel: IsolationLevel,
        replicaId: Int,
    ): FetchPassOutcome {
        val snapshot = clusterMetadata.currentSnapshot()
        var remainingBytesBudget = requestMaxBytes
        var totalBytesRead = 0
        var hasAnyError = false
        var maxPossiblePartitionBudget = 0
        val observedWatermarks = LinkedHashMap<TopicPartition, Long>()
        val observedLogEndOffsets = LinkedHashMap<TopicPartition, Long>()
        val topicResponses = ArrayList<TopicFetchResult>(topicRequests.size)

        for (topicReq in topicRequests) {
            val topicMeta = snapshot.topicsById[topicReq.topicId]
            if (topicMeta == null) {
                if (topicReq.partitions.isNotEmpty()) {
                    hasAnyError = true
                }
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
                val tp = TopicPartition(topicMeta.name, PartitionId(partReq.partitionIndex))
                val preLeo = logStore.nextOffset(topicMeta.name, PartitionId(partReq.partitionIndex)).value
                val result = fetchSinglePartition(
                    topicMeta = topicMeta,
                    partReq = partReq,
                    remainingRequestBudget = remainingBytesBudget,
                    isolationLevel = isolationLevel,
                    replicaId = replicaId,
                )
                if (result.errorCode != ErrorCode.NONE) {
                    hasAnyError = true
                } else {
                    observedWatermarks[tp] = maxOf(
                        observedWatermarks[tp] ?: Long.MIN_VALUE,
                        result.highWatermark,
                    )
                    observedLogEndOffsets[tp] = maxOf(
                        observedLogEndOffsets[tp] ?: Long.MIN_VALUE,
                        result.readResult?.highWatermark?.value ?: preLeo,
                    )
                    maxPossiblePartitionBudget = maxOf(
                        maxPossiblePartitionBudget,
                        partReq.partitionMaxBytes.coerceAtLeast(0),
                    )
                }
                totalBytesRead += result.bytesRead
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

        return FetchPassOutcome(
            responses = topicResponses,
            totalBytesRead = totalBytesRead,
            hasAnyError = hasAnyError,
            canReadMoreBytes = requestMaxBytes > 0 && maxPossiblePartitionBudget > 0,
            observedWatermarks = observedWatermarks,
            observedLogEndOffsets = observedLogEndOffsets,
        )
    }

    private suspend fun fetchSinglePartition(
        topicMeta: TopicMetadata,
        partReq: PartitionFetchRequest,
        remainingRequestBudget: Int,
        isolationLevel: IsolationLevel,
        replicaId: Int,
    ): PartitionFetchResult {
        val partitionId = PartitionId(partReq.partitionIndex)
        val partitionMeta = topicMeta.findPartition(partitionId)
            ?: return PartitionFetchResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
            )

        val repMgr = replicaManager
        val isFollowerFetch = replicaId >= 0
        if (repMgr != null) {
            if (isFollowerFetch && partitionMeta.leaderId != repMgr.localNodeId) {
                return PartitionFetchResult.failure(
                    partitionIndex = partReq.partitionIndex,
                    errorCode = ErrorCode.NOT_LEADER_OR_FOLLOWER,
                )
            }
            if (!isFollowerFetch && repMgr.localNodeId != partitionMeta.leaderId && repMgr.localNodeId !in partitionMeta.isr) {
                return PartitionFetchResult.failure(
                    partitionIndex = partReq.partitionIndex,
                    errorCode = ErrorCode.NOT_LEADER_OR_FOLLOWER,
                )
            }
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
        val tp = TopicPartition(topicMeta.name, partitionId)

        return try {
            val coordinator = transactionCoordinator
            val localLogEndOffset = logStore.nextOffset(topicMeta.name, partitionId)
            val localLogStartOffset = logStore.logStartOffset(topicMeta.name, partitionId)

            if (isFollowerFetch && (partReq.fetchOffset < localLogStartOffset.value || partReq.fetchOffset > localLogEndOffset.value)) {
                return PartitionFetchResult.failure(
                    partitionIndex = partReq.partitionIndex,
                    errorCode = ErrorCode.OFFSET_OUT_OF_RANGE,
                    logStartOffset = localLogStartOffset.value,
                )
            }

            val committedHw: LogOffset = when {
                repMgr == null -> localLogEndOffset
                isFollowerFetch -> repMgr.recordFollowerFetch(
                    tp = tp,
                    partitionMeta = partitionMeta,
                    followerReplicaId = replicaId,
                    followerFetchOffset = partReq.fetchOffset,
                    currentLeaderLeo = localLogEndOffset.value,
                )
                else -> repMgr.committedHighWatermark(tp, localLogEndOffset)
            }

            val maxOffsetExclusive: LogOffset? = if (isFollowerFetch) {
                // Follower replicas replicate the physical log up to the leader's LogEndOffset
                null
            } else if (isolationLevel == IsolationLevel.READ_COMMITTED && coordinator != null) {
                val lso = coordinator.lastStableOffset(tp, committedHw)
                LogOffset(minOf(committedHw.value, lso.value))
            } else if (repMgr != null) {
                committedHw
            } else {
                null
            }

            val readResult = logStore.read(
                topic = topicMeta.name,
                partition = partitionId,
                fetchOffset = LogOffset(partReq.fetchOffset),
                maxBytes = effectiveMaxBytes,
                maxOffsetExclusive = maxOffsetExclusive,
            )

            val effectiveReportedHw = if (repMgr != null) {
                minOf(committedHw.value, readResult.highWatermark.value)
            } else {
                readResult.highWatermark.value
            }
            val lastStableOffset = coordinator?.lastStableOffset(tp, LogOffset(effectiveReportedHw))?.value
                ?: effectiveReportedHw

            val abortedTransactions = if (
                !isFollowerFetch &&
                isolationLevel == IsolationLevel.READ_COMMITTED &&
                coordinator != null &&
                readResult.sizeInBytes > 0
            ) {
                val endOffsetExclusive = extractReturnedEndOffsetExclusive(
                    recordsBytes = readResult.recordsBytes,
                    fallbackOffset = partReq.fetchOffset,
                )
                coordinator.abortedTransactions(
                    tp = tp,
                    fetchOffset = LogOffset(partReq.fetchOffset),
                    maxOffsetExclusive = LogOffset(endOffsetExclusive),
                )
            } else {
                emptyList()
            }

            PartitionFetchResult.success(
                partitionIndex = partReq.partitionIndex,
                readResult = readResult,
                reportedHighWatermark = effectiveReportedHw,
                lastStableOffset = lastStableOffset,
                abortedTransactions = abortedTransactions,
            )
        } catch (_: RemoteSegmentUnavailableException) {
            PartitionFetchResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.KAFKA_STORAGE_ERROR,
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

    private fun extractReturnedEndOffsetExclusive(recordsBytes: ByteArray, fallbackOffset: Long): Long {
        var cursor = 0
        var maxNextOffset = fallbackOffset
        while (cursor + RecordBatchCodec.HEADER_SIZE_BYTES <= recordsBytes.size) {
            val baseOffset = RecordBatchCodec.readInt64BigEndian(
                recordsBytes,
                cursor + RecordBatchCodec.BASE_OFFSET_OFFSET,
            )
            val batchLength = RecordBatchCodec.readInt32BigEndian(
                recordsBytes,
                cursor + RecordBatchCodec.BATCH_LENGTH_OFFSET,
            )
            val lastDelta = RecordBatchCodec.readInt32BigEndian(
                recordsBytes,
                cursor + RecordBatchCodec.LAST_OFFSET_DELTA_OFFSET,
            )
            val totalSize = RecordBatchCodec.BATCH_OVERHEAD_BYTES.toLong() + batchLength.toLong()
            if (batchLength < RecordBatchCodec.MIN_BATCH_LENGTH || cursor.toLong() + totalSize > recordsBytes.size.toLong()) {
                break
            }
            maxNextOffset = maxOf(maxNextOffset, baseOffset + lastDelta.toLong() + 1L)
            cursor += totalSize.toInt()
        }
        return maxNextOffset
    }

    private data class FetchPassOutcome(
        val responses: List<TopicFetchResult>,
        val totalBytesRead: Int,
        val hasAnyError: Boolean,
        val canReadMoreBytes: Boolean,
        val observedWatermarks: Map<TopicPartition, Long>,
        val observedLogEndOffsets: Map<TopicPartition, Long>,
    )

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
        val abortedTransactions: List<AbortedTransactionEntry>,
        val readResult: LogReadResult?,
    ) {
        val bytesRead: Int
            get() = readResult?.sizeInBytes ?: 0

        companion object {
            fun success(
                partitionIndex: Int,
                readResult: LogReadResult,
                reportedHighWatermark: Long = readResult.highWatermark.value,
                lastStableOffset: Long = reportedHighWatermark,
                abortedTransactions: List<AbortedTransactionEntry> = emptyList(),
            ): PartitionFetchResult = PartitionFetchResult(
                partitionIndex = partitionIndex,
                errorCode = ErrorCode.NONE,
                highWatermark = reportedHighWatermark,
                lastStableOffset = lastStableOffset,
                logStartOffset = readResult.logStartOffset.value,
                abortedTransactions = abortedTransactions,
                readResult = readResult,
            )

            fun failure(
                partitionIndex: Int,
                errorCode: ErrorCode,
                logStartOffset: Long = INVALID_OFFSET,
            ): PartitionFetchResult = PartitionFetchResult(
                partitionIndex = partitionIndex,
                errorCode = errorCode,
                highWatermark = INVALID_OFFSET,
                lastStableOffset = INVALID_OFFSET,
                logStartOffset = logStartOffset,
                abortedTransactions = emptyList(),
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
                    writeCompactNullableArray(part.abortedTransactions) { aborted ->
                        writeInt64(aborted.producerId)
                        writeInt64(aborted.firstOffset)
                        writeEmptyTagBuffer()
                    }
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
        private const val CONSUMER_REPLICA_ID: Int = -1
        private const val REPLICA_STATE_TAG: UInt = 1u
        private const val INVALID_OFFSET: Long = -1L
        private const val NO_FETCH_SESSION_ID: Int = 0
        private const val NO_PREFERRED_REPLICA: Int = -1
    }
}
