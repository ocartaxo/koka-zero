package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.MetadataSnapshot
import br.com.ocartaxo.kokazero.metadata.TopicMetadata
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.replication.HighWatermarkWaitResult
import br.com.ocartaxo.kokazero.replication.ReplicaManager
import br.com.ocartaxo.kokazero.storage.BatchAppendRejectedException
import br.com.ocartaxo.kokazero.storage.CorruptRecordBatchException
import br.com.ocartaxo.kokazero.storage.DiskSpaceMonitor
import br.com.ocartaxo.kokazero.storage.InvalidTopicPartitionException
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator
import java.util.Locale

/**
 * Handler for `Produce` (API Key 0, flexible versions `9..11`).
 *
 * Performs a lock-free two-stage validation against the current [ClusterMetadata] snapshot:
 * 1. Topic existence & internal-topic protection (`__cluster_metadata`, `__consumer_offsets`, `__transaction_state`
 *    are rejected with [ErrorCode.INVALID_TOPIC_EXCEPTION]).
 * 2. Partition existence & active leadership validation ([ErrorCode.UNKNOWN_TOPIC_OR_PARTITION],
 *    [ErrorCode.NOT_LEADER_OR_FOLLOWER]).
 *
 * When [replicaManager] is wired and `acks = -1` (`all`), suspends cooperatively until all active `ISR`
 * replicas have replicated the appended batch and advanced `high_watermark` (or returns [ErrorCode.REQUEST_TIMED_OUT]).
 */
class ProduceApi(
    private val clusterMetadata: ClusterMetadata,
    private val logStore: PartitionLogStore,
    private val transactionCoordinator: TransactionCoordinator? = null,
    private val replicaManager: ReplicaManager? = null,
    private val diskSpaceMonitor: DiskSpaceMonitor? = null,
    private val metrics: BrokerMetrics? = null,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.PRODUCE
    override val minVersion: Short = 9
    override val maxVersion: Short = 11

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val transactionalId = reader.readCompactNullableString()
        val acks = reader.readInt16()
        val timeoutMs = reader.readInt32()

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
            topicResponses.add(processTopicProduce(topicReq, transactionalId, acks, timeoutMs, snapshot))
        }

        return ProduceResponse(
            header = ResponseHeader.V1(header.correlationId),
            topics = topicResponses,
        )
    }

    private suspend fun processTopicProduce(
        topicReq: TopicProduceRequest,
        transactionalId: String?,
        acks: Short,
        timeoutMs: Int,
        snapshot: MetadataSnapshot,
    ): TopicProduceResult {
        val rawTopicName = topicReq.name
        val typedTopicName = TopicName(rawTopicName)

        if (TransactionCoordinator.isInternalTopic(typedTopicName)) {
            return TopicProduceResult(
                name = rawTopicName,
                partitions = topicReq.partitions.map { part ->
                    PartitionProduceResult.failure(
                        partitionIndex = part.partitionIndex,
                        errorCode = ErrorCode.INVALID_TOPIC_EXCEPTION,
                        errorMessage = "Cannot produce directly to internal topic '$rawTopicName'",
                    )
                },
            )
        }

        // Stage 1: Validate topic existence in ClusterMetadata without touching disk
        val topicMeta = snapshot.topicsByName[typedTopicName]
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
            partitionResults.add(processPartitionProduce(topicMeta, partReq, transactionalId, acks, timeoutMs))
        }

        return TopicProduceResult(
            name = rawTopicName,
            partitions = partitionResults,
        )
    }

    private suspend fun processPartitionProduce(
        topicMeta: TopicMetadata,
        partReq: PartitionProduceRequest,
        transactionalId: String?,
        acks: Short,
        timeoutMs: Int,
    ): PartitionProduceResult {
        val partitionId = PartitionId(partReq.partitionIndex)
        val partitionMeta = topicMeta.findPartition(partitionId)
            ?: return PartitionProduceResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                errorMessage = "Unknown partition ${topicMeta.name.value}-${partReq.partitionIndex}",
            )

        val repMgr = replicaManager
        if (repMgr != null && partitionMeta.leaderId != repMgr.localNodeId) {
            return PartitionProduceResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.NOT_LEADER_OR_FOLLOWER,
                errorMessage = "Broker ${repMgr.localNodeId} is not leader for ${topicMeta.name.value}-${partReq.partitionIndex} (leader=${partitionMeta.leaderId})",
            )
        }

        val diskStatus = diskSpaceMonitor?.currentStatus()
        if (diskStatus != null && diskStatus.tripped) {
            metrics?.recordDiskCircuitBreakerRejection()
            return PartitionProduceResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.KAFKA_STORAGE_ERROR,
                errorMessage = "Disk circuit breaker active for ${topicMeta.name.value}-${partReq.partitionIndex}: " +
                    "usage=${"%.1f".format(Locale.ROOT, diskStatus.usedPercent)}% >= " +
                    "threshold=${"%.1f".format(Locale.ROOT, diskStatus.thresholdPercent)}%",
            )
        }

        val rawBytes = partReq.recordsBytes
        if (rawBytes == null || rawBytes.isEmpty()) {
            return PartitionProduceResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.CORRUPT_MESSAGE,
                errorMessage = "Empty or null RecordBatch payload for ${topicMeta.name.value}-${partReq.partitionIndex}",
            )
        }

        return try {
            val appendResult = if (transactionCoordinator != null) {
                transactionCoordinator.appendProducedRecords(
                    transactionalIdRaw = transactionalId,
                    topic = topicMeta.name,
                    partition = partitionMeta.partitionId,
                    rawRecordsBytes = rawBytes,
                )
            } else if (transactionalId != null) {
                return PartitionProduceResult.failure(
                    partitionIndex = partReq.partitionIndex,
                    errorCode = ErrorCode.INVALID_TXN_STATE,
                    errorMessage = "TransactionCoordinator is not enabled on this broker",
                )
            } else {
                logStore.append(
                    topic = topicMeta.name,
                    partition = partitionMeta.partitionId,
                    rawRecordsBytes = rawBytes,
                )
            }

            if (repMgr != null) {
                val tp = TopicPartition(topicMeta.name, partitionMeta.partitionId)
                val updatedHw = repMgr.onLeaderLocalAppend(tp, partitionMeta, appendResult.nextOffset)
                if (acks == ACKS_ALL && updatedHw.value < appendResult.nextOffset.value) {
                    when (
                        repMgr.awaitHighWatermarkForLeader(
                            tp = tp,
                            expectedLeaderEpoch = partitionMeta.leaderEpoch,
                            requiredOffset = appendResult.nextOffset,
                            timeoutMs = timeoutMs,
                        )
                    ) {
                        HighWatermarkWaitResult.COMMITTED -> Unit
                        HighWatermarkWaitResult.NOT_LEADER -> {
                            return PartitionProduceResult.failure(
                                partitionIndex = partReq.partitionIndex,
                                errorCode = ErrorCode.NOT_LEADER_OR_FOLLOWER,
                                errorMessage = "Broker ${repMgr.localNodeId} lost leadership for ${topicMeta.name.value}-${partReq.partitionIndex} while awaiting ISR replication",
                            )
                        }
                        HighWatermarkWaitResult.TIMED_OUT -> {
                            return PartitionProduceResult.failure(
                                partitionIndex = partReq.partitionIndex,
                                errorCode = ErrorCode.REQUEST_TIMED_OUT,
                                errorMessage = "Timed out after ${timeoutMs}ms waiting for ISR replication on ${topicMeta.name.value}-${partReq.partitionIndex}",
                            )
                        }
                    }
                }
            }

            PartitionProduceResult(
                partitionIndex = partReq.partitionIndex,
                errorCode = ErrorCode.NONE,
                baseOffset = appendResult.baseOffset.value,
                logAppendTimeMs = NO_TIMESTAMP,
                logStartOffset = appendResult.logStartOffset.value,
                errorMessage = null,
            )
        } catch (e: BatchAppendRejectedException) {
            PartitionProduceResult.failure(
                partitionIndex = partReq.partitionIndex,
                errorCode = e.errorCode,
                errorMessage = e.message,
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
        private const val ACKS_ALL: Short = -1
        private const val INVALID_OFFSET: Long = -1L
        private const val NO_TIMESTAMP: Long = -1L
    }
}
