package br.com.ocartaxo.kokazero.transaction

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.metadata.TopicAlreadyExistsException
import br.com.ocartaxo.kokazero.metadata.TopicMetadata
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.storage.AppendResult
import br.com.ocartaxo.kokazero.storage.BatchAppendRejectedException
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.PreAppendDecision
import br.com.ocartaxo.kokazero.storage.ProducerFloorSnapshot
import br.com.ocartaxo.kokazero.storage.ProducerSequenceSummary
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RecordEntry
import br.com.ocartaxo.kokazero.storage.SegmentSummary
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.time.Clock
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import kotlin.math.abs

private val logger = KotlinLogging.logger {}

/**
 * Coroutines-First Idempotent Producer & Transaction Coordinator backed by `__transaction_state`.
 *
 * Architectural guarantees:
 * - **Granular concurrency**: per-`TransactionalId` [Mutex] for transaction state transitions and per-partition
 *   [PartitionLogStore] `Mutex` for sequence validation, 5-batch deduplication, and LSO / aborted-index updates.
 * - **Lock-free `Fetch` path**: `lastStableOffset` and `abortedTransactions` read volatile immutable snapshots
 *   without acquiring any mutex on `Fetch`.
 * - **Structured lifecycle**: transaction timeout reaper runs under the broker's root [CoroutineScope]
 *   (`SupervisorJob()`) and shuts down deterministically via [stop].
 */
class TransactionCoordinator(
    private val clusterMetadata: ClusterMetadata,
    private val logStore: PartitionLogStore,
    private val brokerId: Int = BrokerConfig.DEFAULT_BROKER_ID,
    private val transactionStateNumPartitions: Int = BrokerConfig.DEFAULT_TRANSACTION_STATE_LOG_NUM_PARTITIONS,
    private val maxTransactionTimeoutMs: Int = BrokerConfig.DEFAULT_TRANSACTION_MAX_TIMEOUT_MS,
    private val timeoutSweepIntervalMs: Long = DEFAULT_TIMEOUT_SWEEP_INTERVAL_MS,
    private val coordinatorEpoch: Int = 0,
    private val clock: Clock = Clock.systemUTC(),
) {
    init {
        require(transactionStateNumPartitions >= 1) {
            "transactionStateNumPartitions must be >= 1, got: $transactionStateNumPartitions"
        }
        require(maxTransactionTimeoutMs > 0) {
            "maxTransactionTimeoutMs must be > 0, got: $maxTransactionTimeoutMs"
        }
    }

    private val pidAllocatorMutex = Mutex()
    private var nextProducerId: Long = 1L
    private var persistedProducerIdCeiling: Long = 1L

    private val transactions = ConcurrentHashMap<TransactionalId, TxnRuntimeState>()
    private val partitionStates = ConcurrentHashMap<TopicPartition, PartitionProducerRuntimeState>()

    @Volatile
    private var effectiveTxnTopicPartitions: Int = transactionStateNumPartitions

    @Volatile
    private var timeoutSweepJob: Job? = null

    /**
     * Bootstraps `__transaction_state`, replays producer ID allocations and transactional metadata,
     * reconstructs per-partition 5-batch producer sequence windows, open transactions (LSO), and
     * aborted transaction indexes from data partition logs, and completes any pending `PREPARE_*` states.
     */
    suspend fun initialize() {
        val txnTopic = ensureTransactionStateTopicRegistered()
        effectiveTxnTopicPartitions = txnTopic.partitions.size.coerceAtLeast(1)

        transactions.clear()
        partitionStates.clear()

        var maxRecoveredPidCeiling = 1L
        var maxObservedTxnPid = 0L

        for (partitionMeta in txnTopic.partitions) {
            val raw = logStore.read(
                topic = TRANSACTION_STATE_TOPIC,
                partition = partitionMeta.partitionId,
                fetchOffset = LogOffset(0L),
                maxBytes = Int.MAX_VALUE,
            )
            if (raw.sizeInBytes == 0) continue

            val batches = RecordBatchCodec.decodeAllBatches(raw.recordsBytes)
            for (batch in batches) {
                if (batch.isControlBatch) continue
                for (entry in batch.records) {
                    val keyBytes = entry.key ?: continue
                    when (val decodedKey = TransactionStateCodec.decodeKey(keyBytes)) {
                        is TransactionStateCodec.DecodedStateKey.ProducerIdBlock -> {
                            val valueBytes = entry.value ?: continue
                            val block = TransactionStateCodec.decodeProducerIdBlockValue(valueBytes) ?: continue
                            maxRecoveredPidCeiling = maxOf(maxRecoveredPidCeiling, block.nextProducerIdCeiling)
                        }
                        is TransactionStateCodec.DecodedStateKey.TxnMetadata -> {
                            val valueBytes = entry.value
                            if (valueBytes == null) {
                                transactions.remove(decodedKey.transactionalId)
                            } else {
                                val meta = TransactionStateCodec.decodeTxnMetadataValue(valueBytes) ?: continue
                                maxObservedTxnPid = maxOf(maxObservedTxnPid, meta.producerId)
                                val runtime = TxnRuntimeState().apply {
                                    registered = true
                                    producerId = meta.producerId
                                    producerEpoch = meta.producerEpoch
                                    transactionTimeoutMs = meta.transactionTimeoutMs
                                    state = meta.state
                                    partitions.addAll(meta.partitions)
                                    txnStartTimestampMs = meta.txnStartTimestampMs
                                    txnLastUpdateTimestampMs = meta.txnLastUpdateTimestampMs
                                }
                                transactions[decodedKey.transactionalId] = runtime
                            }
                        }
                        null -> Unit
                    }
                }
            }
        }

        // Rebuild per-partition producer sequence windows, open transactions (LSO), and aborted indexes
        val allPartitions = logStore.knownTopicPartitions()
        for (tp in allPartitions) {
            if (isInternalTopic(tp.topic)) continue
            replayDataPartitionState(tp)
        }

        val safeStartPid = maxOf(maxRecoveredPidCeiling, maxObservedTxnPid + 1L)
        pidAllocatorMutex.withLock {
            nextProducerId = safeStartPid
            persistedProducerIdCeiling = safeStartPid
        }

        // Complete any pending two-phase PREPARE_COMMIT / PREPARE_ABORT transitions interrupted before shutdown
        for ((txnId, runtime) in transactions) {
            runtime.mutex.withLock {
                when (runtime.state) {
                    TransactionState.PREPARE_COMMIT -> {
                        completePreparedTransactionLocked(txnId, runtime, isCommit = true)
                    }
                    TransactionState.PREPARE_ABORT -> {
                        completePreparedTransactionLocked(txnId, runtime, isCommit = false)
                    }
                    else -> Unit
                }
            }
        }

        logger.info {
            "Initialized TransactionCoordinator (__transaction_state partitions=$effectiveTxnTopicPartitions, " +
                "activeTransactionalIds=${transactions.size}, nextProducerId=$safeStartPid)"
        }
    }

    fun start(scope: CoroutineScope) {
        if (timeoutSweepIntervalMs <= 0L) return
        if (timeoutSweepJob?.isActive == true) return

        timeoutSweepJob = scope.launch(CoroutineName("koka-txn-timeout-reaper")) {
            while (isActive) {
                delay(timeoutSweepIntervalMs)
                try {
                    abortTimedOutTransactions(clock.millis())
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    logger.warn(e) { "Unexpected error during transaction timeout sweep: ${e.message}" }
                }
            }
        }
    }

    suspend fun stop() {
        val job = timeoutSweepJob
        timeoutSweepJob = null
        if (job != null) {
            job.cancelAndJoin()
        }
    }

    fun partitionForTransactionalId(transactionalId: TransactionalId): PartitionId {
        val count = effectiveTxnTopicPartitions.coerceAtLeast(1)
        val positiveHash = abs(transactionalId.value.hashCode().toLong())
        return PartitionId((positiveHash % count.toLong()).toInt())
    }

    suspend fun snapshotTransaction(transactionalId: TransactionalId): TransactionSnapshot? {
        val runtime = transactions[transactionalId] ?: return null
        return runtime.mutex.withLock {
            if (!runtime.registered) null else runtime.toSnapshot(transactionalId)
        }
    }

    /**
     * Lock-free Last Stable Offset (LSO) lookup for `Fetch`:
     * returns the `firstOffset` of the earliest open transaction on [tp], or [highWatermark] when none are open.
     */
    fun lastStableOffset(tp: TopicPartition, highWatermark: LogOffset): LogOffset {
        val firstUnstable = partitionStates[tp]?.firstUnstableOffset ?: return highWatermark
        return LogOffset(minOf(firstUnstable, highWatermark.value))
    }

    /**
     * Lock-free lookup of aborted transactions overlapping `[fetchOffset, maxOffsetExclusive)`.
     */
    fun abortedTransactions(
        tp: TopicPartition,
        fetchOffset: LogOffset,
        maxOffsetExclusive: LogOffset,
    ): List<AbortedTransactionEntry> {
        if (fetchOffset.value >= maxOffsetExclusive.value) return emptyList()
        val snapshot = partitionStates[tp]?.abortedTransactionsSnapshot ?: return emptyList()
        if (snapshot.isEmpty()) return emptyList()

        return snapshot
            .filter { entry ->
                entry.lastOffset >= fetchOffset.value && entry.firstOffset < maxOffsetExclusive.value
            }
            .map { entry ->
                AbortedTransactionEntry(
                    producerId = entry.producerId,
                    firstOffset = entry.firstOffset,
                )
            }
    }

    /**
     * Handles `InitProducerId` (API Key 22):
     * - Without `transactionalId`: allocates a fresh monotonic `producerId` with `producerEpoch = 0`.
     * - With `transactionalId`: validates timeout, bumps `producerEpoch` (aborting & fencing any `ONGOING`
     *   transaction from the previous epoch), and persists the updated state to `__transaction_state`.
     */
    suspend fun initProducerId(
        transactionalIdRaw: String?,
        transactionTimeoutMs: Int,
        expectedProducerId: Long = RecordBatchCodec.NO_PRODUCER_ID,
        expectedProducerEpoch: Short = RecordBatchCodec.NO_PRODUCER_EPOCH,
    ): InitProducerIdOutcome {
        if (transactionalIdRaw == null) {
            val allocatedPid = allocateNextProducerId()
            return InitProducerIdOutcome(
                errorCode = ErrorCode.NONE,
                producerId = allocatedPid,
                producerEpoch = 0,
            )
        }

        if (transactionalIdRaw.isBlank()) {
            return InitProducerIdOutcome(errorCode = ErrorCode.INVALID_REQUEST)
        }
        if (transactionTimeoutMs <= 0 || transactionTimeoutMs > maxTransactionTimeoutMs) {
            return InitProducerIdOutcome(errorCode = ErrorCode.INVALID_TRANSACTION_TIMEOUT)
        }

        val txnId = TransactionalId(transactionalIdRaw)
        val runtime = transactions.computeIfAbsent(txnId) { TxnRuntimeState() }

        return runtime.mutex.withLock {
            if (runtime.state == TransactionState.PREPARE_COMMIT || runtime.state == TransactionState.PREPARE_ABORT) {
                return@withLock InitProducerIdOutcome(errorCode = ErrorCode.CONCURRENT_TRANSACTIONS)
            }

            if (!runtime.registered) {
                if (expectedProducerId >= 0L) {
                    return@withLock InitProducerIdOutcome(errorCode = ErrorCode.INVALID_PRODUCER_ID_MAPPING)
                }
                val newPid = allocateNextProducerId()
                val now = clock.millis()
                runtime.registered = true
                runtime.producerId = newPid
                runtime.producerEpoch = 0
                runtime.transactionTimeoutMs = transactionTimeoutMs
                runtime.state = TransactionState.EMPTY
                runtime.partitions.clear()
                runtime.txnStartTimestampMs = -1L
                runtime.txnLastUpdateTimestampMs = now

                persistTxnStateLocked(txnId, runtime)
                return@withLock InitProducerIdOutcome(
                    errorCode = ErrorCode.NONE,
                    producerId = newPid,
                    producerEpoch = 0,
                )
            }

            if (expectedProducerId >= 0L) {
                if (expectedProducerId != runtime.producerId) {
                    return@withLock InitProducerIdOutcome(errorCode = ErrorCode.INVALID_PRODUCER_ID_MAPPING)
                }
                if (expectedProducerEpoch != runtime.producerEpoch) {
                    return@withLock InitProducerIdOutcome(errorCode = ErrorCode.INVALID_PRODUCER_EPOCH)
                }
            }

            val previousPid = runtime.producerId
            val nextIdAndEpoch = if (runtime.producerEpoch < Short.MAX_VALUE) {
                ProducerIdAndEpoch(previousPid, (runtime.producerEpoch + 1).toShort())
            } else {
                ProducerIdAndEpoch(allocateNextProducerId(), 0)
            }

            if (runtime.state == TransactionState.ONGOING) {
                val fencingMarkerEpoch = if (nextIdAndEpoch.producerId == previousPid) {
                    nextIdAndEpoch.producerEpoch
                } else {
                    Short.MAX_VALUE
                }
                val partitionsToAbort = runtime.partitions.toList()
                runtime.producerId = nextIdAndEpoch.producerId
                runtime.producerEpoch = nextIdAndEpoch.producerEpoch
                runtime.transactionTimeoutMs = transactionTimeoutMs
                runtime.state = TransactionState.PREPARE_ABORT
                runtime.txnLastUpdateTimestampMs = clock.millis()
                persistTxnStateLocked(txnId, runtime)

                writeControlMarkersToPartitions(
                    partitions = partitionsToAbort,
                    producerId = previousPid,
                    producerEpoch = fencingMarkerEpoch,
                    isCommit = false,
                )

                runtime.partitions.clear()
                runtime.state = TransactionState.COMPLETE_ABORT
                runtime.txnStartTimestampMs = -1L
                runtime.txnLastUpdateTimestampMs = clock.millis()
                persistTxnStateLocked(txnId, runtime)
            } else {
                runtime.producerId = nextIdAndEpoch.producerId
                runtime.producerEpoch = nextIdAndEpoch.producerEpoch
                runtime.transactionTimeoutMs = transactionTimeoutMs
                runtime.state = TransactionState.EMPTY
                runtime.partitions.clear()
                runtime.txnStartTimestampMs = -1L
                runtime.txnLastUpdateTimestampMs = clock.millis()
                persistTxnStateLocked(txnId, runtime)
            }

            InitProducerIdOutcome(
                errorCode = ErrorCode.NONE,
                producerId = runtime.producerId,
                producerEpoch = runtime.producerEpoch,
            )
        }
    }

    /**
     * Handles `AddPartitionsToTxn` (API Key 24):
     * transitions the transaction to `ONGOING` (if starting) and registers participating partitions
     * durably in `__transaction_state`.
     */
    suspend fun addPartitionsToTxn(
        transactionalIdRaw: String,
        producerId: Long,
        producerEpoch: Short,
        partitions: List<TopicPartition>,
        verifyOnly: Boolean = false,
    ): AddPartitionsToTxnOutcome {
        if (transactionalIdRaw.isBlank() || producerId < 0L || producerEpoch < 0) {
            return AddPartitionsToTxnOutcome(
                topLevelError = ErrorCode.INVALID_REQUEST,
                partitionErrors = partitions.associateWith { ErrorCode.INVALID_REQUEST },
            )
        }

        val txnId = TransactionalId(transactionalIdRaw)
        val runtime = transactions[txnId]
            ?: return AddPartitionsToTxnOutcome(
                partitionErrors = partitions.associateWith { ErrorCode.INVALID_PRODUCER_ID_MAPPING },
            )

        return runtime.mutex.withLock {
            if (!runtime.registered || runtime.producerId != producerId) {
                return@withLock AddPartitionsToTxnOutcome(
                    partitionErrors = partitions.associateWith { ErrorCode.INVALID_PRODUCER_ID_MAPPING },
                )
            }
            if (runtime.producerEpoch != producerEpoch) {
                return@withLock AddPartitionsToTxnOutcome(
                    partitionErrors = partitions.associateWith { ErrorCode.INVALID_PRODUCER_EPOCH },
                )
            }
            if (runtime.state == TransactionState.PREPARE_COMMIT || runtime.state == TransactionState.PREPARE_ABORT) {
                return@withLock AddPartitionsToTxnOutcome(
                    partitionErrors = partitions.associateWith { ErrorCode.CONCURRENT_TRANSACTIONS },
                )
            }
            if (runtime.state == TransactionState.DEAD) {
                return@withLock AddPartitionsToTxnOutcome(
                    partitionErrors = partitions.associateWith { ErrorCode.INVALID_TXN_STATE },
                )
            }

            val metadataSnapshot = clusterMetadata.currentSnapshot()
            val results = LinkedHashMap<TopicPartition, ErrorCode>(partitions.size)

            for (tp in partitions) {
                val error = when {
                    isInternalTopic(tp.topic) -> ErrorCode.INVALID_TOPIC_EXCEPTION
                    else -> {
                        val topicMeta = metadataSnapshot.topicsByName[tp.topic]
                        if (topicMeta == null || topicMeta.findPartition(tp.partition) == null) {
                            ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
                        } else if (verifyOnly) {
                            if (runtime.state == TransactionState.ONGOING && tp in runtime.partitions) {
                                ErrorCode.NONE
                            } else {
                                ErrorCode.INVALID_TXN_STATE
                            }
                        } else {
                            ErrorCode.NONE
                        }
                    }
                }
                results[tp] = error
            }

            if (!verifyOnly) {
                val accepted = results.filterValues { it == ErrorCode.NONE }.keys
                if (accepted.isNotEmpty()) {
                    val now = clock.millis()
                    val startingNewTxn = runtime.state != TransactionState.ONGOING
                    val addedAny = runtime.partitions.addAll(accepted)
                    if (startingNewTxn || addedAny) {
                        if (startingNewTxn) {
                            runtime.state = TransactionState.ONGOING
                            runtime.txnStartTimestampMs = now
                        }
                        runtime.txnLastUpdateTimestampMs = now
                        persistTxnStateLocked(txnId, runtime)
                    }
                }
            }

            AddPartitionsToTxnOutcome(
                topLevelError = ErrorCode.NONE,
                partitionErrors = results,
            )
        }
    }

    /**
     * Handles `EndTxn` (API Key 26):
     * writes `COMMIT` or `ABORT` control batches (`attributes = 0x30`) to all participating partitions,
     * updates per-partition LSO and aborted-transaction indexes atomically before waking long-polling
     * `Fetch` consumers, and records `COMPLETE_COMMIT` / `COMPLETE_ABORT` in `__transaction_state`.
     */
    suspend fun endTxn(
        transactionalIdRaw: String,
        producerId: Long,
        producerEpoch: Short,
        committed: Boolean,
    ): EndTxnOutcome {
        if (transactionalIdRaw.isBlank() || producerId < 0L || producerEpoch < 0) {
            return EndTxnOutcome(ErrorCode.INVALID_REQUEST)
        }

        val txnId = TransactionalId(transactionalIdRaw)
        val runtime = transactions[txnId]
            ?: return EndTxnOutcome(ErrorCode.INVALID_PRODUCER_ID_MAPPING)

        return runtime.mutex.withLock {
            if (!runtime.registered || runtime.producerId != producerId) {
                return@withLock EndTxnOutcome(ErrorCode.INVALID_PRODUCER_ID_MAPPING)
            }
            if (runtime.producerEpoch != producerEpoch) {
                return@withLock EndTxnOutcome(ErrorCode.INVALID_PRODUCER_EPOCH)
            }

            when (runtime.state) {
                TransactionState.ONGOING -> {
                    runtime.state = if (committed) {
                        TransactionState.PREPARE_COMMIT
                    } else {
                        TransactionState.PREPARE_ABORT
                    }
                    runtime.txnLastUpdateTimestampMs = clock.millis()
                    persistTxnStateLocked(txnId, runtime)

                    completePreparedTransactionLocked(txnId, runtime, isCommit = committed)
                    EndTxnOutcome(ErrorCode.NONE)
                }
                TransactionState.COMPLETE_COMMIT -> {
                    if (committed) EndTxnOutcome(ErrorCode.NONE) else EndTxnOutcome(ErrorCode.INVALID_TXN_STATE)
                }
                TransactionState.COMPLETE_ABORT -> {
                    if (!committed) EndTxnOutcome(ErrorCode.NONE) else EndTxnOutcome(ErrorCode.INVALID_TXN_STATE)
                }
                TransactionState.PREPARE_COMMIT, TransactionState.PREPARE_ABORT -> {
                    EndTxnOutcome(ErrorCode.CONCURRENT_TRANSACTIONS)
                }
                TransactionState.EMPTY, TransactionState.DEAD -> {
                    EndTxnOutcome(ErrorCode.INVALID_TXN_STATE)
                }
            }
        }
    }

    /**
     * Validates transactional membership & idempotent producer sequence numbers (`OUT_OF_ORDER_SEQUENCE_NUMBER`,
     * `DUPLICATE_SEQUENCE_NUMBER`, `INVALID_PRODUCER_EPOCH`, 5-batch sliding window deduplication) and appends
     * [rawRecordsBytes] atomically to [topic]-[partition].
     */
    suspend fun appendProducedRecords(
        transactionalIdRaw: String?,
        topic: TopicName,
        partition: PartitionId,
        rawRecordsBytes: ByteArray,
    ): AppendResult {
        val tp = TopicPartition(topic, partition)
        val expectedTxnIdentity: ProducerIdAndEpoch? = if (transactionalIdRaw != null) {
            if (transactionalIdRaw.isBlank()) {
                throw BatchAppendRejectedException(
                    errorCode = ErrorCode.INVALID_REQUEST,
                    message = "transactional_id must not be blank when provided",
                )
            }
            val txnId = TransactionalId(transactionalIdRaw)
            val runtime = transactions[txnId]
                ?: throw BatchAppendRejectedException(
                    errorCode = ErrorCode.INVALID_PRODUCER_ID_MAPPING,
                    message = "Unknown transactional_id '$transactionalIdRaw'",
                )
            runtime.mutex.withLock {
                if (!runtime.registered) {
                    throw BatchAppendRejectedException(
                        errorCode = ErrorCode.INVALID_PRODUCER_ID_MAPPING,
                        message = "Unregistered transactional_id '$transactionalIdRaw'",
                    )
                }
                if (runtime.state != TransactionState.ONGOING || tp !in runtime.partitions) {
                    throw BatchAppendRejectedException(
                        errorCode = ErrorCode.INVALID_TXN_STATE,
                        message = "Partition ${topic.value}-${partition.value} has not been added to an ongoing transaction for '$transactionalIdRaw'",
                    )
                }
                ProducerIdAndEpoch(runtime.producerId, runtime.producerEpoch)
            }
        } else {
            null
        }

        val partState = partitionStates.computeIfAbsent(tp) { PartitionProducerRuntimeState() }

        return logStore.appendGuarded(
            topic = topic,
            partition = partition,
            rawRecordsBytes = rawRecordsBytes,
            beforeWrite = { prepared ->
                validateBeforeAppendLocked(
                    tp = tp,
                    partState = partState,
                    prepared = prepared,
                    expectedTxnIdentity = expectedTxnIdentity,
                )
            },
            afterWrite = { prepared ->
                partState.onDataBatchesAppendedLocked(prepared.batches)
            },
        )
    }

    internal suspend fun abortTimedOutTransactions(nowMs: Long): Int {
        var abortedCount = 0
        for ((txnId, runtime) in transactions) {
            val aborted = runtime.mutex.withLock {
                if (
                    runtime.registered &&
                    runtime.state == TransactionState.ONGOING &&
                    runtime.txnStartTimestampMs >= 0L &&
                    nowMs - runtime.txnStartTimestampMs > runtime.transactionTimeoutMs.toLong()
                ) {
                    val timedOutPid = runtime.producerId
                    val bumped = if (runtime.producerEpoch < Short.MAX_VALUE) {
                        ProducerIdAndEpoch(timedOutPid, (runtime.producerEpoch + 1).toShort())
                    } else {
                        ProducerIdAndEpoch(allocateNextProducerId(), 0)
                    }
                    val markerEpoch = if (bumped.producerId == timedOutPid) bumped.producerEpoch else Short.MAX_VALUE
                    val partitionsToAbort = runtime.partitions.toList()

                    runtime.producerId = bumped.producerId
                    runtime.producerEpoch = bumped.producerEpoch
                    runtime.state = TransactionState.PREPARE_ABORT
                    runtime.txnLastUpdateTimestampMs = nowMs
                    persistTxnStateLocked(txnId, runtime)

                    writeControlMarkersToPartitions(
                        partitions = partitionsToAbort,
                        producerId = timedOutPid,
                        producerEpoch = markerEpoch,
                        isCommit = false,
                    )

                    runtime.partitions.clear()
                    runtime.state = TransactionState.COMPLETE_ABORT
                    runtime.txnStartTimestampMs = -1L
                    runtime.txnLastUpdateTimestampMs = nowMs
                    persistTxnStateLocked(txnId, runtime)
                    logger.info {
                        "Aborted timed-out transaction '${txnId.value}' (pid=$timedOutPid, newEpoch=${runtime.producerEpoch})"
                    }
                    true
                } else {
                    false
                }
            }
            if (aborted) abortedCount += 1
        }
        return abortedCount
    }

    private fun validateBeforeAppendLocked(
        tp: TopicPartition,
        partState: PartitionProducerRuntimeState,
        prepared: RecordBatchCodec.PreparedAppend,
        expectedTxnIdentity: ProducerIdAndEpoch?,
    ): PreAppendDecision {
        for (slice in prepared.batches) {
            if (slice.isControlBatch) {
                return PreAppendDecision.Rejected(
                    errorCode = ErrorCode.INVALID_REQUEST,
                    message = "Control RecordBatches cannot be produced by external clients",
                )
            }
            if (expectedTxnIdentity != null) {
                if (!slice.isTransactional) {
                    return PreAppendDecision.Rejected(
                        errorCode = ErrorCode.INVALID_TXN_STATE,
                        message = "Transactional Produce requires IS_TRANSACTIONAL attribute bit on RecordBatch",
                    )
                }
                if (slice.producerId != expectedTxnIdentity.producerId) {
                    return PreAppendDecision.Rejected(
                        errorCode = ErrorCode.INVALID_PRODUCER_ID_MAPPING,
                        message = "Batch producerId (${slice.producerId}) does not match transactional_id producerId (${expectedTxnIdentity.producerId})",
                    )
                }
                if (slice.producerEpoch != expectedTxnIdentity.producerEpoch) {
                    return PreAppendDecision.Rejected(
                        errorCode = ErrorCode.INVALID_PRODUCER_EPOCH,
                        message = "Batch producerEpoch (${slice.producerEpoch}) does not match current epoch (${expectedTxnIdentity.producerEpoch})",
                    )
                }
            } else if (slice.isTransactional) {
                return PreAppendDecision.Rejected(
                    errorCode = ErrorCode.INVALID_TXN_STATE,
                    message = "Transactional RecordBatch produced without transactional_id in ProduceRequest",
                )
            }
        }

        // Fast-path check for exact idempotent retry within the 5-batch sliding window
        val firstSlice = prepared.batches.first()
        if (firstSlice.producerId != RecordBatchCodec.NO_PRODUCER_ID && firstSlice.producerId >= 0L) {
            val existingProducer = partState.producers[firstSlice.producerId]
            if (
                existingProducer != null &&
                prepared.batches.all {
                    it.producerId == firstSlice.producerId &&
                        it.producerEpoch == existingProducer.producerEpoch &&
                        it.baseSequence >= 0
                }
            ) {
                val deduplicatedOffset = existingProducer.findExactDuplicateBaseOffset(prepared.batches)
                if (deduplicatedOffset != null) {
                    return PreAppendDecision.Deduplicated(LogOffset(deduplicatedOffset))
                }
            }
        }

        val simulated = HashMap<Long, SimulatedProducerSeq>()
        for (slice in prepared.batches) {
            if (slice.producerId == RecordBatchCodec.NO_PRODUCER_ID) {
                continue
            }
            if (slice.producerId < 0L || slice.producerEpoch < 0 || slice.baseSequence < 0) {
                return PreAppendDecision.Rejected(
                    errorCode = ErrorCode.INVALID_REQUEST,
                    message = "Invalid idempotent header on ${tp.topic.value}-${tp.partition.value}: " +
                        "pid=${slice.producerId}, epoch=${slice.producerEpoch}, baseSeq=${slice.baseSequence}",
                )
            }

            val sliceLastSeq = addSequence(slice.baseSequence, slice.lastOffsetDelta)
            val current = simulated[slice.producerId] ?: partState.producers[slice.producerId]?.toSimulated()

            if (current == null) {
                if (slice.baseSequence != 0) {
                    return PreAppendDecision.Rejected(
                        errorCode = ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER,
                        message = "Expected baseSequence=0 for new producerId=${slice.producerId} on " +
                            "${tp.topic.value}-${tp.partition.value}, got ${slice.baseSequence}",
                    )
                }
                simulated[slice.producerId] = SimulatedProducerSeq(
                    epoch = slice.producerEpoch,
                    lastSequence = sliceLastSeq,
                    hasEpochHistory = true,
                )
            } else if (slice.producerEpoch < current.epoch) {
                return PreAppendDecision.Rejected(
                    errorCode = ErrorCode.INVALID_PRODUCER_EPOCH,
                    message = "Fenced producerEpoch=${slice.producerEpoch} < active=${current.epoch} for producerId=${slice.producerId}",
                )
            } else if (slice.producerEpoch > current.epoch || !current.hasEpochHistory) {
                if (slice.baseSequence != 0) {
                    return PreAppendDecision.Rejected(
                        errorCode = ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER,
                        message = "Expected baseSequence=0 for new epoch=${slice.producerEpoch} of producerId=${slice.producerId}, got ${slice.baseSequence}",
                    )
                }
                simulated[slice.producerId] = SimulatedProducerSeq(
                    epoch = slice.producerEpoch,
                    lastSequence = sliceLastSeq,
                    hasEpochHistory = true,
                )
            } else {
                val expectedNextSeq = addSequence(current.lastSequence, 1)
                when {
                    slice.baseSequence == expectedNextSeq -> {
                        simulated[slice.producerId] = SimulatedProducerSeq(
                            epoch = slice.producerEpoch,
                            lastSequence = sliceLastSeq,
                            hasEpochHistory = true,
                        )
                    }
                    isSequenceBefore(slice.baseSequence, expectedNextSeq) -> {
                        return PreAppendDecision.Rejected(
                            errorCode = ErrorCode.DUPLICATE_SEQUENCE_NUMBER,
                            message = "Duplicate/stale baseSequence=${slice.baseSequence} outside 5-batch window " +
                                "(expected $expectedNextSeq) for producerId=${slice.producerId}",
                        )
                    }
                    else -> {
                        return PreAppendDecision.Rejected(
                            errorCode = ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER,
                            message = "Out-of-order baseSequence=${slice.baseSequence} " +
                                "(expected $expectedNextSeq) for producerId=${slice.producerId}",
                        )
                    }
                }
            }
        }

        return PreAppendDecision.Proceed
    }

    private suspend fun completePreparedTransactionLocked(
        txnId: TransactionalId,
        runtime: TxnRuntimeState,
        isCommit: Boolean,
    ) {
        val partitionsToFinalize = runtime.partitions.toList()
        writeControlMarkersToPartitions(
            partitions = partitionsToFinalize,
            producerId = runtime.producerId,
            producerEpoch = runtime.producerEpoch,
            isCommit = isCommit,
        )
        runtime.partitions.clear()
        runtime.state = if (isCommit) TransactionState.COMPLETE_COMMIT else TransactionState.COMPLETE_ABORT
        runtime.txnStartTimestampMs = -1L
        runtime.txnLastUpdateTimestampMs = clock.millis()
        persistTxnStateLocked(txnId, runtime)
    }

    private suspend fun writeControlMarkersToPartitions(
        partitions: List<TopicPartition>,
        producerId: Long,
        producerEpoch: Short,
        isCommit: Boolean,
    ) {
        if (partitions.isEmpty()) return
        val now = clock.millis()
        for (tp in partitions) {
            val partState = partitionStates.computeIfAbsent(tp) { PartitionProducerRuntimeState() }
            val controlBatchBytes = RecordBatchCodec.encodeControlBatch(
                producerId = producerId,
                producerEpoch = producerEpoch,
                isCommit = isCommit,
                coordinatorEpoch = coordinatorEpoch,
                baseTimestamp = now,
            )
            logStore.appendGuarded(
                topic = tp.topic,
                partition = tp.partition,
                rawRecordsBytes = controlBatchBytes,
                afterWrite = { prepared ->
                    val markerOffset = prepared.batches.last().baseOffset
                    partState.onControlMarkerAppendedLocked(
                        producerId = producerId,
                        producerEpoch = producerEpoch,
                        isCommit = isCommit,
                        controlBatchOffset = markerOffset,
                    )
                },
            )
        }
    }

    private suspend fun replayDataPartitionState(tp: TopicPartition) {
        val plan = logStore.producerRecoveryPlan(tp.topic, tp.partition)
        if (plan.producerFloor == null && plan.closedSummaries.isEmpty() && plan.activeSegmentBaseOffset == null) {
            return
        }

        val partState = partitionStates.computeIfAbsent(tp) { PartitionProducerRuntimeState() }
        if (plan.producerFloor != null) {
            partState.applyProducerFloor(plan.producerFloor)
        }
        for (summary in plan.closedSummaries) {
            partState.applyClosedSegmentSummary(summary)
        }

        val activeBaseOffset = plan.activeSegmentBaseOffset ?: return
        val activeRaw = logStore.read(
            topic = tp.topic,
            partition = tp.partition,
            fetchOffset = LogOffset(activeBaseOffset),
            maxBytes = Int.MAX_VALUE,
        )
        if (activeRaw.sizeInBytes == 0) return

        val batches = RecordBatchCodec.decodeAllBatches(activeRaw.recordsBytes)
        for (batch in batches) {
            if (batch.isControlBatch) {
                val controlType = batch.records.firstOrNull()?.key?.let(ControlRecordType::decodeKey) ?: continue
                partState.onControlMarkerAppendedLocked(
                    producerId = batch.producerId,
                    producerEpoch = batch.producerEpoch,
                    isCommit = controlType == ControlRecordType.COMMIT,
                    controlBatchOffset = batch.baseOffset,
                )
            } else {
                partState.onDecodedDataBatchReplayed(batch)
            }
        }
    }

    private suspend fun allocateNextProducerId(): Long = pidAllocatorMutex.withLock {
        if (nextProducerId >= persistedProducerIdCeiling) {
            val newCeiling = nextProducerId + PRODUCER_ID_BLOCK_SIZE
            val record = RecordEntry(
                key = TransactionStateCodec.encodeProducerIdBlockKey(),
                value = TransactionStateCodec.encodeProducerIdBlockValue(
                    TransactionStateCodec.PersistedProducerIdBlock(
                        brokerId = brokerId,
                        nextProducerIdCeiling = newCeiling,
                    ),
                ),
            )
            val batchBytes = RecordBatchCodec.encodeBatch(
                records = listOf(record),
                baseTimestamp = clock.millis(),
            )
            logStore.append(
                topic = TRANSACTION_STATE_TOPIC,
                partition = PartitionId(0),
                rawRecordsBytes = batchBytes,
            )
            persistedProducerIdCeiling = newCeiling
        }
        val allocated = nextProducerId
        nextProducerId += 1L
        allocated
    }

    private suspend fun persistTxnStateLocked(
        txnId: TransactionalId,
        runtime: TxnRuntimeState,
    ) {
        val record = RecordEntry(
            key = TransactionStateCodec.encodeTxnMetadataKey(txnId),
            value = TransactionStateCodec.encodeTxnMetadataValue(
                TransactionStateCodec.PersistedTxnMetadata(
                    producerId = runtime.producerId,
                    producerEpoch = runtime.producerEpoch,
                    transactionTimeoutMs = runtime.transactionTimeoutMs,
                    state = runtime.state,
                    partitions = runtime.partitions.toSet(),
                    txnStartTimestampMs = runtime.txnStartTimestampMs,
                    txnLastUpdateTimestampMs = runtime.txnLastUpdateTimestampMs,
                ),
            ),
        )
        val batchBytes = RecordBatchCodec.encodeBatch(
            records = listOf(record),
            baseTimestamp = runtime.txnLastUpdateTimestampMs,
        )
        logStore.append(
            topic = TRANSACTION_STATE_TOPIC,
            partition = partitionForTransactionalId(txnId),
            rawRecordsBytes = batchBytes,
        )
    }

    private suspend fun ensureTransactionStateTopicRegistered(): TopicMetadata {
        clusterMetadata.getTopic(TRANSACTION_STATE_TOPIC)?.let { return it }

        val topicId = UUID.nameUUIDFromBytes(
            "koka-zero-internal-${TRANSACTION_STATE_TOPIC.value}".encodeToByteArray(),
        )
        val partitions = (0 until transactionStateNumPartitions).map { idx ->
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
                name = TRANSACTION_STATE_TOPIC,
                topicId = topicId,
                partitions = partitions,
            )
        } catch (_: TopicAlreadyExistsException) {
            clusterMetadata.getTopic(TRANSACTION_STATE_TOPIC)
                ?: TopicMetadata(topicId = topicId, name = TRANSACTION_STATE_TOPIC, partitions = partitions)
        }
    }

    private data class CachedBatchMeta(
        val baseSequence: Int,
        val lastSequence: Int,
        val baseOffset: Long,
        val lastOffset: Long,
    )

    private data class SimulatedProducerSeq(
        val epoch: Short,
        val lastSequence: Int,
        val hasEpochHistory: Boolean,
    )

    private class ProducerSequenceWindow(
        var producerEpoch: Short,
        var lastSequence: Int,
        var hasEpochHistory: Boolean,
    ) {
        val recentBatches = ArrayDeque<CachedBatchMeta>(MAX_RETAINED_PRODUCER_BATCHES)

        fun toSimulated(): SimulatedProducerSeq = SimulatedProducerSeq(
            epoch = producerEpoch,
            lastSequence = lastSequence,
            hasEpochHistory = hasEpochHistory,
        )

        fun recordBatch(
            epoch: Short,
            baseSequence: Int,
            lastSequence: Int,
            baseOffset: Long,
            lastOffset: Long,
        ) {
            if (epoch != producerEpoch) {
                recentBatches.clear()
                producerEpoch = epoch
            }
            this.lastSequence = lastSequence
            this.hasEpochHistory = true
            if (recentBatches.size >= MAX_RETAINED_PRODUCER_BATCHES) {
                recentBatches.removeFirst()
            }
            recentBatches.addLast(
                CachedBatchMeta(
                    baseSequence = baseSequence,
                    lastSequence = lastSequence,
                    baseOffset = baseOffset,
                    lastOffset = lastOffset,
                ),
            )
        }

        fun bumpEpochFromControlMarker(markerEpoch: Short) {
            if (markerEpoch > producerEpoch) {
                recentBatches.clear()
                producerEpoch = markerEpoch
                lastSequence = RecordBatchCodec.NO_SEQUENCE
                hasEpochHistory = false
            }
        }

        fun findExactDuplicateBaseOffset(slices: List<RecordBatchCodec.PreparedBatchSlice>): Long? {
            if (slices.isEmpty() || recentBatches.isEmpty()) return null
            val firstSlice = slices.first()
            val firstLastSeq = addSequence(firstSlice.baseSequence, firstSlice.lastOffsetDelta)
            val startIdx = recentBatches.indexOfFirst {
                it.baseSequence == firstSlice.baseSequence && it.lastSequence == firstLastSeq
            }
            if (startIdx < 0 || startIdx + slices.size > recentBatches.size) return null

            for (i in slices.indices) {
                val slice = slices[i]
                val expectedLastSeq = addSequence(slice.baseSequence, slice.lastOffsetDelta)
                val cached = recentBatches[startIdx + i]
                if (cached.baseSequence != slice.baseSequence || cached.lastSequence != expectedLastSeq) {
                    return null
                }
            }
            return recentBatches[startIdx].baseOffset
        }
    }

    private class PartitionProducerRuntimeState {
        val producers = HashMap<Long, ProducerSequenceWindow>()
        private val openTransactionsByProducer = LinkedHashMap<Long, Long>()
        private val completedAborted = ArrayList<CompletedAbortedTransaction>()

        @Volatile
        var firstUnstableOffset: Long? = null
            private set

        @Volatile
        var abortedTransactionsSnapshot: List<CompletedAbortedTransaction> = emptyList()
            private set

        fun onDataBatchesAppendedLocked(slices: List<RecordBatchCodec.PreparedBatchSlice>) {
            var openChanged = false
            for (slice in slices) {
                if (slice.producerId >= 0L && slice.baseSequence >= 0) {
                    val lastSeq = addSequence(slice.baseSequence, slice.lastOffsetDelta)
                    val window = producers.getOrPut(slice.producerId) {
                        ProducerSequenceWindow(
                            producerEpoch = slice.producerEpoch,
                            lastSequence = lastSeq,
                            hasEpochHistory = false,
                        )
                    }
                    window.recordBatch(
                        epoch = slice.producerEpoch,
                        baseSequence = slice.baseSequence,
                        lastSequence = lastSeq,
                        baseOffset = slice.baseOffset,
                        lastOffset = slice.lastOffset,
                    )
                }
                if (slice.isTransactional && slice.producerId >= 0L) {
                    if (!openTransactionsByProducer.containsKey(slice.producerId)) {
                        openTransactionsByProducer[slice.producerId] = slice.baseOffset
                        openChanged = true
                    }
                }
            }
            if (openChanged) {
                firstUnstableOffset = openTransactionsByProducer.values.minOrNull()
            }
        }

        fun onDecodedDataBatchReplayed(batch: br.com.ocartaxo.kokazero.storage.DecodedRecordBatch) {
            if (batch.producerId >= 0L && batch.baseSequence >= 0) {
                val lastSeq = addSequence(batch.baseSequence, batch.lastOffsetDelta)
                val window = producers.getOrPut(batch.producerId) {
                    ProducerSequenceWindow(
                        producerEpoch = batch.producerEpoch,
                        lastSequence = lastSeq,
                        hasEpochHistory = false,
                    )
                }
                window.recordBatch(
                    epoch = batch.producerEpoch,
                    baseSequence = batch.baseSequence,
                    lastSequence = lastSeq,
                    baseOffset = batch.baseOffset,
                    lastOffset = batch.baseOffset + batch.lastOffsetDelta.toLong(),
                )
            }
            if (batch.isTransactional && batch.producerId >= 0L) {
                if (!openTransactionsByProducer.containsKey(batch.producerId)) {
                    openTransactionsByProducer[batch.producerId] = batch.baseOffset
                    firstUnstableOffset = openTransactionsByProducer.values.minOrNull()
                }
            }
        }

        fun applyProducerFloor(floor: ProducerFloorSnapshot) {
            for ((pid, summary) in floor.producers) {
                if (pid >= 0L) {
                    applyProducerSummaryEntry(summary)
                }
            }
            for ((pid, firstOff) in floor.openTransactions) {
                if (pid >= 0L) {
                    openTransactionsByProducer.putIfAbsent(pid, firstOff)
                }
            }
            firstUnstableOffset = openTransactionsByProducer.values.minOrNull()
        }

        fun applyClosedSegmentSummary(summary: SegmentSummary) {
            for (marker in summary.leadingControlMarkers) {
                onControlMarkerAppendedLocked(
                    producerId = marker.producerId,
                    producerEpoch = marker.producerEpoch,
                    isCommit = marker.isCommit,
                    controlBatchOffset = marker.controlBatchOffset,
                )
            }
            var abortedChanged = false
            for (aborted in summary.abortedTransactions) {
                completedAborted.add(
                    CompletedAbortedTransaction(
                        producerId = aborted.producerId,
                        firstOffset = aborted.firstOffset,
                        lastOffset = aborted.lastOffset,
                    ),
                )
                abortedChanged = true
            }
            if (abortedChanged) {
                abortedTransactionsSnapshot = completedAborted.toList()
            }
            for (prod in summary.producers) {
                if (prod.producerId >= 0L) {
                    applyProducerSummaryEntry(prod)
                }
            }
            var openChanged = false
            for (open in summary.openTransactions) {
                if (open.producerId >= 0L && !openTransactionsByProducer.containsKey(open.producerId)) {
                    openTransactionsByProducer[open.producerId] = open.firstOffset
                    openChanged = true
                }
            }
            if (openChanged) {
                firstUnstableOffset = openTransactionsByProducer.values.minOrNull()
            }
        }

        private fun applyProducerSummaryEntry(prod: ProducerSequenceSummary) {
            val window = producers[prod.producerId]
            if (prod.recentBatches.isNotEmpty()) {
                val target = window ?: ProducerSequenceWindow(
                    producerEpoch = prod.producerEpoch,
                    lastSequence = prod.lastSequence,
                    hasEpochHistory = false,
                ).also { producers[prod.producerId] = it }
                if (prod.producerEpoch >= target.producerEpoch) {
                    for (batch in prod.recentBatches) {
                        target.recordBatch(
                            epoch = prod.producerEpoch,
                            baseSequence = batch.baseSequence,
                            lastSequence = batch.lastSequence,
                            baseOffset = batch.baseOffset,
                            lastOffset = batch.lastOffset,
                        )
                    }
                }
            } else if (window == null) {
                producers[prod.producerId] = ProducerSequenceWindow(
                    producerEpoch = prod.producerEpoch,
                    lastSequence = prod.lastSequence,
                    hasEpochHistory = prod.hasEpochHistory,
                )
            } else if (prod.producerEpoch > window.producerEpoch) {
                window.bumpEpochFromControlMarker(prod.producerEpoch)
                if (prod.hasEpochHistory) {
                    window.lastSequence = prod.lastSequence
                    window.hasEpochHistory = true
                }
            } else if (prod.producerEpoch == window.producerEpoch && prod.hasEpochHistory && !window.hasEpochHistory) {
                window.lastSequence = prod.lastSequence
                window.hasEpochHistory = true
            }
        }

        fun onControlMarkerAppendedLocked(
            producerId: Long,
            producerEpoch: Short,
            isCommit: Boolean,
            controlBatchOffset: Long,
        ) {
            if (producerId >= 0L) {
                val window = producers[producerId]
                if (window != null) {
                    window.bumpEpochFromControlMarker(producerEpoch)
                } else {
                    producers[producerId] = ProducerSequenceWindow(
                        producerEpoch = producerEpoch,
                        lastSequence = RecordBatchCodec.NO_SEQUENCE,
                        hasEpochHistory = false,
                    )
                }
            }

            val firstOffset = openTransactionsByProducer.remove(producerId)
            firstUnstableOffset = openTransactionsByProducer.values.minOrNull()

            if (!isCommit && firstOffset != null) {
                completedAborted.add(
                    CompletedAbortedTransaction(
                        producerId = producerId,
                        firstOffset = firstOffset,
                        lastOffset = controlBatchOffset,
                    ),
                )
                abortedTransactionsSnapshot = completedAborted.toList()
            }
        }
    }

    private class TxnRuntimeState {
        val mutex = Mutex()
        var registered: Boolean = false
        var producerId: Long = RecordBatchCodec.NO_PRODUCER_ID
        var producerEpoch: Short = RecordBatchCodec.NO_PRODUCER_EPOCH
        var transactionTimeoutMs: Int = 0
        var state: TransactionState = TransactionState.EMPTY
        val partitions = LinkedHashSet<TopicPartition>()
        var txnStartTimestampMs: Long = -1L
        var txnLastUpdateTimestampMs: Long = -1L

        fun toSnapshot(transactionalId: TransactionalId): TransactionSnapshot = TransactionSnapshot(
            transactionalId = transactionalId,
            producerId = producerId,
            producerEpoch = producerEpoch,
            transactionTimeoutMs = transactionTimeoutMs,
            state = state,
            partitions = partitions.toSet(),
            txnStartTimestampMs = txnStartTimestampMs,
            txnLastUpdateTimestampMs = txnLastUpdateTimestampMs,
        )
    }

    companion object {
        val TRANSACTION_STATE_TOPIC: TopicName = TopicName("__transaction_state")
        const val MAX_RETAINED_PRODUCER_BATCHES: Int = 5
        const val DEFAULT_TIMEOUT_SWEEP_INTERVAL_MS: Long = 500L
        private const val PRODUCER_ID_BLOCK_SIZE: Long = 1_000L

        private val INTERNAL_TOPICS: Set<TopicName> = setOf(
            ClusterMetadata.METADATA_TOPIC,
            GroupCoordinator.CONSUMER_OFFSETS_TOPIC,
            TRANSACTION_STATE_TOPIC,
        )

        fun isInternalTopic(topic: TopicName): Boolean = topic in INTERNAL_TOPICS

        internal fun addSequence(baseSequence: Int, delta: Int): Int =
            ((baseSequence.toLong() + delta.toLong()) and 0x7FFF_FFFFL).toInt()

        internal fun isSequenceBefore(candidate: Int, expected: Int): Boolean {
            val backwardDistance = (expected.toLong() - candidate.toLong()) and 0x7FFF_FFFFL
            return backwardDistance in 1L until (1L shl 30)
        }
    }
}
