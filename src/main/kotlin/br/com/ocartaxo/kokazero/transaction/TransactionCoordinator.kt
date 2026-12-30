package br.com.ocartaxo.kokazero.transaction

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.InternalTopicManager
import br.com.ocartaxo.kokazero.metadata.MetadataSnapshot
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.metadata.TopicAlreadyExistsException
import br.com.ocartaxo.kokazero.metadata.TopicMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.raft.InterBrokerRpcClient
import br.com.ocartaxo.kokazero.raft.KRaftController
import br.com.ocartaxo.kokazero.replication.ReplicaManager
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
    private val transactionStateReplicationFactor: Short = BrokerConfig.DEFAULT_TRANSACTION_STATE_LOG_REPLICATION_FACTOR,
    private val maxTransactionTimeoutMs: Int = BrokerConfig.DEFAULT_TRANSACTION_MAX_TIMEOUT_MS,
    private val timeoutSweepIntervalMs: Long = DEFAULT_TIMEOUT_SWEEP_INTERVAL_MS,
    private val coordinatorEpoch: Int = 0,
    private val clock: Clock = Clock.systemUTC(),
    private val replicaManager: ReplicaManager? = null,
    private val kraftController: KRaftController? = null,
    private val rpcClient: InterBrokerRpcClient? = null,
    private val internalTopicManager: InternalTopicManager? = null,
    private val groupCoordinator: GroupCoordinator? = null,
    private val internalWriteAckTimeoutMs: Int = DEFAULT_INTERNAL_WRITE_ACK_TIMEOUT_MS,
) : ReplicaManager.ReplicaBatchListener {
    init {
        require(transactionStateNumPartitions >= 1) {
            "transactionStateNumPartitions must be >= 1, got: $transactionStateNumPartitions"
        }
        require(maxTransactionTimeoutMs > 0) {
            "maxTransactionTimeoutMs must be > 0, got: $maxTransactionTimeoutMs"
        }
    }

    private val pidAllocatorsByPartition = ConcurrentHashMap<PartitionId, PartitionPidAllocator>()
    private val transactions = ConcurrentHashMap<TransactionalId, TxnRuntimeState>()
    private val partitionStates = ConcurrentHashMap<TopicPartition, PartitionProducerRuntimeState>()
    private val ownedPartitions = ConcurrentHashMap<PartitionId, OwnedPartitionEntry>()
    private val ownershipMutex = Mutex()

    @Volatile
    internal var partitionLoadDelayMs: Long = 0L

    @Volatile
    private var coordinatorScope: CoroutineScope? = null

    @Volatile
    private var effectiveTxnTopicPartitions: Int = transactionStateNumPartitions

    @Volatile
    private var timeoutSweepJob: Job? = null

    @Volatile
    private var topologyCollectorJob: Job? = null

    @Volatile
    private var initialized: Boolean = false

    /**
     * Initializes the coordinator: in standalone/unit-test mode (no [KRaftController]) ensures
     * `__transaction_state` exists immediately; in clustered KRaft mode avoids eager RF=1 creation
     * prior to quorum join and replays any already-registered partitions owned by this broker.
     */
    suspend fun initialize() {
        transactions.clear()
        partitionStates.clear()
        pidAllocatorsByPartition.clear()
        ownedPartitions.clear()

        val txnTopic = if (kraftController == null) {
            ensureTransactionStateTopicExists()
        } else {
            clusterMetadata.getTopic(TRANSACTION_STATE_TOPIC)
        }

        if (txnTopic != null) {
            effectiveTxnTopicPartitions = txnTopic.partitions.size.coerceAtLeast(1)
            for (partitionMeta in txnTopic.partitions) {
                if (partitionMeta.leaderId == brokerId) {
                    replayTxnPartitionFromLog(partitionMeta.partitionId, effectiveTxnTopicPartitions)
                    ownedPartitions[partitionMeta.partitionId] = OwnedPartitionEntry(
                        partitionId = partitionMeta.partitionId,
                        leaderEpoch = partitionMeta.leaderEpoch,
                        state = PartitionLoadState.ACTIVE,
                    )
                }
            }
        }

        // Rebuild per-partition producer sequence windows, open transactions (LSO), and aborted indexes
        val allPartitions = logStore.knownTopicPartitions()
        for (tp in allPartitions) {
            if (isInternalTopic(tp.topic)) continue
            replayDataPartitionState(tp)
        }

        // Complete any pending two-phase PREPARE_COMMIT / PREPARE_ABORT transitions interrupted before shutdown
        for ((txnId, runtime) in transactions) {
            val txnPart = partitionForTransactionalId(txnId)
            val activeEpoch = ownedPartitions[txnPart]?.leaderEpoch ?: continue
            runtime.mutex.withLock {
                when (runtime.state) {
                    TransactionState.PREPARE_COMMIT -> {
                        completePreparedTransactionLocked(txnId, runtime, isCommit = true, leaderEpoch = activeEpoch)
                    }
                    TransactionState.PREPARE_ABORT -> {
                        completePreparedTransactionLocked(txnId, runtime, isCommit = false, leaderEpoch = activeEpoch)
                    }
                    else -> Unit
                }
            }
        }

        initialized = true
        logger.info {
            "Initialized TransactionCoordinator (__transaction_state partitions=$effectiveTxnTopicPartitions, " +
                "ownedPartitions=${ownedPartitions.keys.map { it.value }.sorted()}, activeTransactionalIds=${transactions.size})"
        }
    }

    fun start(scope: CoroutineScope) {
        coordinatorScope = scope
        if (topologyCollectorJob?.isActive != true) {
            topologyCollectorJob = scope.launch(CoroutineName("koka-txn-topology-$brokerId")) {
                reconcileOwnedPartitions(clusterMetadata.currentSnapshot())
                clusterMetadata.snapshot.collect { snap ->
                    reconcileOwnedPartitions(snap)
                }
            }
        }

        if (timeoutSweepIntervalMs <= 0L) return
        if (timeoutSweepJob?.isActive == true) return

        timeoutSweepJob = scope.launch(CoroutineName("koka-txn-timeout-reaper-$brokerId")) {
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
        val topoJob = topologyCollectorJob
        topologyCollectorJob = null
        if (topoJob != null) {
            topoJob.cancelAndJoin()
        }

        val job = timeoutSweepJob
        timeoutSweepJob = null
        if (job != null) {
            job.cancelAndJoin()
        }

        ownershipMutex.withLock {
            for (entry in ownedPartitions.values) {
                entry.loadJob?.cancel()
            }
            ownedPartitions.clear()
        }
    }

    suspend fun ensureTransactionStateTopicExists(): TopicMetadata? {
        clusterMetadata.getTopic(TRANSACTION_STATE_TOPIC)?.let {
            effectiveTxnTopicPartitions = it.partitions.size.coerceAtLeast(1)
            return it
        }
        val created = if (internalTopicManager != null) {
            internalTopicManager.ensureInternalTopic(
                topicName = TRANSACTION_STATE_TOPIC,
                numPartitions = transactionStateNumPartitions,
                desiredReplicationFactor = transactionStateReplicationFactor,
                uuidSeedPrefix = "koka-zero-internal-",
            )
        } else {
            ensureTransactionStateTopicRegistered()
        }
        if (created != null) {
            effectiveTxnTopicPartitions = created.partitions.size.coerceAtLeast(1)
        }
        return created
    }

    fun partitionForTransactionalId(transactionalId: TransactionalId): PartitionId =
        partitionForTransactionalId(transactionalId, effectiveTxnTopicPartitions.coerceAtLeast(1))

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
            return allocateIdempotentProducerId(transactionTimeoutMs)
        }

        if (transactionalIdRaw.isBlank()) {
            return InitProducerIdOutcome(errorCode = ErrorCode.INVALID_REQUEST)
        }
        if (transactionTimeoutMs <= 0 || transactionTimeoutMs > maxTransactionTimeoutMs) {
            return InitProducerIdOutcome(errorCode = ErrorCode.INVALID_TRANSACTION_TIMEOUT)
        }

        val txnId = TransactionalId(transactionalIdRaw)
        val targetPartition = partitionForTransactionalId(txnId)
        val activePartition = when (val ownership = requireOwnedActivePartition(targetPartition)) {
            is PartitionOwnershipCheck.Unavailable -> return InitProducerIdOutcome(errorCode = ownership.errorCode)
            is PartitionOwnershipCheck.Active -> ownership
        }
        val txnPartitionId = activePartition.partition.partitionId
        val activeLeaderEpoch = activePartition.leaderEpoch

        val runtime = transactions.computeIfAbsent(txnId) { TxnRuntimeState() }

        return runtime.mutex.withLock {
            if (runtime.state == TransactionState.PREPARE_COMMIT || runtime.state == TransactionState.PREPARE_ABORT) {
                return@withLock InitProducerIdOutcome(errorCode = ErrorCode.CONCURRENT_TRANSACTIONS)
            }

            if (!runtime.registered) {
                if (expectedProducerId >= 0L) {
                    return@withLock InitProducerIdOutcome(errorCode = ErrorCode.INVALID_PRODUCER_ID_MAPPING)
                }
                val newPid = allocateNextProducerId(txnPartitionId, activeLeaderEpoch)
                    ?: return@withLock InitProducerIdOutcome(errorCode = ErrorCode.NOT_COORDINATOR)
                val now = clock.millis()
                runtime.registered = true
                runtime.producerId = newPid
                runtime.producerEpoch = 0
                runtime.transactionTimeoutMs = transactionTimeoutMs
                runtime.state = TransactionState.EMPTY
                runtime.partitions.clear()
                runtime.txnStartTimestampMs = -1L
                runtime.txnLastUpdateTimestampMs = now

                val persistErr = persistTxnStateLocked(txnId, runtime, activeLeaderEpoch)
                if (persistErr != ErrorCode.NONE) {
                    runtime.registered = false
                    return@withLock InitProducerIdOutcome(errorCode = persistErr)
                }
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
                val fresh = allocateNextProducerId(txnPartitionId, activeLeaderEpoch)
                    ?: return@withLock InitProducerIdOutcome(errorCode = ErrorCode.NOT_COORDINATOR)
                ProducerIdAndEpoch(fresh, 0)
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
                val prepErr = persistTxnStateLocked(txnId, runtime, activeLeaderEpoch)
                if (prepErr != ErrorCode.NONE) {
                    return@withLock InitProducerIdOutcome(errorCode = prepErr)
                }

                writeControlMarkersToPartitions(
                    partitions = partitionsToAbort,
                    producerId = previousPid,
                    producerEpoch = fencingMarkerEpoch,
                    isCommit = false,
                    coordinatorEpoch = activeLeaderEpoch,
                    txnPartitionId = txnPartitionId,
                )

                runtime.partitions.clear()
                runtime.state = TransactionState.COMPLETE_ABORT
                runtime.txnStartTimestampMs = -1L
                runtime.txnLastUpdateTimestampMs = clock.millis()
                val compErr = persistTxnStateLocked(txnId, runtime, activeLeaderEpoch)
                if (compErr != ErrorCode.NONE) {
                    return@withLock InitProducerIdOutcome(errorCode = compErr)
                }
            } else {
                runtime.producerId = nextIdAndEpoch.producerId
                runtime.producerEpoch = nextIdAndEpoch.producerEpoch
                runtime.transactionTimeoutMs = transactionTimeoutMs
                runtime.state = TransactionState.EMPTY
                runtime.partitions.clear()
                runtime.txnStartTimestampMs = -1L
                runtime.txnLastUpdateTimestampMs = clock.millis()
                val err = persistTxnStateLocked(txnId, runtime, activeLeaderEpoch)
                if (err != ErrorCode.NONE) {
                    return@withLock InitProducerIdOutcome(errorCode = err)
                }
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
        val activePartition = when (val ownership = requireOwnedActivePartition(partitionForTransactionalId(txnId))) {
            is PartitionOwnershipCheck.Unavailable -> {
                return AddPartitionsToTxnOutcome(
                    topLevelError = ownership.errorCode,
                    partitionErrors = partitions.associateWith { ownership.errorCode },
                )
            }
            is PartitionOwnershipCheck.Active -> ownership
        }
        val activeLeaderEpoch = activePartition.leaderEpoch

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
                        val persistErr = persistTxnStateLocked(txnId, runtime, activeLeaderEpoch)
                        if (persistErr != ErrorCode.NONE) {
                            return@withLock AddPartitionsToTxnOutcome(
                                topLevelError = persistErr,
                                partitionErrors = partitions.associateWith { persistErr },
                            )
                        }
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
     * Handles `AddOffsetsToTxn` (API Key 25): registers the group's `__consumer_offsets` partition
     * in the active transaction and persists the state with `acks = -1` in `__transaction_state`.
     */
    suspend fun addOffsetsToTxn(
        transactionalIdRaw: String,
        producerId: Long,
        producerEpoch: Short,
        groupIdRaw: String,
    ): AddOffsetsToTxnOutcome {
        if (transactionalIdRaw.isBlank() || groupIdRaw.isBlank() || producerId < 0L || producerEpoch < 0) {
            return AddOffsetsToTxnOutcome(ErrorCode.INVALID_REQUEST)
        }

        val txnId = TransactionalId(transactionalIdRaw)
        val activePartition = when (val ownership = requireOwnedActivePartition(partitionForTransactionalId(txnId))) {
            is PartitionOwnershipCheck.Unavailable -> return AddOffsetsToTxnOutcome(ownership.errorCode)
            is PartitionOwnershipCheck.Active -> ownership
        }
        val activeLeaderEpoch = activePartition.leaderEpoch

        val offsetsTopic = groupCoordinator?.ensureOffsetsTopicExists()
            ?: return AddOffsetsToTxnOutcome(ErrorCode.COORDINATOR_NOT_AVAILABLE)
        val offsetsPartition = GroupCoordinator.partitionForGroup(
            groupId = GroupId(groupIdRaw),
            numPartitions = offsetsTopic.partitions.size,
        )
        val offsetsTp = TopicPartition(GroupCoordinator.CONSUMER_OFFSETS_TOPIC, offsetsPartition)

        val runtime = transactions[txnId]
            ?: return AddOffsetsToTxnOutcome(ErrorCode.INVALID_PRODUCER_ID_MAPPING)

        return runtime.mutex.withLock {
            if (!runtime.registered || runtime.producerId != producerId) {
                return@withLock AddOffsetsToTxnOutcome(ErrorCode.INVALID_PRODUCER_ID_MAPPING)
            }
            if (runtime.producerEpoch != producerEpoch) {
                return@withLock AddOffsetsToTxnOutcome(ErrorCode.INVALID_PRODUCER_EPOCH)
            }
            if (runtime.state == TransactionState.PREPARE_COMMIT || runtime.state == TransactionState.PREPARE_ABORT) {
                return@withLock AddOffsetsToTxnOutcome(ErrorCode.CONCURRENT_TRANSACTIONS)
            }
            if (runtime.state == TransactionState.DEAD) {
                return@withLock AddOffsetsToTxnOutcome(ErrorCode.INVALID_TXN_STATE)
            }

            val now = clock.millis()
            val startingNewTxn = runtime.state != TransactionState.ONGOING
            val added = runtime.partitions.add(offsetsTp)
            if (startingNewTxn || added) {
                if (startingNewTxn) {
                    runtime.state = TransactionState.ONGOING
                    runtime.txnStartTimestampMs = now
                }
                runtime.txnLastUpdateTimestampMs = now
                val persistErr = persistTxnStateLocked(txnId, runtime, activeLeaderEpoch)
                if (persistErr != ErrorCode.NONE) {
                    return@withLock AddOffsetsToTxnOutcome(persistErr)
                }
            }
            AddOffsetsToTxnOutcome(ErrorCode.NONE)
        }
    }

    /**
     * Handles `WriteTxnMarkers` (API Key 27, v1) arriving on partition leaders:
     * validates partition leadership and `coordinator_epoch` fencing, appends the `COMMIT`/`ABORT`
     * control batch, awaits `acks = -1` replication, and notifies `GroupCoordinator` for `__consumer_offsets`.
     */
    suspend fun handleWriteTxnMarkers(request: WriteTxnMarkersRequestData): WriteTxnMarkersResponseData {
        val markerResults = ArrayList<WriteTxnMarkerResultWire>(request.markers.size)
        for (marker in request.markers) {
            val topicResults = ArrayList<WriteTxnMarkerTopicResultWire>(marker.topics.size)
            for (topicWire in marker.topics) {
                val topicName = TopicName(topicWire.name)
                val partResults = ArrayList<WriteTxnMarkerPartitionResultWire>(topicWire.partitionIndexes.size)
                for (partIdx in topicWire.partitionIndexes) {
                    val tp = TopicPartition(topicName, PartitionId(partIdx))
                    val err = writeSingleControlMarkerLocally(
                        tp = tp,
                        producerId = marker.producerId,
                        producerEpoch = marker.producerEpoch,
                        isCommit = marker.transactionResult,
                        markerCoordinatorEpoch = marker.coordinatorEpoch,
                    )
                    partResults.add(
                        WriteTxnMarkerPartitionResultWire(
                            partitionIndex = partIdx,
                            errorCode = err,
                        ),
                    )
                }
                topicResults.add(
                    WriteTxnMarkerTopicResultWire(
                        name = topicWire.name,
                        partitions = partResults,
                    ),
                )
            }
            markerResults.add(
                WriteTxnMarkerResultWire(
                    producerId = marker.producerId,
                    topics = topicResults,
                ),
            )
        }
        return WriteTxnMarkersResponseData(markers = markerResults)
    }

    override suspend fun onReplicatedBatchesAppended(tp: TopicPartition, rawRecordsBytes: ByteArray) {
        if (isInternalTopic(tp.topic)) return
        val partState = partitionStates.computeIfAbsent(tp) { PartitionProducerRuntimeState() }
        val decodedBatches = runCatching { RecordBatchCodec.decodeAllBatches(rawRecordsBytes) }.getOrNull() ?: return
        synchronized(partState) {
            for (batch in decodedBatches) {
                if (batch.isControlBatch) {
                    val firstRec = batch.records.firstOrNull()
                    val controlType = firstRec?.key?.let(ControlRecordType::decodeKey) ?: continue
                    val coordEpoch = firstRec.value?.let(ControlRecordType::decodeCoordinatorEpoch)
                    partState.onControlMarkerAppendedLocked(
                        producerId = batch.producerId,
                        producerEpoch = batch.producerEpoch,
                        isCommit = controlType == ControlRecordType.COMMIT,
                        controlBatchOffset = batch.baseOffset,
                        coordinatorEpoch = coordEpoch,
                    )
                } else {
                    partState.onDecodedDataBatchReplayed(batch)
                }
            }
        }
    }

    override suspend fun onPartitionTruncatedOrReset(tp: TopicPartition) {
        if (isInternalTopic(tp.topic)) return
        partitionStates.remove(tp)
        replayDataPartitionState(tp)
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
        val activePartition = when (val ownership = requireOwnedActivePartition(partitionForTransactionalId(txnId))) {
            is PartitionOwnershipCheck.Unavailable -> return EndTxnOutcome(ownership.errorCode)
            is PartitionOwnershipCheck.Active -> ownership
        }
        val activeLeaderEpoch = activePartition.leaderEpoch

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
                    val previousStart = runtime.txnStartTimestampMs
                    val previousUpdate = runtime.txnLastUpdateTimestampMs
                    runtime.state = if (committed) {
                        TransactionState.PREPARE_COMMIT
                    } else {
                        TransactionState.PREPARE_ABORT
                    }
                    runtime.txnLastUpdateTimestampMs = clock.millis()
                    val prepErr = persistTxnStateLocked(txnId, runtime, activeLeaderEpoch)
                    if (prepErr != ErrorCode.NONE) {
                        runtime.state = TransactionState.ONGOING
                        runtime.txnStartTimestampMs = previousStart
                        runtime.txnLastUpdateTimestampMs = previousUpdate
                        return@withLock EndTxnOutcome(prepErr)
                    }

                    completePreparedTransactionLocked(txnId, runtime, isCommit = committed, leaderEpoch = activeLeaderEpoch)
                }
                TransactionState.PREPARE_COMMIT -> {
                    if (committed) {
                        completePreparedTransactionLocked(txnId, runtime, isCommit = true, leaderEpoch = activeLeaderEpoch)
                    } else {
                        EndTxnOutcome(ErrorCode.INVALID_TXN_STATE)
                    }
                }
                TransactionState.PREPARE_ABORT -> {
                    if (!committed) {
                        completePreparedTransactionLocked(txnId, runtime, isCommit = false, leaderEpoch = activeLeaderEpoch)
                    } else {
                        EndTxnOutcome(ErrorCode.INVALID_TXN_STATE)
                    }
                }
                TransactionState.COMPLETE_COMMIT -> {
                    if (committed) EndTxnOutcome(ErrorCode.NONE) else EndTxnOutcome(ErrorCode.INVALID_TXN_STATE)
                }
                TransactionState.COMPLETE_ABORT -> {
                    if (!committed) EndTxnOutcome(ErrorCode.NONE) else EndTxnOutcome(ErrorCode.INVALID_TXN_STATE)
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
            val isLocalTxnCoordinator = kraftController == null ||
                ownedPartitions.containsKey(partitionForTransactionalId(txnId))
            if (isLocalTxnCoordinator) {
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
                // Data partition leader differs from TransactionCoordinator broker: enforce batch-level transactional flags
                null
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
                synchronized(partState) {
                    validateBeforeAppendLocked(
                        tp = tp,
                        partState = partState,
                        prepared = prepared,
                        expectedTxnIdentity = expectedTxnIdentity,
                        isTransactionalRequest = transactionalIdRaw != null,
                    )
                }
            },
            afterWrite = { prepared ->
                synchronized(partState) {
                    partState.onDataBatchesAppendedLocked(prepared.batches)
                }
            },
        )
    }

    internal suspend fun abortTimedOutTransactions(nowMs: Long): Int {
        var abortedCount = 0
        for ((txnId, runtime) in transactions) {
            val txnPart = partitionForTransactionalId(txnId)
            val ownedEntry = ownedPartitions[txnPart]
            if (ownedEntry == null || ownedEntry.state != PartitionLoadState.ACTIVE) continue
            val activeLeaderEpoch = ownedEntry.leaderEpoch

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
                        val freshPid = allocateNextProducerId(txnPart, activeLeaderEpoch)
                            ?: return@withLock false
                        ProducerIdAndEpoch(freshPid, 0)
                    }
                    val markerEpoch = if (bumped.producerId == timedOutPid) bumped.producerEpoch else Short.MAX_VALUE
                    val partitionsToAbort = runtime.partitions.toList()

                    runtime.producerId = bumped.producerId
                    runtime.producerEpoch = bumped.producerEpoch
                    runtime.state = TransactionState.PREPARE_ABORT
                    runtime.txnLastUpdateTimestampMs = nowMs
                    if (persistTxnStateLocked(txnId, runtime, activeLeaderEpoch) != ErrorCode.NONE) {
                        return@withLock false
                    }

                    writeControlMarkersToPartitions(
                        partitions = partitionsToAbort,
                        producerId = timedOutPid,
                        producerEpoch = markerEpoch,
                        isCommit = false,
                        coordinatorEpoch = activeLeaderEpoch,
                        txnPartitionId = txnPart,
                    )

                    runtime.partitions.clear()
                    runtime.state = TransactionState.COMPLETE_ABORT
                    runtime.txnStartTimestampMs = -1L
                    runtime.txnLastUpdateTimestampMs = nowMs
                    persistTxnStateLocked(txnId, runtime, activeLeaderEpoch)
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
        isTransactionalRequest: Boolean,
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
            } else if (isTransactionalRequest) {
                if (!slice.isTransactional) {
                    return PreAppendDecision.Rejected(
                        errorCode = ErrorCode.INVALID_TXN_STATE,
                        message = "Transactional Produce requires IS_TRANSACTIONAL attribute bit on RecordBatch",
                    )
                }
                if (slice.producerId < 0L || slice.producerEpoch < 0 || slice.baseSequence < 0) {
                    return PreAppendDecision.Rejected(
                        errorCode = ErrorCode.INVALID_REQUEST,
                        message = "Transactional RecordBatch requires valid producerId/epoch/sequence",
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
        leaderEpoch: Int,
    ): EndTxnOutcome {
        val partitionsToFinalize = runtime.partitions.toList()
        val txnPartitionId = partitionForTransactionalId(txnId)
        val markersWritten = writeControlMarkersToPartitions(
            partitions = partitionsToFinalize,
            producerId = runtime.producerId,
            producerEpoch = runtime.producerEpoch,
            isCommit = isCommit,
            coordinatorEpoch = leaderEpoch,
            txnPartitionId = txnPartitionId,
        )
        if (!markersWritten) {
            return EndTxnOutcome(ErrorCode.NOT_COORDINATOR)
        }
        runtime.partitions.clear()
        runtime.state = if (isCommit) TransactionState.COMPLETE_COMMIT else TransactionState.COMPLETE_ABORT
        runtime.txnStartTimestampMs = -1L
        runtime.txnLastUpdateTimestampMs = clock.millis()
        val persistErr = persistTxnStateLocked(txnId, runtime, leaderEpoch)
        return EndTxnOutcome(persistErr)
    }

    private suspend fun writeSingleControlMarkerLocally(
        tp: TopicPartition,
        producerId: Long,
        producerEpoch: Short,
        isCommit: Boolean,
        markerCoordinatorEpoch: Int,
    ): ErrorCode {
        val partMeta = clusterMetadata.getTopic(tp.topic)?.findPartition(tp.partition)
            ?: return ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
        if (replicaManager != null && partMeta.leaderId != brokerId) {
            return ErrorCode.NOT_LEADER_OR_FOLLOWER
        }
        if (kraftController != null && !kraftController.isSingleNodeQuorum() && partMeta.leaderId != brokerId) {
            return ErrorCode.NOT_LEADER_OR_FOLLOWER
        }

        val partState = partitionStates[tp] ?: run {
            if (tp.topic == GroupCoordinator.CONSUMER_OFFSETS_TOPIC) {
                replayDataPartitionState(tp)
            }
            partitionStates.computeIfAbsent(tp) { PartitionProducerRuntimeState() }
        }

        val now = clock.millis()
        val controlBatchBytes = RecordBatchCodec.encodeControlBatch(
            producerId = producerId,
            producerEpoch = producerEpoch,
            isCommit = isCommit,
            coordinatorEpoch = markerCoordinatorEpoch,
            baseTimestamp = now,
            partitionLeaderEpoch = partMeta.leaderEpoch,
        )

        val appendResult = try {
            logStore.appendGuarded(
                topic = tp.topic,
                partition = tp.partition,
                rawRecordsBytes = controlBatchBytes,
                beforeWrite = {
                    synchronized(partState) {
                        val lastCoord = partState.lastCoordinatorEpoch(producerId)
                        if (lastCoord != null && markerCoordinatorEpoch < lastCoord) {
                            PreAppendDecision.Rejected(
                                errorCode = ErrorCode.TRANSACTION_COORDINATOR_FENCED,
                                message = "Fenced coordinatorEpoch=$markerCoordinatorEpoch < lastSeen=$lastCoord for pid=$producerId on ${tp.topic.value}-${tp.partition.value}",
                            )
                        } else {
                            PreAppendDecision.Proceed
                        }
                    }
                },
                afterWrite = { prepared ->
                    val markerOffset = prepared.batches.last().baseOffset
                    synchronized(partState) {
                        partState.onControlMarkerAppendedLocked(
                            producerId = producerId,
                            producerEpoch = producerEpoch,
                            isCommit = isCommit,
                            controlBatchOffset = markerOffset,
                            coordinatorEpoch = markerCoordinatorEpoch,
                        )
                    }
                },
            )
        } catch (e: BatchAppendRejectedException) {
            return e.errorCode
        }

        val repMgr = replicaManager
        if (repMgr != null) {
            val updatedHw = repMgr.onLeaderLocalAppend(tp, partMeta, appendResult.nextOffset)
            if (updatedHw.value < appendResult.nextOffset.value) {
                val replicated = repMgr.awaitHighWatermark(
                    tp = tp,
                    requiredOffset = appendResult.nextOffset,
                    timeoutMs = internalWriteAckTimeoutMs,
                )
                if (!replicated) {
                    val refreshed = clusterMetadata.getTopic(tp.topic)?.findPartition(tp.partition)
                    return if (refreshed == null || refreshed.leaderId != brokerId) {
                        ErrorCode.NOT_LEADER_OR_FOLLOWER
                    } else {
                        ErrorCode.REQUEST_TIMED_OUT
                    }
                }
            }
        }

        if (tp.topic == GroupCoordinator.CONSUMER_OFFSETS_TOPIC) {
            groupCoordinator?.onTransactionalMarkerWritten(
                partitionId = tp.partition,
                producerId = producerId,
                producerEpoch = producerEpoch,
                isCommit = isCommit,
            )
        }
        return ErrorCode.NONE
    }

    private suspend fun writeControlMarkersToPartitions(
        partitions: List<TopicPartition>,
        producerId: Long,
        producerEpoch: Short,
        isCommit: Boolean,
        coordinatorEpoch: Int = this.coordinatorEpoch,
        txnPartitionId: PartitionId? = null,
    ): Boolean {
        if (partitions.isEmpty()) return true
        val controller = kraftController
        if (controller == null || controller.isSingleNodeQuorum()) {
            for (tp in partitions) {
                val err = writeSingleControlMarkerLocally(
                    tp = tp,
                    producerId = producerId,
                    producerEpoch = producerEpoch,
                    isCommit = isCommit,
                    markerCoordinatorEpoch = coordinatorEpoch,
                )
                if (err != ErrorCode.NONE) return false
            }
            return true
        }

        val remaining = LinkedHashSet(partitions)
        var backoffMs = MARKER_INITIAL_RETRY_BACKOFF_MS
        val deadlineMs = clock.millis() + MARKER_TOTAL_RETRY_TIMEOUT_MS

        while (remaining.isNotEmpty()) {
            if (txnPartitionId != null) {
                val owned = ownedPartitions[txnPartitionId]
                if (owned == null || owned.leaderEpoch != coordinatorEpoch) {
                    return false
                }
            }

            val snapshot = clusterMetadata.currentSnapshot()
            val byLeader = LinkedHashMap<Int, MutableList<TopicPartition>>()
            for (tp in remaining) {
                val leaderId = snapshot.topicsByName[tp.topic]?.findPartition(tp.partition)?.leaderId ?: -1
                if (leaderId >= 0) {
                    byLeader.getOrPut(leaderId) { ArrayList() }.add(tp)
                }
            }

            var fenced = false
            for ((leaderId, leaderPartitions) in byLeader) {
                if (leaderId == brokerId) {
                    for (tp in leaderPartitions) {
                        val err = writeSingleControlMarkerLocally(
                            tp = tp,
                            producerId = producerId,
                            producerEpoch = producerEpoch,
                            isCommit = isCommit,
                            markerCoordinatorEpoch = coordinatorEpoch,
                        )
                        if (err == ErrorCode.NONE) {
                            remaining.remove(tp)
                        } else if (err == ErrorCode.TRANSACTION_COORDINATOR_FENCED) {
                            fenced = true
                            break
                        }
                    }
                } else {
                    val endpoint = controller.resolveBrokerEndpoint(leaderId) ?: continue
                    val client = rpcClient ?: continue
                    val topicWires = leaderPartitions.groupBy { it.topic.value }.map { (topicName, tps) ->
                        WriteTxnMarkerTopicWire(
                            name = topicName,
                            partitionIndexes = tps.map { it.partition.value },
                        )
                    }
                    val req = WriteTxnMarkersRequestData(
                        markers = listOf(
                            WriteTxnMarkerEntryWire(
                                producerId = producerId,
                                producerEpoch = producerEpoch,
                                transactionResult = isCommit,
                                topics = topicWires,
                                coordinatorEpoch = coordinatorEpoch,
                            ),
                        ),
                    )
                    val resp = client.sendWriteTxnMarkers(
                        host = endpoint.first,
                        port = endpoint.second,
                        request = req,
                    ) ?: continue

                    for (markerRes in resp.markers) {
                        if (markerRes.producerId != producerId) continue
                        for (topicRes in markerRes.topics) {
                            val tName = TopicName(topicRes.name)
                            for (partRes in topicRes.partitions) {
                                val tp = TopicPartition(tName, PartitionId(partRes.partitionIndex))
                                when (partRes.errorCode) {
                                    ErrorCode.NONE -> remaining.remove(tp)
                                    ErrorCode.TRANSACTION_COORDINATOR_FENCED -> fenced = true
                                    else -> Unit
                                }
                            }
                        }
                    }
                }
                if (fenced) break
            }

            if (fenced) return false
            if (remaining.isEmpty()) return true
            if (clock.millis() >= deadlineMs) return false
            delay(backoffMs)
            backoffMs = (backoffMs * 2L).coerceAtMost(MARKER_MAX_RETRY_BACKOFF_MS)
        }
        return true
    }

    private suspend fun replayDataPartitionState(tp: TopicPartition) {
        val plan = logStore.producerRecoveryPlan(tp.topic, tp.partition)
        if (plan.producerFloor == null && plan.closedSummaries.isEmpty() && plan.activeSegmentBaseOffset == null) {
            return
        }

        val partState = partitionStates.computeIfAbsent(tp) { PartitionProducerRuntimeState() }
        synchronized(partState) {
            if (plan.producerFloor != null) {
                partState.applyProducerFloor(plan.producerFloor)
            }
            for (summary in plan.closedSummaries) {
                partState.applyClosedSegmentSummary(summary)
            }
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
        synchronized(partState) {
            for (batch in batches) {
                if (batch.isControlBatch) {
                    val firstRec = batch.records.firstOrNull()
                    val controlType = firstRec?.key?.let(ControlRecordType::decodeKey) ?: continue
                    val coordEpoch = firstRec.value?.let(ControlRecordType::decodeCoordinatorEpoch)
                    partState.onControlMarkerAppendedLocked(
                        producerId = batch.producerId,
                        producerEpoch = batch.producerEpoch,
                        isCommit = controlType == ControlRecordType.COMMIT,
                        controlBatchOffset = batch.baseOffset,
                        coordinatorEpoch = coordEpoch,
                    )
                } else {
                    partState.onDecodedDataBatchReplayed(batch)
                }
            }
        }
    }

    private suspend fun allocateIdempotentProducerId(transactionTimeoutMs: Int): InitProducerIdOutcome {
        val deadlineMs = clock.millis() + IDEMPOTENT_INIT_RETRY_WINDOW_MS

        while (true) {
            val topicMeta = ensureTransactionStateTopicExists()
            if (topicMeta != null) {
                reconcileOwnedPartitions(clusterMetadata.currentSnapshot())

                val localOwned = ownedPartitions.entries
                    .filter { it.value.state == PartitionLoadState.ACTIVE }
                    .maxByOrNull { pidAllocatorsByPartition[it.key]?.nextProducerId ?: 0L }
                if (localOwned != null) {
                    val allocatedPid = allocateNextProducerId(localOwned.key, localOwned.value.leaderEpoch)
                    if (allocatedPid != null) {
                        return InitProducerIdOutcome(
                            errorCode = ErrorCode.NONE,
                            producerId = allocatedPid,
                            producerEpoch = 0,
                        )
                    }
                }

                val part0 = topicMeta.findPartition(PartitionId(0))
                if (part0 != null && part0.leaderId == brokerId) {
                    val ownership = requireOwnedActivePartition(PartitionId(0))
                    if (ownership is PartitionOwnershipCheck.Active) {
                        val allocatedPid = allocateNextProducerId(ownership.partition.partitionId, ownership.leaderEpoch)
                        if (allocatedPid != null) {
                            return InitProducerIdOutcome(
                                errorCode = ErrorCode.NONE,
                                producerId = allocatedPid,
                                producerEpoch = 0,
                            )
                        }
                    }
                } else if (part0 != null && part0.leaderId >= 0) {
                    val endpoint = kraftController?.resolveBrokerEndpoint(part0.leaderId)
                    val client = rpcClient
                    if (endpoint != null && client != null) {
                        val respReader = client.sendFlexibleRequest(
                            host = endpoint.first,
                            port = endpoint.second,
                            lane = InterBrokerRpcClient.ChannelLane.CONTROL,
                            apiKey = ApiKey.INIT_PRODUCER_ID,
                            apiVersion = 4,
                        ) {
                            writeCompactNullableString(null)
                            writeInt32(transactionTimeoutMs)
                            writeInt64(RecordBatchCodec.NO_PRODUCER_ID)
                            writeInt16(RecordBatchCodec.NO_PRODUCER_EPOCH)
                            writeEmptyTagBuffer()
                        }
                        if (respReader != null) {
                            respReader.readInt32() // throttle_time_ms
                            val err = ErrorCode.fromCode(respReader.readInt16()) ?: ErrorCode.UNKNOWN_SERVER_ERROR
                            val pid = respReader.readInt64()
                            val epoch = respReader.readInt16()
                            respReader.skipTagBuffer()
                            if (err == ErrorCode.NONE) {
                                return InitProducerIdOutcome(errorCode = err, producerId = pid, producerEpoch = epoch)
                            }
                        }
                    }
                }
            }

            if (clock.millis() >= deadlineMs) {
                // Return REQUEST_TIMED_OUT (never COORDINATOR_* errors for transactionalId=null) so
                // kafka-clients 3.9.0 retries InitProducerId directly instead of sending FindCoordinator(key=null).
                return InitProducerIdOutcome(errorCode = ErrorCode.REQUEST_TIMED_OUT)
            }
            delay(IDEMPOTENT_INIT_RETRY_BACKOFF_MS)
        }
    }

    private suspend fun allocateNextProducerId(
        partitionId: PartitionId,
        expectedLeaderEpoch: Int,
    ): Long? {
        val allocator = pidAllocatorsByPartition.computeIfAbsent(partitionId) {
            val base = partitionId.value.toLong() * PRODUCER_ID_PARTITION_STRIDE + 1L
            PartitionPidAllocator(nextProducerId = base, persistedCeiling = base)
        }
        return allocator.mutex.withLock {
            if (allocator.nextProducerId >= allocator.persistedCeiling) {
                val newCeiling = allocator.nextProducerId + PRODUCER_ID_BLOCK_SIZE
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
                val err = appendInternalAndAwaitQuorum(
                    tp = TopicPartition(TRANSACTION_STATE_TOPIC, partitionId),
                    expectedLeaderEpoch = expectedLeaderEpoch,
                    rawBatchBytes = batchBytes,
                )
                if (err != ErrorCode.NONE) {
                    return@withLock null
                }
                allocator.persistedCeiling = newCeiling
            }
            val allocated = allocator.nextProducerId
            allocator.nextProducerId += 1L
            allocated
        }
    }

    private suspend fun persistTxnStateLocked(
        txnId: TransactionalId,
        runtime: TxnRuntimeState,
        expectedLeaderEpoch: Int,
    ): ErrorCode {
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
        return appendInternalAndAwaitQuorum(
            tp = TopicPartition(TRANSACTION_STATE_TOPIC, partitionForTransactionalId(txnId)),
            expectedLeaderEpoch = expectedLeaderEpoch,
            rawBatchBytes = batchBytes,
        )
    }

    private suspend fun reconcileOwnedPartitions(snapshot: MetadataSnapshot) {
        val txnTopic = snapshot.topicsByName[TRANSACTION_STATE_TOPIC] ?: return
        val partCount = txnTopic.partitions.size.coerceAtLeast(1)
        effectiveTxnTopicPartitions = partCount

        val lostPartitions = ArrayList<PartitionId>()
        ownershipMutex.withLock {
            for (partMeta in txnTopic.partitions) {
                val pId = partMeta.partitionId
                if (partMeta.leaderId == brokerId) {
                    val existing = ownedPartitions[pId]
                    if (existing == null || existing.leaderEpoch < partMeta.leaderEpoch) {
                        existing?.loadJob?.cancel()
                        val entry = OwnedPartitionEntry(
                            partitionId = pId,
                            leaderEpoch = partMeta.leaderEpoch,
                            state = PartitionLoadState.LOADING,
                        )
                        ownedPartitions[pId] = entry
                        val scope = coordinatorScope
                        val isEmptyFreshPartition = partitionLoadDelayMs == 0L &&
                            logStore.nextOffset(TRANSACTION_STATE_TOPIC, pId).value == 0L
                        if (scope != null && scope.isActive && !isEmptyFreshPartition) {
                            entry.loadJob = scope.launch(CoroutineName("koka-txn-load-$brokerId-${pId.value}")) {
                                loadPartitionAsync(entry, partCount)
                            }
                        } else {
                            replayTxnPartitionFromLog(pId, partCount)
                            entry.state = PartitionLoadState.ACTIVE
                        }
                    }
                } else {
                    val removed = ownedPartitions.remove(pId)
                    if (removed != null) {
                        removed.loadJob?.cancel()
                        lostPartitions.add(pId)
                    }
                }
            }
        }

        for (lostPid in lostPartitions) {
            unloadTxnPartition(lostPid, partCount)
        }
    }

    private suspend fun loadPartitionAsync(entry: OwnedPartitionEntry, partCount: Int) {
        try {
            unloadTxnPartition(entry.partitionId, partCount)
            val delayMs = partitionLoadDelayMs
            if (delayMs > 0L) {
                delay(delayMs)
            }
            val replayedTxns = replayTxnPartitionFromLog(entry.partitionId, partCount)
            ownershipMutex.withLock {
                if (ownedPartitions[entry.partitionId] === entry) {
                    entry.state = PartitionLoadState.ACTIVE
                    logger.info {
                        "Loaded __transaction_state-${entry.partitionId.value} on broker $brokerId " +
                            "(leaderEpoch=${entry.leaderEpoch}, activeTxns=$replayedTxns)"
                    }
                }
            }
            completePendingPreparedTransactionsForPartition(entry.partitionId, entry.leaderEpoch, partCount)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.warn(e) {
                "Failed to load __transaction_state-${entry.partitionId.value} on broker $brokerId: ${e.message}"
            }
        }
    }

    private suspend fun completePendingPreparedTransactionsForPartition(
        partitionId: PartitionId,
        leaderEpoch: Int,
        partCount: Int,
    ) {
        val pending = transactions.entries.filter { (txnId, _) ->
            partitionForTransactionalId(txnId, partCount) == partitionId
        }
        for ((txnId, runtime) in pending) {
            val active = ownedPartitions[partitionId]
            if (active == null || active.leaderEpoch != leaderEpoch || active.state != PartitionLoadState.ACTIVE) {
                return
            }
            runtime.mutex.withLock {
                when (runtime.state) {
                    TransactionState.PREPARE_COMMIT -> {
                        completePreparedTransactionLocked(txnId, runtime, isCommit = true, leaderEpoch = leaderEpoch)
                    }
                    TransactionState.PREPARE_ABORT -> {
                        completePreparedTransactionLocked(txnId, runtime, isCommit = false, leaderEpoch = leaderEpoch)
                    }
                    else -> Unit
                }
            }
        }
    }

    private fun unloadTxnPartition(partitionId: PartitionId, partCount: Int) {
        transactions.keys.removeIf { partitionForTransactionalId(it, partCount) == partitionId }
        pidAllocatorsByPartition.remove(partitionId)
    }

    private suspend fun replayTxnPartitionFromLog(
        partitionId: PartitionId,
        partCount: Int = effectiveTxnTopicPartitions.coerceAtLeast(1),
    ): Int {
        unloadTxnPartition(partitionId, partCount)
        val basePid = partitionId.value.toLong() * PRODUCER_ID_PARTITION_STRIDE + 1L
        var maxRecoveredPidCeiling = basePid
        var maxObservedTxnPid = basePid - 1L
        var loadedCount = 0

        val raw = logStore.read(
            topic = TRANSACTION_STATE_TOPIC,
            partition = partitionId,
            fetchOffset = LogOffset(0L),
            maxBytes = Int.MAX_VALUE,
        )
        if (raw.sizeInBytes > 0) {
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
                                loadedCount += 1
                            }
                        }
                        null -> Unit
                    }
                }
            }
        }

        val safeStartPid = maxOf(basePid, maxRecoveredPidCeiling, maxObservedTxnPid + 1L)
        pidAllocatorsByPartition[partitionId] = PartitionPidAllocator(
            nextProducerId = safeStartPid,
            persistedCeiling = safeStartPid,
        )
        return loadedCount
    }

    private suspend fun requireOwnedActivePartition(partitionId: PartitionId): PartitionOwnershipCheck {
        if (!initialized) {
            return PartitionOwnershipCheck.Unavailable(ErrorCode.COORDINATOR_LOAD_IN_PROGRESS)
        }
        var topicMeta = clusterMetadata.getTopic(TRANSACTION_STATE_TOPIC)
        if (topicMeta == null) {
            if (kraftController == null || kraftController.isSingleNodeQuorum()) {
                topicMeta = ensureTransactionStateTopicExists()
            }
            if (topicMeta == null) {
                return PartitionOwnershipCheck.Unavailable(ErrorCode.COORDINATOR_NOT_AVAILABLE)
            }
        }

        val partCount = topicMeta.partitions.size.coerceAtLeast(1)
        effectiveTxnTopicPartitions = partCount
        val resolvedPartitionId = PartitionId(partitionId.value.mod(partCount))
        val partMeta = topicMeta.findPartition(resolvedPartitionId)
            ?: return PartitionOwnershipCheck.Unavailable(ErrorCode.COORDINATOR_NOT_AVAILABLE)

        if (partMeta.leaderId != brokerId) {
            return PartitionOwnershipCheck.Unavailable(ErrorCode.NOT_COORDINATOR)
        }

        val owned = ownedPartitions[resolvedPartitionId]
        if (owned == null || owned.leaderEpoch < partMeta.leaderEpoch) {
            reconcileOwnedPartitions(clusterMetadata.currentSnapshot())
            val refreshed = ownedPartitions[resolvedPartitionId]
            return if (refreshed != null && refreshed.leaderEpoch == partMeta.leaderEpoch && refreshed.state == PartitionLoadState.ACTIVE) {
                PartitionOwnershipCheck.Active(partMeta, refreshed.leaderEpoch)
            } else {
                PartitionOwnershipCheck.Unavailable(ErrorCode.COORDINATOR_LOAD_IN_PROGRESS)
            }
        }
        if (owned.leaderEpoch > partMeta.leaderEpoch) {
            return PartitionOwnershipCheck.Unavailable(ErrorCode.NOT_COORDINATOR)
        }
        if (owned.state == PartitionLoadState.LOADING) {
            return PartitionOwnershipCheck.Unavailable(ErrorCode.COORDINATOR_LOAD_IN_PROGRESS)
        }
        return PartitionOwnershipCheck.Active(partMeta, owned.leaderEpoch)
    }

    private suspend fun appendInternalAndAwaitQuorum(
        tp: TopicPartition,
        expectedLeaderEpoch: Int,
        rawBatchBytes: ByteArray,
    ): ErrorCode {
        val currentMeta = clusterMetadata.getTopic(tp.topic)?.findPartition(tp.partition)
        if (currentMeta == null || currentMeta.leaderId != brokerId || currentMeta.leaderEpoch != expectedLeaderEpoch) {
            return ErrorCode.NOT_COORDINATOR
        }
        val appendResult = logStore.append(
            topic = tp.topic,
            partition = tp.partition,
            rawRecordsBytes = rawBatchBytes,
        )
        val repMgr = replicaManager
        if (repMgr != null) {
            val updatedHw = repMgr.onLeaderLocalAppend(tp, currentMeta, appendResult.nextOffset)
            if (updatedHw.value < appendResult.nextOffset.value) {
                val replicated = repMgr.awaitHighWatermark(
                    tp = tp,
                    requiredOffset = appendResult.nextOffset,
                    timeoutMs = internalWriteAckTimeoutMs,
                )
                if (!replicated) {
                    val afterMeta = clusterMetadata.getTopic(tp.topic)?.findPartition(tp.partition)
                    return if (afterMeta == null || afterMeta.leaderId != brokerId || afterMeta.leaderEpoch != expectedLeaderEpoch) {
                        ErrorCode.NOT_COORDINATOR
                    } else {
                        ErrorCode.REQUEST_TIMED_OUT
                    }
                }
            }
        }
        return ErrorCode.NONE
    }

    private class PartitionPidAllocator(
        var nextProducerId: Long,
        var persistedCeiling: Long,
    ) {
        val mutex = Mutex()
    }

    private enum class PartitionLoadState {
        LOADING,
        ACTIVE,
    }

    private class OwnedPartitionEntry(
        val partitionId: PartitionId,
        val leaderEpoch: Int,
        @Volatile var state: PartitionLoadState,
        var loadJob: Job? = null,
    )

    private sealed interface PartitionOwnershipCheck {
        data class Active(val partition: PartitionMetadata, val leaderEpoch: Int) : PartitionOwnershipCheck
        data class Unavailable(val errorCode: ErrorCode) : PartitionOwnershipCheck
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
        private val lastCoordinatorEpochByProducer = HashMap<Long, Int>()

        @Volatile
        var firstUnstableOffset: Long? = null
            private set

        @Volatile
        var abortedTransactionsSnapshot: List<CompletedAbortedTransaction> = emptyList()
            private set

        fun lastCoordinatorEpoch(producerId: Long): Int? = lastCoordinatorEpochByProducer[producerId]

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
            coordinatorEpoch: Int? = null,
        ) {
            if (producerId >= 0L) {
                if (coordinatorEpoch != null) {
                    val prev = lastCoordinatorEpochByProducer[producerId]
                    if (prev == null || coordinatorEpoch > prev) {
                        lastCoordinatorEpochByProducer[producerId] = coordinatorEpoch
                    }
                }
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
        const val DEFAULT_INTERNAL_WRITE_ACK_TIMEOUT_MS: Int = 5_000
        private const val PRODUCER_ID_BLOCK_SIZE: Long = 1_000L
        private const val PRODUCER_ID_PARTITION_STRIDE: Long = 1_000_000_000L
        private const val MARKER_INITIAL_RETRY_BACKOFF_MS: Long = 40L
        private const val MARKER_MAX_RETRY_BACKOFF_MS: Long = 500L
        private const val MARKER_TOTAL_RETRY_TIMEOUT_MS: Long = 15_000L
        private const val IDEMPOTENT_INIT_RETRY_WINDOW_MS: Long = 2_000L
        private const val IDEMPOTENT_INIT_RETRY_BACKOFF_MS: Long = 25L

        private val INTERNAL_TOPICS: Set<TopicName> = setOf(
            ClusterMetadata.METADATA_TOPIC,
            GroupCoordinator.CONSUMER_OFFSETS_TOPIC,
            TRANSACTION_STATE_TOPIC,
        )

        fun isInternalTopic(topic: TopicName): Boolean = topic in INTERNAL_TOPICS

        fun partitionForTransactionalId(transactionalId: TransactionalId, numPartitions: Int): PartitionId {
            val count = numPartitions.coerceAtLeast(1)
            val positiveHash = abs(transactionalId.value.hashCode().toLong())
            return PartitionId((positiveHash % count.toLong()).toInt())
        }

        internal fun addSequence(baseSequence: Int, delta: Int): Int =
            ((baseSequence.toLong() + delta.toLong()) and 0x7FFF_FFFFL).toInt()

        internal fun isSequenceBefore(candidate: Int, expected: Int): Boolean {
            val backwardDistance = (expected.toLong() - candidate.toLong()) and 0x7FFF_FFFFL
            return backwardDistance in 1L until (1L shl 30)
        }
    }
}
