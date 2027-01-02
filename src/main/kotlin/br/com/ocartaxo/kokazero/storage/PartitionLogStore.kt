package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.config.FlushMode
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.Crc32c
import br.com.ocartaxo.kokazero.storage.compression.BatchCompressor
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.flow.onSubscription
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.yield
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.time.Clock
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import kotlin.streams.asSequence

private val logger = KotlinLogging.logger {}

/**
 * Asynchronous multi-segment append-only storage engine persisting native Kafka `RecordBatch` v2 logs
 * alongside sparse `.index` (8-byte entries) and `.timeindex` (12-byte entries) files.
 *
 * Concurrency & safety guarantees:
 * - Fine-grained non-blocking [Mutex] per `(topicName, partitionIndex)` avoids global write contention.
 * - Lock-free concurrent reads via immutable segment snapshots, optimistic seqlock generation validation
 *   across asynchronous retention/compaction swaps, $O(\log S)$ segment binary search, $O(\log N)$ sparse
 *   `.index` / `.timeindex` binary search, and positional `FileChannel` reads.
 * - All blocking filesystem operations are isolated inside `withContext(ioDispatcher)`.
 * - Automatic segment rotation at `segmentBytes` and automatic index reconstruction on startup.
 */
class PartitionLogStore(
    logDir: Path,
    private val flushOnProduce: Boolean = false,
    private val segmentBytes: Int = BrokerConfig.DEFAULT_SEGMENT_BYTES,
    private val indexIntervalBytes: Int = BrokerConfig.DEFAULT_INDEX_INTERVAL_BYTES,
    private val maxUncompressedBatchBytes: Int = BatchCompressor.DEFAULT_MAX_UNCOMPRESSED_BATCH_BYTES,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val metrics: BrokerMetrics? = null,
    private val clock: Clock = Clock.systemUTC(),
    logMaxOpenFiles: Int = BrokerConfig.DEFAULT_LOG_MAX_OPEN_FILES,
    val flushMode: FlushMode = if (flushOnProduce) FlushMode.IMMEDIATE else FlushMode.NONE,
    private val flushGroupMaxBatches: Int = BrokerConfig.DEFAULT_FLUSH_GROUP_MAX_BATCHES,
    private val flushGroupLingerMs: Long = BrokerConfig.DEFAULT_FLUSH_GROUP_LINGER_MS,
    internal val onBeforeForceHook: (() -> Unit)? = null,
    historicalIoMaxMbps: Double = BrokerConfig.DEFAULT_HISTORICAL_IO_MAX_MBPS,
    internal val ioLanes: IoLanes = IoLanes(
        baseIoDispatcher = ioDispatcher,
        historicalIoMaxMbps = historicalIoMaxMbps,
        metrics = metrics,
        clock = clock,
    ),
    logBatchCacheBytes: Long = BrokerConfig.DEFAULT_LOG_BATCH_CACHE_BYTES,
    private val remoteTierStore: RemoteSegmentTierStore? = null,
) : AutoCloseable {
    init {
        require(segmentBytes >= BrokerConfig.MIN_SEGMENT_BYTES) {
            "segmentBytes must be >= ${BrokerConfig.MIN_SEGMENT_BYTES}, got: $segmentBytes"
        }
        require(indexIntervalBytes >= 0) {
            "indexIntervalBytes must be >= 0, got: $indexIntervalBytes"
        }
        require(maxUncompressedBatchBytes > 0) {
            "maxUncompressedBatchBytes must be > 0, got: $maxUncompressedBatchBytes"
        }
        require(logMaxOpenFiles >= 1) {
            "logMaxOpenFiles must be >= 1, got: $logMaxOpenFiles"
        }
        require(flushGroupMaxBatches >= 1) {
            "flushGroupMaxBatches must be >= 1, got: $flushGroupMaxBatches"
        }
        require(flushGroupLingerMs >= 0L) {
            "flushGroupLingerMs must be >= 0, got: $flushGroupLingerMs"
        }
        require(logBatchCacheBytes >= 0L) {
            "logBatchCacheBytes must be >= 0, got: $logBatchCacheBytes"
        }
    }

    private val durableFlush: Boolean = flushMode != FlushMode.NONE

    private val baseLogDir: Path = logDir.toAbsolutePath().normalize()
    private val partitionStates = ConcurrentHashMap<TopicPartition, PartitionState>()
    private val fastPathSummaryLoads = AtomicLong(0L)
    private val diskBatchReads = AtomicLong(0L)
    internal val channelCache = SegmentChannelCache(maxOpenFiles = logMaxOpenFiles)
    internal val hotBatchCache = HotBatchCache(maxBytes = logBatchCacheBytes, metrics = metrics)
    private val activeHydrations = ConcurrentHashMap<Path, CompletableDeferred<Unit>>()

    fun hasRemoteTierStore(): Boolean = remoteTierStore != null

    override fun close() {
        hotBatchCache.clear()
        channelCache.close()
    }

    internal fun fastPathSummaryLoadsCount(): Long = fastPathSummaryLoads.get()

    internal fun diskBatchReadsCount(): Long = diskBatchReads.get()

    data class BatchCacheMetricsSnapshot(
        val usedBytes: Long,
        val maxBytes: Long,
        val entries: Int,
        val hits: Long,
        val misses: Long,
        val evictions: Long,
    )

    fun batchCacheMetricsSnapshot(): BatchCacheMetricsSnapshot = BatchCacheMetricsSnapshot(
        usedBytes = hotBatchCache.usedBytes(),
        maxBytes = hotBatchCache.maxBytes,
        entries = hotBatchCache.entryCount(),
        hits = hotBatchCache.hitCount(),
        misses = hotBatchCache.missCount(),
        evictions = hotBatchCache.evictionCount(),
    )

    internal data class PartitionProducerRecoveryPlan(
        val producerFloor: ProducerFloorSnapshot?,
        val closedSummaries: List<SegmentSummary>,
        val activeSegmentBaseOffset: Long?,
    )

    internal suspend fun loadProducerFloor(topic: TopicName, partition: PartitionId): ProducerFloorSnapshot? {
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }
        return state.mutex.withLock {
            ensureRecoveredLocked(state, partitionDir)
            state.producerFloor
        }
    }

    internal suspend fun producerRecoveryPlan(
        topic: TopicName,
        partition: PartitionId,
    ): PartitionProducerRecoveryPlan {
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }
        return state.mutex.withLock {
            ensureRecoveredLocked(state, partitionDir)
            val currentSegments = state.segments
            if (currentSegments.isEmpty()) {
                return@withLock PartitionProducerRecoveryPlan(
                    producerFloor = state.producerFloor,
                    closedSummaries = emptyList(),
                    activeSegmentBaseOffset = null,
                )
            }
            val closed = currentSegments.subList(0, currentSegments.lastIndex)
            val closedSummaries = ArrayList<SegmentSummary>(closed.size)
            for (seg in closed) {
                val existingSummary = seg.summary ?: ioLanes.withWriteLane {
                    if (!Files.isRegularFile(seg.logFile) && seg.remoteMarker != null) {
                        ensureSegmentHydratedInHistoricalLane(TopicPartition(topic, partition), seg)
                    }
                    recoverSingleSegment(
                        partitionDir = partitionDir,
                        segmentBaseOffset = seg.baseOffset,
                        isActiveSegment = false,
                    ).segment.summary
                }
                if (existingSummary != null) {
                    seg.summary = existingSummary
                    closedSummaries.add(existingSummary)
                }
            }
            PartitionProducerRecoveryPlan(
                producerFloor = state.producerFloor,
                closedSummaries = closedSummaries,
                activeSegmentBaseOffset = currentSegments.last().baseOffset,
            )
        }
    }

    /**
     * Eagerly scans [baseLogDir] on broker startup, validating all existing partition segments
     * and automatically reconstructing any missing, truncated, or corrupted `.index` / `.timeindex` files.
     */
    suspend fun initialize() {
        val discoveredPartitions = discoverOnDiskPartitions()
        for ((tp, partitionDir) in discoveredPartitions) {
            val state = partitionStates.computeIfAbsent(tp) { PartitionState() }
            state.mutex.withLock {
                ensureRecoveredLocked(state, partitionDir)
            }
        }
    }

    internal suspend fun knownTopicPartitions(): List<TopicPartition> {
        val discovered = discoverOnDiskPartitions()
        for ((tp, _) in discovered) {
            partitionStates.computeIfAbsent(tp) { PartitionState() }
        }
        return partitionStates.keys().toList().sortedWith(
            compareBy<TopicPartition> { it.topic.value }.thenBy { it.partition.value },
        )
    }

    internal fun partitionDirectory(topic: TopicName, partition: PartitionId): Path =
        resolvePartitionDir(topic, partition)

    suspend fun append(
        topic: TopicName,
        partition: PartitionId,
        rawRecordsBytes: ByteArray,
    ): AppendResult = appendGuarded(
        topic = topic,
        partition = partition,
        rawRecordsBytes = rawRecordsBytes,
    )

    internal suspend fun appendReplicatedBatches(
        topic: TopicName,
        partition: PartitionId,
        rawRecordsBytes: ByteArray,
    ): AppendResult = appendGuarded(
        topic = topic,
        partition = partition,
        rawRecordsBytes = rawRecordsBytes,
        preserveBatchBaseOffsets = true,
    )

    internal suspend fun appendGuarded(
        topic: TopicName,
        partition: PartitionId,
        rawRecordsBytes: ByteArray,
        preserveBatchBaseOffsets: Boolean = false,
        beforeWrite: ((RecordBatchCodec.PreparedAppend) -> PreAppendDecision)? = null,
        afterWrite: ((RecordBatchCodec.PreparedAppend) -> Unit)? = null,
    ): AppendResult {
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }

        if (flushMode == FlushMode.GROUP) {
            return appendWithGroupCommit(
                state = state,
                partitionDir = partitionDir,
                topic = topic,
                partition = partition,
                rawRecordsBytes = rawRecordsBytes,
                preserveBatchBaseOffsets = preserveBatchBaseOffsets,
                beforeWrite = beforeWrite,
                afterWrite = afterWrite,
            )
        }

        return state.mutex.withLock {
            val currentOffset = ensureRecoveredLocked(state, partitionDir)
            val prepared = RecordBatchCodec.prepareBatchesForAppend(
                rawBytes = rawRecordsBytes,
                startingOffset = currentOffset,
                maxUncompressedBatchBytes = maxUncompressedBatchBytes,
                preserveBatchBaseOffsets = preserveBatchBaseOffsets,
            )

            if (beforeWrite != null) {
                when (val decision = beforeWrite(prepared)) {
                    is PreAppendDecision.Proceed -> Unit
                    is PreAppendDecision.Deduplicated -> {
                        val existingStart = LogOffset(state.segments.firstOrNull()?.baseOffset ?: 0L)
                        return@withLock AppendResult(
                            baseOffset = decision.existingBaseOffset,
                            nextOffset = LogOffset(currentOffset),
                            logStartOffset = existingStart,
                            deduplicated = true,
                        )
                    }
                    is PreAppendDecision.Rejected -> {
                        throw BatchAppendRejectedException(
                            errorCode = decision.errorCode,
                            message = decision.message,
                        )
                    }
                }
            }

            val updatedSegments = writePreparedToSegments(
                partitionDir = partitionDir,
                existingSegments = state.segments,
                initialSegmentBaseOffset = prepared.baseOffset,
                prepared = prepared,
                topic = topic,
                partition = partition,
            )

            // Publish segment list and transactional/idempotent metadata only AFTER force(false) completes
            state.segments = updatedSegments
            afterWrite?.invoke(prepared)
            state.recoveredNextOffset = prepared.nextOffset
            cachePreparedBatches(
                tp = TopicPartition(topic, partition),
                structureGeneration = state.structureGeneration.get(),
                prepared = prepared,
            )
            state.appendNotifications.tryEmit(LogOffset(prepared.nextOffset))

            val logStartOffset = LogOffset(updatedSegments.firstOrNull()?.baseOffset ?: 0L)
            metrics?.recordStorageWrite(prepared.bytes.size)
            logger.debug {
                "Appended ${prepared.bytes.size} bytes to ${topic.value}-${partition.value} " +
                    "(baseOffset=${prepared.baseOffset}, nextOffset=${prepared.nextOffset}, " +
                    "segments=${updatedSegments.size}, flushMode=${flushMode.configValue})"
            }

            AppendResult(
                baseOffset = LogOffset(prepared.baseOffset),
                nextOffset = LogOffset(prepared.nextOffset),
                logStartOffset = logStartOffset,
            )
        }
    }

    private suspend fun appendWithGroupCommit(
        state: PartitionState,
        partitionDir: Path,
        topic: TopicName,
        partition: PartitionId,
        rawRecordsBytes: ByteArray,
        preserveBatchBaseOffsets: Boolean,
        beforeWrite: ((RecordBatchCodec.PreparedAppend) -> PreAppendDecision)?,
        afterWrite: ((RecordBatchCodec.PreparedAppend) -> Unit)?,
    ): AppendResult {
        val req = PendingAppendRequest(
            topic = topic,
            partition = partition,
            rawRecordsBytes = rawRecordsBytes,
            preserveBatchBaseOffsets = preserveBatchBaseOffsets,
            beforeWrite = beforeWrite,
            afterWrite = afterWrite,
        )

        val isInitialLeader = synchronized(state.queueLock) {
            state.pendingAppends.addLast(req)
            if (state.leaderRunning) {
                false
            } else {
                state.leaderRunning = true
                true
            }
        }

        if (!isInitialLeader) {
            val becameLeader = try {
                req.wake.await()
            } catch (e: CancellationException) {
                synchronized(state.queueLock) {
                    req.cancelled = true
                    state.pendingAppends.remove(req)
                    if (req.becameLeader) {
                        handOffOrReleaseLeaderLocked(state)
                    }
                }
                throw e
            }

            if (!becameLeader) {
                return req.result.await()
            }
        }

        return withContext(NonCancellable) {
            runLeaderGroupCommit(
                state = state,
                partitionDir = partitionDir,
                selfReq = req,
            )
        }
    }

    private suspend fun runLeaderGroupCommit(
        state: PartitionState,
        partitionDir: Path,
        selfReq: PendingAppendRequest,
    ): AppendResult {
        if (flushGroupLingerMs > 0L) {
            val shouldLinger = synchronized(state.queueLock) {
                state.pendingAppends.size < flushGroupMaxBatches
            }
            if (shouldLinger) {
                delay(flushGroupLingerMs)
            }
        }

        val drained = synchronized(state.queueLock) {
            val batch = ArrayList<PendingAppendRequest>(minOf(state.pendingAppends.size.coerceAtLeast(1), flushGroupMaxBatches))
            var includesSelf = false
            while (batch.size < flushGroupMaxBatches && state.pendingAppends.isNotEmpty()) {
                val next = state.pendingAppends.removeFirst()
                if (!next.cancelled) {
                    if (next === selfReq) includesSelf = true
                    batch.add(next)
                }
            }
            if (!includesSelf && !selfReq.cancelled) {
                state.pendingAppends.remove(selfReq)
                batch.add(0, selfReq)
            }
            batch
        }

        try {
            if (drained.isNotEmpty()) {
                executeCoalescedGroupLocked(
                    state = state,
                    partitionDir = partitionDir,
                    requests = drained,
                )
            }
        } finally {
            synchronized(state.queueLock) {
                handOffOrReleaseLeaderLocked(state)
            }
        }

        return selfReq.result.await()
    }

    private fun handOffOrReleaseLeaderLocked(state: PartitionState) {
        while (state.pendingAppends.isNotEmpty()) {
            val head = state.pendingAppends.first()
            if (head.cancelled) {
                state.pendingAppends.removeFirst()
                continue
            }
            if (head.wake.complete(true)) {
                head.becameLeader = true
                state.leaderRunning = true
                return
            } else {
                state.pendingAppends.removeFirst()
            }
        }
        state.leaderRunning = false
    }

    private fun completeGroupRequest(req: PendingAppendRequest, appendResult: AppendResult) {
        req.result.complete(appendResult)
        req.wake.complete(false)
    }

    private fun failGroupRequest(req: PendingAppendRequest, cause: Throwable) {
        req.result.completeExceptionally(cause)
        req.wake.complete(false)
    }

    private suspend fun executeCoalescedGroupLocked(
        state: PartitionState,
        partitionDir: Path,
        requests: List<PendingAppendRequest>,
    ) {
        state.mutex.withLock {
            var remaining = requests
            while (remaining.isNotEmpty()) {
                val currentOffset = ensureRecoveredLocked(state, partitionDir)
                var simulatedOffset = currentOffset
                val accepted = ArrayList<AcceptedGroupAppend>(remaining.size)
                val deferredNextSubgroup = ArrayList<PendingAppendRequest>()
                val stagedProducerIds = HashSet<Long>()

                for (req in remaining) {
                    if (req.cancelled) continue

                    val prepared = try {
                        RecordBatchCodec.prepareBatchesForAppend(
                            rawBytes = req.rawRecordsBytes,
                            startingOffset = simulatedOffset,
                            maxUncompressedBatchBytes = maxUncompressedBatchBytes,
                            preserveBatchBaseOffsets = req.preserveBatchBaseOffsets,
                        )
                    } catch (t: Throwable) {
                        failGroupRequest(req, t)
                        continue
                    }

                    // Keep consecutive batches from the same transactional/idempotent producer ordered across sub-groups
                    // so afterWrite updates lastSequence after force(false) before validating the next request.
                    val hasGuardedSameProducerConflict = (req.beforeWrite != null || req.afterWrite != null) &&
                        prepared.batches.any { it.producerId >= 0L && it.producerId in stagedProducerIds }
                    if (hasGuardedSameProducerConflict) {
                        deferredNextSubgroup.add(req)
                        continue
                    }

                    val preDecision = if (req.beforeWrite != null) {
                        try {
                            req.beforeWrite.invoke(prepared)
                        } catch (t: Throwable) {
                            failGroupRequest(req, t)
                            continue
                        }
                    } else {
                        PreAppendDecision.Proceed
                    }

                    when (preDecision) {
                        is PreAppendDecision.Proceed -> {
                            for (slice in prepared.batches) {
                                if (slice.producerId >= 0L) {
                                    stagedProducerIds.add(slice.producerId)
                                }
                            }
                            accepted.add(AcceptedGroupAppend(req = req, prepared = prepared))
                            simulatedOffset = prepared.nextOffset
                        }
                        is PreAppendDecision.Deduplicated -> {
                            val existingStart = LogOffset(state.segments.firstOrNull()?.baseOffset ?: 0L)
                            completeGroupRequest(
                                req,
                                AppendResult(
                                    baseOffset = preDecision.existingBaseOffset,
                                    nextOffset = LogOffset(simulatedOffset),
                                    logStartOffset = existingStart,
                                    deduplicated = true,
                                ),
                            )
                        }
                        is PreAppendDecision.Rejected -> {
                            failGroupRequest(
                                req,
                                BatchAppendRejectedException(
                                    errorCode = preDecision.errorCode,
                                    message = preDecision.message,
                                ),
                            )
                        }
                    }
                }

                if (accepted.isNotEmpty()) {
                    try {
                        val updatedSegments = writeCoalescedEntriesToSegments(
                            partitionDir = partitionDir,
                            existingSegments = state.segments,
                            entries = accepted.map { it.prepared },
                            topic = accepted.first().req.topic,
                            partition = accepted.first().req.partition,
                            flushAfterWrite = true,
                            flushIndices = false,
                            flushRequestCount = accepted.size,
                        )

                        // Publish segments, producer sequences, LEO, and SharedFlow ONLY AFTER force(false) completes
                        state.segments = updatedSegments
                        val currentGen = state.structureGeneration.get()
                        for (item in accepted) {
                            item.req.afterWrite?.invoke(item.prepared)
                            cachePreparedBatches(
                                tp = TopicPartition(item.req.topic, item.req.partition),
                                structureGeneration = currentGen,
                                prepared = item.prepared,
                            )
                        }
                        val finalNextOffset = accepted.last().prepared.nextOffset
                        state.recoveredNextOffset = finalNextOffset
                        state.appendNotifications.tryEmit(LogOffset(finalNextOffset))

                        val logStartOffset = LogOffset(updatedSegments.firstOrNull()?.baseOffset ?: 0L)
                        for (item in accepted) {
                            metrics?.recordStorageWrite(item.prepared.bytes.size)
                            completeGroupRequest(
                                item.req,
                                AppendResult(
                                    baseOffset = LogOffset(item.prepared.baseOffset),
                                    nextOffset = LogOffset(item.prepared.nextOffset),
                                    logStartOffset = logStartOffset,
                                ),
                            )
                        }
                    } catch (t: Throwable) {
                        for (item in accepted) {
                            failGroupRequest(item.req, t)
                        }
                    }
                }

                remaining = deferredNextSubgroup
            }
        }
    }

    /**
     * Atomically replaces all segments of `(topic, partition)` with [rawBatchesBytes] (or resets the partition
     * to an empty state at [startingOffset] when [rawBatchesBytes] is empty), protected by [PartitionState.mutex]
     * and seqlock generation increments for concurrent lock-free readers.
     */
    internal suspend fun replacePartitionBatches(
        topic: TopicName,
        partition: PartitionId,
        rawBatchesBytes: ByteArray,
        startingOffset: Long = 0L,
        preserveBatchBaseOffsets: Boolean = false,
    ): AppendResult {
        require(startingOffset >= 0L) { "startingOffset must be >= 0, got: $startingOffset" }
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }

        return state.mutex.withLock {
            ensureRecoveredLocked(state, partitionDir)
            replacePartitionBatchesLocked(
                state = state,
                partitionDir = partitionDir,
                topic = topic,
                partition = partition,
                rawBatchesBytes = rawBatchesBytes,
                startingOffset = startingOffset,
                preserveBatchBaseOffsets = preserveBatchBaseOffsets,
            )
        }
    }

    /**
     * Truncates any batches in `(topic, partition)` whose `baseOffset >= targetNextOffset` **in-place**
     * under [PartitionState.mutex] and [PartitionState.structureGeneration] (seqlock):
     * deletes trailing segments with `baseOffset >= targetNextOffset`, locates the boundary position via
     * `OffsetIndex.lookupFloor`, and truncates only the boundary segment via `FileChannel.truncate`
     * without copying surviving partition bytes into memory.
     */
    internal suspend fun truncateFromOffset(
        topic: TopicName,
        partition: PartitionId,
        targetNextOffset: LogOffset,
    ) {
        require(targetNextOffset.value >= 0L) { "targetNextOffset must be >= 0, got: ${targetNextOffset.value}" }
        val tp = TopicPartition(topic, partition)
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(tp) { PartitionState() }

        state.mutex.withLock {
            val currentNext = ensureRecoveredLocked(state, partitionDir)
            if (targetNextOffset.value >= currentNext) {
                return@withLock
            }
            hotBatchCache.invalidatePartition(tp)
            val currentSegments = state.segments
            val startOffset = currentSegments.firstOrNull()?.baseOffset ?: 0L
            if (currentSegments.isEmpty() || targetNextOffset.value <= startOffset) {
                publishSegmentMutationLocked(state, emptyList()) {
                    deleteSegmentFilesOnDisk(currentSegments)
                    if (targetNextOffset.value == 0L) {
                        deleteProducerFloorOnDisk(partitionDir)
                        state.producerFloor = null
                    }
                }
                state.recoveredNextOffset = targetNextOffset.value
                state.appendNotifications.tryEmit(targetNextOffset)
                return@withLock
            }

            val firstRemovedIdx = currentSegments.indexOfFirst { it.baseOffset >= targetNextOffset.value }
            val segmentsToDelete = if (firstRemovedIdx >= 0) {
                currentSegments.subList(firstRemovedIdx, currentSegments.size).toList()
            } else {
                emptyList()
            }
            val survivingCandidates = if (firstRemovedIdx >= 0) {
                currentSegments.subList(0, firstRemovedIdx)
            } else {
                currentSegments
            }
            val untouchedPrefix = survivingCandidates.dropLast(1)
            val boundarySegment = survivingCandidates.last()

            val floorEntry = boundarySegment.offsetIndex.lookupFloor(
                segmentBaseOffset = boundarySegment.baseOffset,
                targetOffset = targetNextOffset.value - 1L,
            )
            val scanStartPos = floorEntry?.physicalPosition?.toLong() ?: 0L

            val truncationPlan = ioLanes.withWriteLane {
                computeBoundaryTruncationPlan(
                    boundary = boundarySegment,
                    scanStartPosition = scanStartPos,
                    targetNextOffset = targetNextOffset.value,
                )
            }

            state.structureGeneration.incrementAndGet() // enter odd generation (seqlock write)
            try {
                if (segmentsToDelete.isNotEmpty()) {
                    deleteSegmentFilesOnDisk(segmentsToDelete)
                }

                if (truncationPlan.truncateBytePosition == 0L && untouchedPrefix.isEmpty()) {
                    deleteSegmentFilesOnDisk(listOf(boundarySegment))
                    if (targetNextOffset.value == 0L) {
                        deleteProducerFloorOnDisk(partitionDir)
                        state.producerFloor = null
                    }
                    state.segments = emptyList()
                    state.recoveredNextOffset = targetNextOffset.value
                } else {
                    val updatedBoundary = ioLanes.withWriteLane {
                        applyInPlaceSegmentTruncationOnDisk(boundarySegment, truncationPlan)
                    }
                    val updatedSegments = ArrayList<LogSegment>(untouchedPrefix.size + 1).apply {
                        addAll(untouchedPrefix)
                        add(updatedBoundary)
                    }
                    state.segments = updatedSegments
                    state.recoveredNextOffset = truncationPlan.resultingNextOffset
                }
            } finally {
                state.structureGeneration.incrementAndGet() // restore even generation
            }

            val publishedNext = state.recoveredNextOffset ?: targetNextOffset.value
            state.appendNotifications.tryEmit(LogOffset(publishedNext))
        }
    }

    private data class BoundaryTruncationPlan(
        val truncateBytePosition: Long,
        val resultingNextOffset: Long,
        val maxTimestampSoFar: Long,
        val bytesSinceLastIndexEntry: Int,
        val keptOffsetEntries: List<OffsetIndexEntry>,
        val keptTimeEntries: List<TimeIndexEntry>,
    )

    private suspend fun computeBoundaryTruncationPlan(
        boundary: LogSegment,
        scanStartPosition: Long,
        targetNextOffset: Long,
    ): BoundaryTruncationPlan {
        if (!Files.isRegularFile(boundary.logFile) || boundary.sizeBytes == 0L) {
            return BoundaryTruncationPlan(
                truncateBytePosition = 0L,
                resultingNextOffset = targetNextOffset,
                maxTimestampSoFar = Long.MIN_VALUE,
                bytesSinceLastIndexEntry = 0,
                keptOffsetEntries = emptyList(),
                keptTimeEntries = emptyList(),
            )
        }

        var truncatePos: Long
        var scannedMaxTs = Long.MIN_VALUE
        var lastSurvivingNextOffset: Long? = null

        channelCache.acquireForRead(boundary.logFile).use { lease ->
            val channel = lease.channel
            val fileSize = channel.size()
            val effectiveStart = scanStartPosition.coerceIn(0L, fileSize)
            val headerBuf = ByteBuffer.allocate(RecordBatchCodec.HEADER_SIZE_BYTES)
            var pos = effectiveStart
            truncatePos = fileSize

            while (pos < fileSize) {
                val remaining = fileSize - pos
                if (remaining < RecordBatchCodec.HEADER_SIZE_BYTES) {
                    truncatePos = pos
                    break
                }
                headerBuf.clear()
                readFullyAt(channel, headerBuf, pos)
                val headerBytes = headerBuf.array()

                val batchBaseOffset = RecordBatchCodec.readInt64BigEndian(headerBytes, RecordBatchCodec.BASE_OFFSET_OFFSET)
                if (batchBaseOffset >= targetNextOffset) {
                    truncatePos = pos
                    break
                }

                val batchLength = RecordBatchCodec.readInt32BigEndian(headerBytes, RecordBatchCodec.BATCH_LENGTH_OFFSET)
                val totalBatchBytes = RecordBatchCodec.BATCH_OVERHEAD_BYTES.toLong() + batchLength.toLong()
                if (batchLength < RecordBatchCodec.MIN_BATCH_LENGTH || pos + totalBatchBytes > fileSize) {
                    throw CorruptRecordBatchException(
                        "Corrupt batch framing during truncateFromOffset in ${boundary.logFile} at byte $pos",
                    )
                }
                val lastOffsetDelta = RecordBatchCodec.readInt32BigEndian(
                    headerBytes,
                    RecordBatchCodec.LAST_OFFSET_DELTA_OFFSET,
                )
                val batchMaxTimestamp = RecordBatchCodec.readInt64BigEndian(
                    headerBytes,
                    RecordBatchCodec.MAX_TIMESTAMP_OFFSET,
                )
                scannedMaxTs = if (scannedMaxTs == Long.MIN_VALUE) {
                    batchMaxTimestamp
                } else {
                    maxOf(scannedMaxTs, batchMaxTimestamp)
                }
                lastSurvivingNextOffset = batchBaseOffset + lastOffsetDelta.toLong() + 1L
                pos += totalBatchBytes
            }
        }

        val keptOffsetEntries = boundary.offsetIndex.entries().filter { entry ->
            entry.physicalPosition.toLong() < truncatePos &&
                boundary.baseOffset + entry.relativeOffset.toLong() < targetNextOffset
        }
        val maxKeptRelativeOffset = keptOffsetEntries.lastOrNull()?.relativeOffset ?: -1
        val keptTimeEntries = if (maxKeptRelativeOffset < 0) {
            emptyList()
        } else {
            boundary.timeIndex.entries().filter { it.relativeOffset <= maxKeptRelativeOffset }
        }

        val indexedMaxTs = keptTimeEntries.lastOrNull()?.timestamp ?: Long.MIN_VALUE
        val finalMaxTs = when {
            truncatePos == 0L -> Long.MIN_VALUE
            indexedMaxTs == Long.MIN_VALUE -> scannedMaxTs
            scannedMaxTs == Long.MIN_VALUE -> indexedMaxTs
            else -> maxOf(indexedMaxTs, scannedMaxTs)
        }
        val lastIndexedPos = keptOffsetEntries.lastOrNull()?.physicalPosition?.toLong() ?: 0L
        val bytesSinceLastIdx = (truncatePos - lastIndexedPos).coerceAtLeast(0L).toInt()
        val resultingNextOffset = if (truncatePos == 0L) {
            targetNextOffset
        } else {
            lastSurvivingNextOffset ?: targetNextOffset
        }

        return BoundaryTruncationPlan(
            truncateBytePosition = truncatePos,
            resultingNextOffset = resultingNextOffset,
            maxTimestampSoFar = finalMaxTs,
            bytesSinceLastIndexEntry = bytesSinceLastIdx,
            keptOffsetEntries = keptOffsetEntries,
            keptTimeEntries = keptTimeEntries,
        )
    }

    private fun applyInPlaceSegmentTruncationOnDisk(
        boundary: LogSegment,
        plan: BoundaryTruncationPlan,
    ): LogSegment {
        val summaryFile = resolveSegmentSibling(
            boundary.logFile.parent,
            SegmentFileNames.summaryFileName(boundary.baseOffset),
        )
        Files.deleteIfExists(summaryFile)

        val currentDiskSize = if (Files.isRegularFile(boundary.logFile)) Files.size(boundary.logFile) else 0L
        if (plan.truncateBytePosition < currentDiskSize) {
            channelCache.invalidate(boundary.logFile)
            FileChannel.open(boundary.logFile, StandardOpenOption.WRITE).use { ch ->
                ch.truncate(plan.truncateBytePosition)
                if (durableFlush) {
                    ch.force(false)
                }
            }
        }

        val targetOffsetIndexSize = plan.keptOffsetEntries.size.toLong() * OffsetIndex.ENTRY_SIZE_BYTES.toLong()
        if (Files.isRegularFile(boundary.offsetIndexFile) && Files.size(boundary.offsetIndexFile) >= targetOffsetIndexSize) {
            FileChannel.open(boundary.offsetIndexFile, StandardOpenOption.WRITE).use { ch ->
                ch.truncate(targetOffsetIndexSize)
                if (durableFlush) {
                    ch.force(false)
                }
            }
        } else {
            OffsetIndex.writeAllEntriesToDisk(boundary.offsetIndexFile, plan.keptOffsetEntries, flush = durableFlush)
        }

        val targetTimeIndexSize = plan.keptTimeEntries.size.toLong() * TimeIndex.ENTRY_SIZE_BYTES.toLong()
        if (Files.isRegularFile(boundary.timeIndexFile) && Files.size(boundary.timeIndexFile) >= targetTimeIndexSize) {
            FileChannel.open(boundary.timeIndexFile, StandardOpenOption.WRITE).use { ch ->
                ch.truncate(targetTimeIndexSize)
                if (durableFlush) {
                    ch.force(false)
                }
            }
        } else {
            TimeIndex.writeAllEntriesToDisk(boundary.timeIndexFile, plan.keptTimeEntries, flush = durableFlush)
        }

        return LogSegment(
            baseOffset = boundary.baseOffset,
            logFile = boundary.logFile,
            offsetIndexFile = boundary.offsetIndexFile,
            timeIndexFile = boundary.timeIndexFile,
            summaryFile = summaryFile,
            remoteMarkerFile = boundary.remoteMarkerFile,
            sizeBytes = plan.truncateBytePosition,
            bytesSinceLastIndexEntry = plan.bytesSinceLastIndexEntry,
            maxTimestampSoFar = plan.maxTimestampSoFar,
            lastModifiedMs = clock.millis(),
            offsetIndex = OffsetIndex(plan.keptOffsetEntries),
            timeIndex = TimeIndex(plan.keptTimeEntries),
            trackedNextOffset = plan.resultingNextOffset,
            summary = null,
            activeSummaryBuilder = null,
        )
    }

    private suspend fun replacePartitionBatchesLocked(
        state: PartitionState,
        partitionDir: Path,
        topic: TopicName,
        partition: PartitionId,
        rawBatchesBytes: ByteArray,
        startingOffset: Long,
        preserveBatchBaseOffsets: Boolean,
    ): AppendResult {
        hotBatchCache.invalidatePartition(TopicPartition(topic, partition))
        val oldSegments = state.segments
        if (rawBatchesBytes.isEmpty()) {
            publishSegmentMutationLocked(state, emptyList()) {
                deleteSegmentFilesOnDisk(oldSegments)
                if (startingOffset == 0L) {
                    deleteProducerFloorOnDisk(partitionDir)
                    state.producerFloor = null
                }
            }
            state.recoveredNextOffset = startingOffset
            state.appendNotifications.tryEmit(LogOffset(startingOffset))
            return AppendResult(
                baseOffset = LogOffset(startingOffset),
                nextOffset = LogOffset(startingOffset),
                logStartOffset = LogOffset(startingOffset),
            )
        }

        val prepared = RecordBatchCodec.prepareBatchesForAppend(
            rawBytes = rawBatchesBytes,
            startingOffset = startingOffset,
            maxUncompressedBatchBytes = maxUncompressedBatchBytes,
            preserveBatchBaseOffsets = preserveBatchBaseOffsets,
        )

        var newSegments: List<LogSegment> = emptyList()
        state.structureGeneration.incrementAndGet() // odd generation
        try {
            deleteSegmentFilesOnDisk(oldSegments)
            newSegments = writePreparedToSegments(
                partitionDir = partitionDir,
                existingSegments = emptyList(),
                initialSegmentBaseOffset = prepared.baseOffset,
                prepared = prepared,
                topic = topic,
                partition = partition,
            )
            state.segments = newSegments
            state.recoveredNextOffset = prepared.nextOffset
        } finally {
            state.structureGeneration.incrementAndGet() // even generation
        }

        state.appendNotifications.tryEmit(LogOffset(prepared.nextOffset))
        val logStart = LogOffset(newSegments.firstOrNull()?.baseOffset ?: prepared.baseOffset)
        return AppendResult(
            baseOffset = LogOffset(prepared.baseOffset),
            nextOffset = LogOffset(prepared.nextOffset),
            logStartOffset = logStart,
        )
    }

    private suspend fun writePreparedToSegments(
        partitionDir: Path,
        existingSegments: List<LogSegment>,
        initialSegmentBaseOffset: Long,
        prepared: RecordBatchCodec.PreparedAppend,
        topic: TopicName,
        partition: PartitionId,
    ): List<LogSegment> = writeCoalescedEntriesToSegments(
        partitionDir = partitionDir,
        existingSegments = existingSegments,
        entries = listOf(prepared),
        topic = topic,
        partition = partition,
        flushAfterWrite = flushMode == FlushMode.IMMEDIATE,
        flushIndices = flushMode == FlushMode.IMMEDIATE,
        flushRequestCount = 1,
        initialSegmentBaseOffsetOverride = initialSegmentBaseOffset,
    )

    private suspend fun writeCoalescedEntriesToSegments(
        partitionDir: Path,
        existingSegments: List<LogSegment>,
        entries: List<RecordBatchCodec.PreparedAppend>,
        topic: TopicName,
        partition: PartitionId,
        flushAfterWrite: Boolean,
        flushIndices: Boolean,
        flushRequestCount: Int,
        initialSegmentBaseOffsetOverride: Long? = null,
    ): List<LogSegment> {
        val nowMs = clock.millis()
        val initialBaseOffset = initialSegmentBaseOffsetOverride ?: entries.first().baseOffset

        return ioLanes.withWriteLane {
            Files.createDirectories(partitionDir)
            val mutableSegments = existingSegments.toMutableList()
            var activeNewlyCreated = false
            var active = mutableSegments.lastOrNull() ?: createNewSegmentOnDisk(
                partitionDir = partitionDir,
                baseOffset = initialBaseOffset,
                createdMs = nowMs,
            ).also {
                mutableSegments.add(it)
                activeNewlyCreated = true
            }

            var simulatedSize = active.sizeBytes
            var simulatedBytesSinceIdx = active.bytesSinceLastIndexEntry
            var simulatedMaxTs = active.maxTimestampSoFar
            var simulatedNextOffset = active.trackedNextOffset

            val pendingBuffers = ArrayList<ByteBuffer>(entries.size)
            val pendingOffsetEntries = ArrayList<OffsetIndexEntry>()
            val pendingTimeEntries = ArrayList<TimeIndexEntry>()
            val pendingSlices = ArrayList<Pair<ByteArray, RecordBatchCodec.PreparedBatchSlice>>(entries.size)

            suspend fun flushCurrentChunkAndCommit() {
                if (pendingBuffers.isEmpty()) return
                val buffersArray = pendingBuffers.toTypedArray()
                val originalSize = active.sizeBytes

                try {
                    channelCache.acquireForWrite(active.logFile).use { lease ->
                        val channel = lease.channel
                        channel.position(originalSize)
                        writeFullyGathering(channel, buffersArray)

                        if (pendingOffsetEntries.isNotEmpty()) {
                            OffsetIndex.appendEntriesToDisk(
                                indexFile = active.offsetIndexFile,
                                entries = pendingOffsetEntries,
                                flush = flushIndices,
                            )
                        }
                        if (pendingTimeEntries.isNotEmpty()) {
                            TimeIndex.appendEntriesToDisk(
                                timeIndexFile = active.timeIndexFile,
                                entries = pendingTimeEntries,
                                flush = flushIndices,
                            )
                        }

                        if (flushAfterWrite) {
                            onBeforeForceHook?.invoke()
                            channel.force(false)
                            metrics?.recordStorageFlush(flushRequestCount)
                        }
                    }
                } catch (t: Throwable) {
                    if (activeNewlyCreated) {
                        channelCache.invalidate(active.logFile)
                        runCatching { Files.deleteIfExists(active.logFile) }
                        runCatching { Files.deleteIfExists(active.offsetIndexFile) }
                        runCatching { Files.deleteIfExists(active.timeIndexFile) }
                        runCatching { Files.deleteIfExists(active.summaryFile) }
                    } else {
                        runCatching {
                            channelCache.invalidate(active.logFile)
                            FileChannel.open(active.logFile, StandardOpenOption.WRITE).use { ch ->
                                ch.truncate(originalSize)
                            }
                        }
                    }
                    throw t
                }

                // Only visible in memory AFTER force(false) succeeded
                active.sizeBytes = simulatedSize
                active.bytesSinceLastIndexEntry = simulatedBytesSinceIdx
                active.maxTimestampSoFar = simulatedMaxTs
                active.lastModifiedMs = nowMs
                for (offsetEntry in pendingOffsetEntries) {
                    active.offsetIndex.appendInMemory(offsetEntry)
                }
                for (timeEntry in pendingTimeEntries) {
                    active.timeIndex.appendInMemory(timeEntry)
                }
                active.trackedNextOffset = simulatedNextOffset
                for ((bytes, slice) in pendingSlices) {
                    recordPreparedSliceIntoSummaryBuilder(active.activeSummaryBuilder, bytes, slice)
                }

                pendingBuffers.clear()
                pendingOffsetEntries.clear()
                pendingTimeEntries.clear()
                pendingSlices.clear()
            }

            for (prepared in entries) {
                for (slice in prepared.batches) {
                    if (shouldRollSegment(simulatedSize, active.baseOffset, slice)) {
                        flushCurrentChunkAndCommit()
                        finalizeClosedSegmentSummaryOnDisk(
                            segment = active,
                            closedNextOffset = maxOf(active.trackedNextOffset, slice.baseOffset),
                        )

                        active = createNewSegmentOnDisk(
                            partitionDir = partitionDir,
                            baseOffset = slice.baseOffset,
                            createdMs = nowMs,
                        )
                        mutableSegments.add(active)
                        activeNewlyCreated = true
                        simulatedSize = active.sizeBytes
                        simulatedBytesSinceIdx = active.bytesSinceLastIndexEntry
                        simulatedMaxTs = active.maxTimestampSoFar
                        simulatedNextOffset = active.trackedNextOffset
                        logger.debug {
                            "Rolled new segment ${active.logFile.fileName} for ${topic.value}-${partition.value}"
                        }
                    }

                    val batchPosition = simulatedSize
                    simulatedMaxTs = if (simulatedMaxTs == Long.MIN_VALUE) {
                        slice.maxTimestamp
                    } else {
                        maxOf(simulatedMaxTs, slice.maxTimestamp)
                    }

                    val shouldIndex = if (indexIntervalBytes == 0) {
                        true
                    } else {
                        simulatedBytesSinceIdx >= indexIntervalBytes
                    }

                    if (shouldIndex) {
                        val relOffset = (slice.baseOffset - active.baseOffset).toInt()
                        val physPos = batchPosition.toInt()
                        pendingOffsetEntries.add(
                            OffsetIndexEntry(
                                relativeOffset = relOffset,
                                physicalPosition = physPos,
                            ),
                        )
                        pendingTimeEntries.add(
                            TimeIndexEntry(
                                timestamp = simulatedMaxTs,
                                relativeOffset = relOffset,
                            ),
                        )
                        simulatedBytesSinceIdx = 0
                    }

                    pendingBuffers.add(
                        ByteBuffer.wrap(prepared.bytes, slice.offsetInPayload, slice.lengthInBytes),
                    )
                    pendingSlices.add(prepared.bytes to slice)
                    simulatedSize = batchPosition + slice.lengthInBytes.toLong()
                    simulatedBytesSinceIdx += slice.lengthInBytes
                    simulatedNextOffset = maxOf(simulatedNextOffset, slice.lastOffset + 1L)
                }
            }

            flushCurrentChunkAndCommit()
            mutableSegments.toList()
        }
    }

    /**
     * Returns a cold [Flow] notifying callers whenever any partition in [watchedHighWatermarks]
     * advances beyond its previously observed watermark.
     *
     * Re-checks `recoveredNextOffset` inside `onSubscription` after the `SharedFlow` collector slot
     * is registered, preventing lost wakeups if a concurrent `append` completed right before subscribing.
     */
    fun watchAppends(watchedHighWatermarks: Map<TopicPartition, Long>): Flow<TopicPartition> {
        if (watchedHighWatermarks.isEmpty()) return emptyFlow()

        if (watchedHighWatermarks.size == 1) {
            val (tp, observedHw) = watchedHighWatermarks.entries.single()
            return singlePartitionAppendFlow(tp, observedHw)
        }

        return watchedHighWatermarks.map { (tp, observedHw) ->
            singlePartitionAppendFlow(tp, observedHw)
        }.merge()
    }

    fun hasAnyAdvancedOffset(watchedHighWatermarks: Map<TopicPartition, Long>): Boolean =
        watchedHighWatermarks.any { (tp, observedHw) ->
            val currentHw = partitionStates[tp]?.recoveredNextOffset
            currentHw != null && currentHw > observedHw
        }

    internal fun activeFetchSubscriberCount(topic: TopicName, partition: PartitionId): Int =
        partitionStates[TopicPartition(topic, partition)]?.appendNotifications?.subscriptionCount?.value ?: 0

    private fun singlePartitionAppendFlow(tp: TopicPartition, observedHw: Long): Flow<TopicPartition> {
        val state = partitionStates.computeIfAbsent(tp) { PartitionState() }
        return state.appendNotifications
            .onSubscription {
                val currentHw = state.recoveredNextOffset
                if (currentHw != null && currentHw > observedHw) {
                    emit(LogOffset(currentHw))
                }
            }
            .map { tp }
    }

    suspend fun nextOffset(topic: TopicName, partition: PartitionId): LogOffset {
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }

        state.recoveredNextOffset?.let { return LogOffset(it) }

        return state.mutex.withLock {
            LogOffset(ensureRecoveredLocked(state, partitionDir))
        }
    }

    suspend fun logStartOffset(topic: TopicName, partition: PartitionId): LogOffset {
        nextOffset(topic, partition)
        val state = partitionStates[TopicPartition(topic, partition)] ?: return LogOffset(0L)
        return LogOffset(state.segments.firstOrNull()?.baseOffset ?: 0L)
    }

    suspend fun listSegments(topic: TopicName, partition: PartitionId): List<SegmentSnapshot> {
        nextOffset(topic, partition)
        val state = partitionStates[TopicPartition(topic, partition)] ?: return emptyList()
        return state.segments.map { seg ->
            SegmentSnapshot(
                baseOffset = LogOffset(seg.baseOffset),
                sizeBytes = seg.sizeBytes,
                offsetIndexEntries = seg.offsetIndex.size,
                timeIndexEntries = seg.timeIndex.size,
                maxTimestamp = seg.maxTimestampSoFar,
                isOffloaded = seg.remoteMarker != null && !Files.isRegularFile(seg.logFile),
            )
        }
    }

    suspend fun read(
        topic: TopicName,
        partition: PartitionId,
        fetchOffset: LogOffset,
        maxBytes: Int,
        maxOffsetExclusive: LogOffset? = null,
    ): LogReadResult {
        require(fetchOffset.value >= 0L) { "fetchOffset must be non-negative: ${fetchOffset.value}" }
        require(maxBytes >= 0) { "maxBytes must be non-negative: $maxBytes" }

        val highWatermark = nextOffset(topic, partition)
        val effectiveUpperBound = minOf(
            highWatermark.value,
            (maxOffsetExclusive?.value ?: highWatermark.value).coerceAtLeast(0L),
        )
        val tp = TopicPartition(topic, partition)
        val state = partitionStates[tp]
            ?: return LogReadResult(recordsBytes = EmptyBytes, highWatermark = highWatermark)

        var attempt = 0
        while (true) {
            val genBefore = state.structureGeneration.get()
            if ((genBefore and 1L) != 0L) {
                yield()
                continue
            }

            val segments = state.segments
            val logStartOffset = LogOffset(segments.firstOrNull()?.baseOffset ?: 0L)

            if (maxBytes == 0 || fetchOffset.value >= effectiveUpperBound || segments.isEmpty()) {
                return LogReadResult(
                    recordsBytes = EmptyBytes,
                    highWatermark = highWatermark,
                    logStartOffset = logStartOffset,
                )
            }

            if (hotBatchCache.maxBytes > 0L) {
                val cachedBytes = hotBatchCache.readSequential(
                    topicPartition = tp,
                    structureGeneration = genBefore,
                    fetchOffset = fetchOffset.value,
                    maxOffsetExclusive = effectiveUpperBound,
                    maxBytes = maxBytes,
                )
                if (cachedBytes != null) {
                    if (state.structureGeneration.get() != genBefore && attempt < MAX_CLEANER_READ_RETRIES) {
                        attempt += 1
                        yield()
                        continue
                    }
                    metrics?.recordBatchCacheHit(cachedBytes.size)
                    metrics?.recordStorageRead(cachedBytes.size)
                    return LogReadResult(
                        recordsBytes = cachedBytes,
                        highWatermark = highWatermark,
                        logStartOffset = logStartOffset,
                    )
                }
                metrics?.recordBatchCacheMiss()
            }

            val startSegmentIdx = findStartSegmentIndex(segments, fetchOffset.value)
            val isTailRead = startSegmentIdx == segments.lastIndex &&
                segments[startSegmentIdx].remoteMarker == null
            val candidateBytes: ByteArray? = try {
                val readBlock: suspend () -> ByteArray = {
                    val output = BinaryWriter(initialCapacity = maxBytes.coerceAtMost(65_536))
                    for (idx in startSegmentIdx until segments.size) {
                        val segment = segments[idx]
                        if (segment.baseOffset >= effectiveUpperBound) break
                        if (!Files.isRegularFile(segment.logFile) && segment.remoteMarker != null) {
                            ensureSegmentHydratedInHistoricalLane(tp, segment)
                        }

                        val startBytePos = if (idx == startSegmentIdx) {
                            segment.offsetIndex.lookup(segment.baseOffset, fetchOffset.value)
                                ?.physicalPosition
                                ?.toLong()
                                ?: 0L
                        } else {
                            0L
                        }

                        val outcome = readBatchesFromSegment(
                            segmentFile = segment.logFile,
                            startPosition = startBytePos,
                            fetchOffset = fetchOffset.value,
                            highWatermark = effectiveUpperBound,
                            maxBytes = maxBytes,
                            output = output,
                            throttleHistorical = !isTailRead,
                        )
                        if (outcome == SegmentReadOutcome.STOPPED_AT_BUDGET_OR_HW) {
                            break
                        }
                    }
                    output.toByteArray()
                }
                if (isTailRead) {
                    ioLanes.withTailReadLane(readBlock)
                } else {
                    ioLanes.withHistoricalReadLane(readBlock)
                }
            } catch (e: NoSuchFileException) {
                if (state.structureGeneration.get() != genBefore && attempt < MAX_CLEANER_READ_RETRIES) {
                    attempt += 1
                    yield()
                    continue
                }
                EmptyBytes
            } catch (e: CorruptRecordBatchException) {
                if (state.structureGeneration.get() != genBefore && attempt < MAX_CLEANER_READ_RETRIES) {
                    attempt += 1
                    yield()
                    continue
                }
                throw e
            }

            if (state.structureGeneration.get() != genBefore && attempt < MAX_CLEANER_READ_RETRIES) {
                attempt += 1
                yield()
                continue
            }

            val finalBytes = candidateBytes ?: EmptyBytes
            metrics?.recordStorageRead(finalBytes.size)
            return LogReadResult(
                recordsBytes = finalBytes,
                highWatermark = highWatermark,
                logStartOffset = logStartOffset,
            )
        }
    }

    /**
     * Resolves the earliest record offset whose timestamp is `>= targetTimestamp` across all segments
     * using `.timeindex` ($O(\log N)$) + `.index` ($O(\log N)$) + short `.log` scan.
     */
    suspend fun findOffsetByTimestamp(
        topic: TopicName,
        partition: PartitionId,
        targetTimestamp: Long,
    ): TimestampedOffset? {
        val highWatermark = nextOffset(topic, partition)
        val state = partitionStates[TopicPartition(topic, partition)] ?: return null
        val segments = state.segments
        if (segments.isEmpty() || highWatermark.value == 0L) return null

        val tp = TopicPartition(topic, partition)
        return ioLanes.withHistoricalReadLane {
            for (segment in segments) {
                if (segment.baseOffset >= highWatermark.value) break
                if (segment.sizeBytes == 0L || segment.maxTimestampSoFar < targetTimestamp) continue
                if (!Files.isRegularFile(segment.logFile)) {
                    if (segment.remoteMarker != null) {
                        ensureSegmentHydratedInHistoricalLane(tp, segment)
                    } else {
                        continue
                    }
                }

                val timeFloor = segment.timeIndex.lookup(targetTimestamp)
                val startBytePos = if (timeFloor != null) {
                    val floorOffset = segment.baseOffset + timeFloor.relativeOffset.toLong()
                    segment.offsetIndex.lookup(segment.baseOffset, floorOffset)
                        ?.physicalPosition
                        ?.toLong()
                        ?: 0L
                } else {
                    0L
                }

                val matched = scanSegmentForTimestamp(
                    segmentFile = segment.logFile,
                    startPosition = startBytePos,
                    highWatermark = highWatermark.value,
                    targetTimestamp = targetTimestamp,
                )
                if (matched != null) {
                    return@withHistoricalReadLane matched
                }
            }
            null
        }
    }

    /**
     * Deletes closed segments (never the active segment) whose age exceeds [retentionMs] (`>= 0`).
     */
    internal suspend fun deleteTimeExpiredClosedSegments(
        topic: TopicName,
        partition: PartitionId,
        retentionMs: Long,
        nowMs: Long,
    ): Int {
        if (retentionMs < 0L) return 0
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }

        return state.mutex.withLock {
            ensureRecoveredLocked(state, partitionDir)
            val current = state.segments
            if (current.size <= 1) return@withLock 0

            val active = current.last()
            val closed = current.subList(0, current.lastIndex)
            val expired = ArrayList<LogSegment>()
            val survivors = ArrayList<LogSegment>(current.size)

            for (seg in closed) {
                val effectiveTs = if (seg.maxTimestampSoFar >= 0L) seg.maxTimestampSoFar else seg.lastModifiedMs
                if (nowMs - effectiveTs >= retentionMs) {
                    expired.add(seg)
                } else {
                    survivors.add(seg)
                }
            }

            if (expired.isEmpty()) return@withLock 0
            survivors.add(active)
            hotBatchCache.invalidatePartition(TopicPartition(topic, partition))

            val newLogStartOffset = survivors.first().baseOffset
            persistRemovedSegmentsIntoProducerFloorLocked(
                state = state,
                partitionDir = partitionDir,
                removedSegments = expired,
                newLogStartOffset = newLogStartOffset,
            )

            publishSegmentMutationLocked(state = state, newSegments = survivors) {
                deleteSegmentFilesOnDisk(expired)
            }
            logger.info {
                "Deleted ${expired.size} time-expired segment(s) from ${topic.value}-${partition.value} " +
                    "(newLogStartOffset=$newLogStartOffset)"
            }
            expired.size
        }
    }

    /**
     * Deletes oldest closed segments (never the active segment) until total partition bytes `<= retentionBytes`.
     */
    internal suspend fun deleteSizeExceededClosedSegments(
        topic: TopicName,
        partition: PartitionId,
        retentionBytes: Long,
    ): Int {
        if (retentionBytes < 0L) return 0
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }

        return state.mutex.withLock {
            ensureRecoveredLocked(state, partitionDir)
            val current = state.segments
            if (current.size <= 1) return@withLock 0

            var totalBytes = current.sumOf { effectiveLocalSegmentBytes(it) }
            if (totalBytes <= retentionBytes) return@withLock 0

            val toDelete = ArrayList<LogSegment>()
            val survivors = ArrayList<LogSegment>(current)

            while (totalBytes > retentionBytes && survivors.size > 1) {
                val oldestClosed = survivors.removeFirst()
                totalBytes -= effectiveLocalSegmentBytes(oldestClosed)
                toDelete.add(oldestClosed)
            }

            if (toDelete.isEmpty()) return@withLock 0
            hotBatchCache.invalidatePartition(TopicPartition(topic, partition))

            val newLogStartOffset = survivors.first().baseOffset
            persistRemovedSegmentsIntoProducerFloorLocked(
                state = state,
                partitionDir = partitionDir,
                removedSegments = toDelete,
                newLogStartOffset = newLogStartOffset,
            )

            publishSegmentMutationLocked(state = state, newSegments = survivors) {
                deleteSegmentFilesOnDisk(toDelete)
            }
            logger.info {
                "Deleted ${toDelete.size} size-exceeded segment(s) from ${topic.value}-${partition.value} " +
                    "(newLogStartOffset=$newLogStartOffset, remainingBytes=$totalBytes)"
            }
            toDelete.size
        }
    }

    /**
     * Compacts closed segments (never the active segment), keeping only the latest record per non-null key,
     * preserving tombstones (`value == null`), and replacing each modified segment atomically via temporary
     * `.cleaned` files + `Files.move(..., ATOMIC_MOVE)`.
     */
    internal suspend fun compactClosedSegments(
        topic: TopicName,
        partition: PartitionId,
    ): Int {
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }

        // Phase 1: Snapshot immutable closed segments under partition mutex without doing heavy disk I/O
        val closedSnapshot = state.mutex.withLock {
            ensureRecoveredLocked(state, partitionDir)
            val current = state.segments
            if (current.size <= 1) emptyList() else current.subList(0, current.lastIndex).toList()
        }
        if (closedSnapshot.isEmpty()) return 0

        // Phase 2: Scan closed segments and stage .cleaned temporary files outside the partition write mutex
        val tp = TopicPartition(topic, partition)
        val stagedPlans = ioLanes.withHistoricalReadLane {
            stageCompactionPlansOnDisk(tp, closedSnapshot)
        }
        if (stagedPlans.all { it is StagedSegmentCompaction.Unchanged }) {
            return 0
        }

        // Phase 3: Atomically swap .cleaned files into place and update in-memory segment snapshot under mutex
        return state.mutex.withLock {
            hotBatchCache.invalidatePartition(TopicPartition(topic, partition))
            var compactedCount = 0
            val plansByBaseOffset = stagedPlans.associateBy { it.baseOffset }
            val currentSegments = state.segments
            val emptySegmentsToDelete = ArrayList<LogSegment>()
            val droppedSummaries = ArrayList<SegmentSummary>()

            state.structureGeneration.incrementAndGet() // enter odd generation (mutation in progress)
            try {
                val rebuilt = ioLanes.withWriteLane {
                    val result = ArrayList<LogSegment>(currentSegments.size)
                    for ((idx, seg) in currentSegments.withIndex()) {
                        val isCurrentlyActive = idx == currentSegments.lastIndex
                        val plan = if (isCurrentlyActive) null else plansByBaseOffset[seg.baseOffset]

                        when (plan) {
                            null, is StagedSegmentCompaction.Unchanged -> result.add(seg)
                            is StagedSegmentCompaction.EmptyDrop -> {
                                emptySegmentsToDelete.add(seg)
                                droppedSummaries.add(plan.droppedSummary)
                                compactedCount += 1
                            }
                            is StagedSegmentCompaction.Rewritten -> {
                                channelCache.invalidate(seg.logFile)
                                moveAtomicallyWithFallback(plan.cleanedLogFile, seg.logFile)
                                channelCache.invalidate(seg.logFile)
                                moveAtomicallyWithFallback(plan.cleanedOffsetIndexFile, seg.offsetIndexFile)
                                moveAtomicallyWithFallback(plan.cleanedTimeIndexFile, seg.timeIndexFile)
                                Files.deleteIfExists(seg.remoteMarkerFile)
                                seg.remoteMarker?.let { marker ->
                                    runCatching { remoteTierStore?.deleteSegment(marker.toDescriptor(tp)) }
                                }
                                SegmentSummaryStore.writeAtomically(seg.summaryFile, plan.updatedSummary)
                                result.add(
                                    LogSegment(
                                        baseOffset = seg.baseOffset,
                                        logFile = seg.logFile,
                                        offsetIndexFile = seg.offsetIndexFile,
                                        timeIndexFile = seg.timeIndexFile,
                                        summaryFile = seg.summaryFile,
                                        remoteMarkerFile = seg.remoteMarkerFile,
                                        sizeBytes = plan.newSizeBytes,
                                        bytesSinceLastIndexEntry = plan.bytesSinceLastIndex,
                                        maxTimestampSoFar = plan.maxTimestampSoFar,
                                        lastModifiedMs = clock.millis(),
                                        offsetIndex = OffsetIndex(plan.offsetEntries),
                                        timeIndex = TimeIndex(plan.timeEntries),
                                        trackedNextOffset = plan.updatedSummary.nextOffset,
                                        summary = plan.updatedSummary,
                                    ),
                                )
                                compactedCount += 1
                            }
                        }
                    }
                    if (droppedSummaries.isNotEmpty()) {
                        val newFloorCeiling = result.firstOrNull()?.baseOffset ?: 0L
                        val updatedFloor = ProducerFloorSnapshot.foldRemovedSegments(
                            existing = state.producerFloor,
                            removedSummaries = droppedSummaries,
                            newLogStartOffset = newFloorCeiling,
                        )
                        ProducerFloorStore.writeAtomically(partitionDir, updatedFloor)
                        state.producerFloor = updatedFloor
                    }
                    if (emptySegmentsToDelete.isNotEmpty()) {
                        for (emptySeg in emptySegmentsToDelete) {
                            channelCache.invalidate(emptySeg.logFile)
                            Files.deleteIfExists(emptySeg.logFile)
                            Files.deleteIfExists(emptySeg.offsetIndexFile)
                            Files.deleteIfExists(emptySeg.timeIndexFile)
                            Files.deleteIfExists(emptySeg.summaryFile)
                            Files.deleteIfExists(emptySeg.remoteMarkerFile)
                            emptySeg.remoteMarker?.let { marker ->
                                runCatching { remoteTierStore?.deleteSegment(marker.toDescriptor(tp)) }
                            }
                        }
                    }
                    result.toList()
                }
                state.segments = rebuilt
            } finally {
                // Clean up any leftover staged .cleaned files if cancelled or skipped, then restore even generation
                withContext(ioLanes.writeDispatcher) {
                    for (plan in stagedPlans) {
                        if (plan is StagedSegmentCompaction.Rewritten) {
                            Files.deleteIfExists(plan.cleanedLogFile)
                            Files.deleteIfExists(plan.cleanedOffsetIndexFile)
                            Files.deleteIfExists(plan.cleanedTimeIndexFile)
                        }
                    }
                }
                state.structureGeneration.incrementAndGet()
            }

            if (compactedCount > 0) {
                logger.info {
                    "Compacted $compactedCount closed segment(s) in ${topic.value}-${partition.value}"
                }
            }
            compactedCount
        }
    }

    private suspend fun stageCompactionPlansOnDisk(
        tp: TopicPartition,
        closedSegments: List<LogSegment>,
    ): List<StagedSegmentCompaction> {
        val decodedBySegment = ArrayList<Pair<LogSegment, List<DecodedRecordBatch>>>(closedSegments.size)
        val latestOffsetByKey = HashMap<ByteArrayKey, Long>()

        for (seg in closedSegments) {
            if (!Files.isRegularFile(seg.logFile)) {
                if (seg.remoteMarker != null) {
                    ensureSegmentHydratedInHistoricalLane(tp, seg)
                } else {
                    decodedBySegment.add(seg to emptyList())
                    continue
                }
            }
            val rawBytes = channelCache.acquireForRead(seg.logFile).use { lease ->
                readAllChannelBytes(lease.channel)
            }
            ioLanes.throttleHistoricalBytes(rawBytes.size.toLong())
            val batches = RecordBatchCodec.decodeAllBatches(
                bytes = rawBytes,
                maxUncompressedBatchBytes = maxUncompressedBatchBytes,
            )
            decodedBySegment.add(seg to batches)

            for (batch in batches) {
                if ((batch.attributes.toInt() and CONTROL_BATCH_MASK) != 0) continue
                for (rec in batch.records) {
                    val keyBytes = rec.key ?: continue
                    val recordOffset = batch.baseOffset + rec.offsetDelta.toLong()
                    latestOffsetByKey[ByteArrayKey(keyBytes)] = recordOffset
                }
            }
        }

        val staged = ArrayList<StagedSegmentCompaction>(decodedBySegment.size)
        try {
            for ((seg, batches) in decodedBySegment) {
                var anyRecordDropped = false
                val survivingBatchPayloads = ArrayList<CompactedBatchFrame>()

                for (batch in batches) {
                    if ((batch.attributes.toInt() and CONTROL_BATCH_MASK) != 0) {
                        val rawBatch = RecordBatchCodec.encodeBatch(
                            records = batch.records,
                            baseOffset = batch.baseOffset,
                            partitionLeaderEpoch = batch.partitionLeaderEpoch,
                            attributes = batch.attributes,
                            baseTimestamp = batch.baseTimestamp,
                            producerId = batch.producerId,
                            producerEpoch = batch.producerEpoch,
                            baseSequence = batch.baseSequence,
                        )
                        survivingBatchPayloads.add(
                            CompactedBatchFrame(
                                baseOffset = batch.baseOffset,
                                maxTimestamp = batch.maxTimestamp,
                                bytes = rawBatch,
                            ),
                        )
                        continue
                    }

                    for (rec in batch.records) {
                        val keyBytes = rec.key
                        val recordOffset = batch.baseOffset + rec.offsetDelta.toLong()
                        if (keyBytes == null || latestOffsetByKey[ByteArrayKey(keyBytes)] != recordOffset) {
                            anyRecordDropped = true
                            continue
                        }

                        val recordTimestamp = batch.baseTimestamp + rec.timestampDelta
                        val adjustedSequence = if (batch.baseSequence >= 0) {
                            batch.baseSequence + rec.offsetDelta
                        } else {
                            -1
                        }
                        val singleRecordBatch = RecordBatchCodec.encodeBatch(
                            records = listOf(
                                RecordEntry(
                                    key = keyBytes,
                                    value = rec.value, // preserves null tombstones!
                                    timestampDelta = 0L,
                                    attributes = rec.attributes,
                                    headers = rec.headers,
                                ),
                            ),
                            baseOffset = recordOffset,
                            partitionLeaderEpoch = batch.partitionLeaderEpoch,
                            attributes = batch.attributes,
                            baseTimestamp = recordTimestamp,
                            producerId = batch.producerId,
                            producerEpoch = batch.producerEpoch,
                            baseSequence = adjustedSequence,
                        )
                        survivingBatchPayloads.add(
                            CompactedBatchFrame(
                                baseOffset = recordOffset,
                                maxTimestamp = recordTimestamp,
                                bytes = singleRecordBatch,
                            ),
                        )
                    }
                }

                if (!anyRecordDropped) {
                    staged.add(StagedSegmentCompaction.Unchanged(seg.baseOffset))
                    continue
                }

                val preCompactionSummary = seg.summary ?: buildSummaryFromDecodedBatches(seg, batches)

                if (survivingBatchPayloads.isEmpty()) {
                    staged.add(StagedSegmentCompaction.EmptyDrop(seg.baseOffset, preCompactionSummary))
                    continue
                }

                staged.add(writeStagedCleanedSegment(seg, survivingBatchPayloads, preCompactionSummary))
                val writtenSize = (staged.last() as? StagedSegmentCompaction.Rewritten)?.newSizeBytes ?: 0L
                ioLanes.throttleHistoricalBytes(writtenSize)
            }
            return staged
        } catch (t: Throwable) {
            for (plan in staged) {
                if (plan is StagedSegmentCompaction.Rewritten) {
                    runCatching { Files.deleteIfExists(plan.cleanedLogFile) }
                    runCatching { Files.deleteIfExists(plan.cleanedOffsetIndexFile) }
                    runCatching { Files.deleteIfExists(plan.cleanedTimeIndexFile) }
                }
            }
            throw t
        }
    }

    private fun writeStagedCleanedSegment(
        original: LogSegment,
        frames: List<CompactedBatchFrame>,
        preCompactionSummary: SegmentSummary,
    ): StagedSegmentCompaction.Rewritten {
        val cleanedLog = original.logFile.resolveSibling("${original.logFile.fileName}$CLEANED_SUFFIX")
        val cleanedOffsetIdx = original.offsetIndexFile.resolveSibling("${original.offsetIndexFile.fileName}$CLEANED_SUFFIX")
        val cleanedTimeIdx = original.timeIndexFile.resolveSibling("${original.timeIndexFile.fileName}$CLEANED_SUFFIX")

        val offsetEntries = ArrayList<OffsetIndexEntry>()
        val timeEntries = ArrayList<TimeIndexEntry>()
        var position = 0L
        var bytesSinceLastIdx = 0
        var maxTsSoFar = Long.MIN_VALUE

        FileChannel.open(
            cleanedLog,
            StandardOpenOption.CREATE,
            StandardOpenOption.WRITE,
            StandardOpenOption.TRUNCATE_EXISTING,
        ).use { logChannel ->
            for (frame in frames) {
                maxTsSoFar = if (maxTsSoFar == Long.MIN_VALUE) {
                    frame.maxTimestamp
                } else {
                    maxOf(maxTsSoFar, frame.maxTimestamp)
                }

                val shouldIndex = if (indexIntervalBytes == 0) {
                    true
                } else {
                    bytesSinceLastIdx >= indexIntervalBytes
                }

                if (shouldIndex && frame.baseOffset >= original.baseOffset && position <= Int.MAX_VALUE.toLong()) {
                    val relLong = frame.baseOffset - original.baseOffset
                    if (relLong <= Int.MAX_VALUE.toLong()) {
                        val rel = relLong.toInt()
                        offsetEntries.add(OffsetIndexEntry(relativeOffset = rel, physicalPosition = position.toInt()))
                        timeEntries.add(TimeIndexEntry(timestamp = maxTsSoFar, relativeOffset = rel))
                        bytesSinceLastIdx = 0
                    }
                }

                val buf = ByteBuffer.wrap(frame.bytes)
                while (buf.hasRemaining()) {
                    logChannel.write(buf)
                }
                position += frame.bytes.size.toLong()
                bytesSinceLastIdx += frame.bytes.size
            }

            if (durableFlush) {
                logChannel.force(false)
            }
        }

        writeRawOffsetEntries(cleanedOffsetIdx, offsetEntries)
        writeRawTimeEntries(cleanedTimeIdx, timeEntries)

        val updatedSummary = preCompactionSummary.copy(
            logSizeBytes = position,
            bytesSinceLastIndexEntry = bytesSinceLastIdx,
            maxTimestamp = maxTsSoFar,
            offsetIndexEntryCount = offsetEntries.size,
            offsetIndexCrc32c = OffsetIndex.computeEntriesCrc32c(offsetEntries),
            timeIndexEntryCount = timeEntries.size,
            timeIndexCrc32c = TimeIndex.computeEntriesCrc32c(timeEntries),
        )

        return StagedSegmentCompaction.Rewritten(
            baseOffset = original.baseOffset,
            cleanedLogFile = cleanedLog,
            cleanedOffsetIndexFile = cleanedOffsetIdx,
            cleanedTimeIndexFile = cleanedTimeIdx,
            newSizeBytes = position,
            bytesSinceLastIndex = bytesSinceLastIdx,
            maxTimestampSoFar = maxTsSoFar,
            offsetEntries = offsetEntries,
            timeEntries = timeEntries,
            updatedSummary = updatedSummary,
        )
    }

    private fun writeRawOffsetEntries(targetFile: Path, entries: List<OffsetIndexEntry>) {
        FileChannel.open(
            targetFile,
            StandardOpenOption.CREATE,
            StandardOpenOption.WRITE,
            StandardOpenOption.TRUNCATE_EXISTING,
        ).use { ch ->
            if (entries.isNotEmpty()) {
                val buf = ByteBuffer.allocate(entries.size * OffsetIndex.ENTRY_SIZE_BYTES)
                for (entry in entries) {
                    buf.putInt(entry.relativeOffset)
                    buf.putInt(entry.physicalPosition)
                }
                buf.flip()
                while (buf.hasRemaining()) {
                    ch.write(buf)
                }
            }
            if (durableFlush) {
                ch.force(false)
            }
        }
    }

    private fun writeRawTimeEntries(targetFile: Path, entries: List<TimeIndexEntry>) {
        FileChannel.open(
            targetFile,
            StandardOpenOption.CREATE,
            StandardOpenOption.WRITE,
            StandardOpenOption.TRUNCATE_EXISTING,
        ).use { ch ->
            if (entries.isNotEmpty()) {
                val buf = ByteBuffer.allocate(entries.size * TimeIndex.ENTRY_SIZE_BYTES)
                for (entry in entries) {
                    buf.putLong(entry.timestamp)
                    buf.putInt(entry.relativeOffset)
                }
                buf.flip()
                while (buf.hasRemaining()) {
                    ch.write(buf)
                }
            }
            if (durableFlush) {
                ch.force(false)
            }
        }
    }

    private suspend inline fun publishSegmentMutationLocked(
        state: PartitionState,
        newSegments: List<LogSegment>,
        crossinline diskMutation: suspend () -> Unit,
    ) {
        state.structureGeneration.incrementAndGet() // odd generation
        try {
            state.segments = newSegments.toList()
            diskMutation()
        } finally {
            state.structureGeneration.incrementAndGet() // even generation
        }
    }

    private suspend fun deleteSegmentFilesOnDisk(segments: List<LogSegment>) {
        val remoteDeletes = ArrayList<Pair<TopicPartition, RemoteSegmentMarker>>()
        ioLanes.withWriteLane {
            for (seg in segments) {
                channelCache.invalidate(seg.logFile)
                Files.deleteIfExists(seg.logFile)
                Files.deleteIfExists(seg.offsetIndexFile)
                Files.deleteIfExists(seg.timeIndexFile)
                Files.deleteIfExists(seg.summaryFile)
                Files.deleteIfExists(seg.remoteMarkerFile)
                val marker = seg.remoteMarker
                if (marker != null && remoteTierStore != null) {
                    val tp = parseTopicPartitionDir(seg.logFile.parent)?.first
                    if (tp != null) {
                        remoteDeletes.add(tp to marker)
                    }
                }
            }
        }
        for ((tp, marker) in remoteDeletes) {
            runCatching { remoteTierStore?.deleteSegment(marker.toDescriptor(tp)) }
        }
    }

    private suspend fun deleteProducerFloorOnDisk(partitionDir: Path) {
        ioLanes.withWriteLane {
            if (Files.isDirectory(partitionDir)) {
                Files.deleteIfExists(ProducerFloorStore.resolveFloorFile(partitionDir))
            }
        }
    }

    private suspend fun persistRemovedSegmentsIntoProducerFloorLocked(
        state: PartitionState,
        partitionDir: Path,
        removedSegments: List<LogSegment>,
        newLogStartOffset: Long,
    ) {
        if (removedSegments.isEmpty()) return
        val updatedFloor = ioLanes.withWriteLane {
            val summaries = removedSegments.map { seg ->
                seg.summary ?: recoverSingleSegment(
                    partitionDir = partitionDir,
                    segmentBaseOffset = seg.baseOffset,
                    isActiveSegment = false,
                ).segment.summary
                    ?: SegmentSummary(
                        baseOffset = seg.baseOffset,
                        nextOffset = seg.trackedNextOffset,
                        logSizeBytes = seg.sizeBytes,
                        bytesSinceLastIndexEntry = seg.bytesSinceLastIndexEntry,
                        maxTimestamp = seg.maxTimestampSoFar,
                        offsetIndexEntryCount = seg.offsetIndex.size,
                        offsetIndexCrc32c = OffsetIndex.computeEntriesCrc32c(seg.offsetIndex.entries()),
                        timeIndexEntryCount = seg.timeIndex.size,
                        timeIndexCrc32c = TimeIndex.computeEntriesCrc32c(seg.timeIndex.entries()),
                    )
            }
            val folded = ProducerFloorSnapshot.foldRemovedSegments(
                existing = state.producerFloor,
                removedSummaries = summaries,
                newLogStartOffset = newLogStartOffset,
            )
            ProducerFloorStore.writeAtomically(partitionDir, folded)
            folded
        }
        state.producerFloor = updatedFloor
    }

    private fun effectiveLocalSegmentBytes(seg: LogSegment): Long =
        if (remoteTierStore != null && seg.remoteMarker != null && !Files.isRegularFile(seg.logFile)) {
            0L
        } else {
            seg.sizeBytes
        }

    /**
     * Offloads a closed, immutable `.log` segment of a user partition to [remoteTierStore],
     * writes its `CRC32C`-verified `<20-digit-baseOffset>.s3` marker, and deletes the local `.log` file.
     *
     * Never offloads active segments or internal topics (`__cluster_metadata`, `__consumer_offsets`, `__transaction_state`).
     */
    suspend fun offloadClosedSegment(
        topic: TopicName,
        partition: PartitionId,
        segmentBaseOffset: Long,
    ): Boolean {
        val tierStore = remoteTierStore ?: return false
        if (TransactionCoordinator.isInternalTopic(topic)) return false

        val tp = TopicPartition(topic, partition)
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(tp) { PartitionState() }

        val candidate = state.mutex.withLock {
            ensureRecoveredLocked(state, partitionDir)
            val current = state.segments
            if (current.size <= 1) return@withLock null
            val idx = current.indexOfFirst { it.baseOffset == segmentBaseOffset }
            if (idx < 0 || idx >= current.lastIndex) return@withLock null
            val seg = current[idx]
            if (seg.remoteMarker != null || !Files.isRegularFile(seg.logFile)) return@withLock null
            seg
        } ?: return false

        val descriptor = ioLanes.withHistoricalReadLane {
            if (candidate.summary == null && !Files.isRegularFile(candidate.summaryFile)) {
                val computedSummary = recoverSingleSegment(
                    partitionDir = partitionDir,
                    segmentBaseOffset = candidate.baseOffset,
                    isActiveSegment = false,
                    writeSummaryFile = true,
                ).segment.summary
                candidate.summary = computedSummary
            }
            val uploaded = tierStore.uploadSegment(
                topicPartition = tp,
                baseOffset = candidate.baseOffset,
                localLogFile = candidate.logFile,
                nextOffset = candidate.trackedNextOffset,
                maxTimestamp = candidate.maxTimestampSoFar,
            )
            ioLanes.throttleHistoricalBytes(uploaded.logSizeBytes)
            uploaded
        }

        val marker = RemoteSegmentMarker(
            baseOffset = descriptor.baseOffset,
            nextOffset = descriptor.nextOffset,
            logSizeBytes = descriptor.logSizeBytes,
            maxTimestamp = descriptor.maxTimestamp,
            payloadCrc32c = descriptor.payloadCrc32c,
            uploadedAtMs = descriptor.uploadedAtMs,
            remoteObjectKey = descriptor.remoteObjectKey,
        )

        val offloaded = state.mutex.withLock {
            val current = state.segments
            val idx = current.indexOfFirst { it.baseOffset == segmentBaseOffset }
            if (idx < 0 || idx >= current.lastIndex) return@withLock false
            val seg = current[idx]
            if (seg.remoteMarker != null || !Files.isRegularFile(seg.logFile)) return@withLock false

            hotBatchCache.invalidatePartition(tp)
            state.structureGeneration.incrementAndGet() // odd generation
            try {
                ioLanes.withWriteLane {
                    RemoteSegmentMarkerStore.writeAtomically(seg.remoteMarkerFile, marker)
                    channelCache.invalidate(seg.logFile)
                    Files.deleteIfExists(seg.logFile)
                }
                seg.remoteMarker = marker
            } finally {
                state.structureGeneration.incrementAndGet() // even generation
            }
            true
        }

        if (offloaded) {
            metrics?.recordRemoteSegmentOffloaded(descriptor.logSizeBytes)
            logger.info {
                "Offloaded closed segment ${candidate.logFile.fileName} for ${topic.value}-${partition.value} " +
                    "(${descriptor.logSizeBytes}B, key=${descriptor.remoteObjectKey})"
            }
        }
        return offloaded
    }

    internal suspend fun offloadEligibleClosedSegments(
        topic: TopicName,
        partition: PartitionId,
        minAgeMs: Long,
        nowMs: Long,
    ): Int {
        if (remoteTierStore == null || TransactionCoordinator.isInternalTopic(topic)) return 0
        val tp = TopicPartition(topic, partition)
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(tp) { PartitionState() }

        val eligibleOffsets = state.mutex.withLock {
            ensureRecoveredLocked(state, partitionDir)
            val current = state.segments
            if (current.size <= 1) return@withLock emptyList()
            val closed = current.subList(0, current.lastIndex)
            closed.filter { seg ->
                if (seg.remoteMarker != null || !Files.isRegularFile(seg.logFile)) {
                    false
                } else {
                    val effectiveTs = if (seg.maxTimestampSoFar >= 0L) seg.maxTimestampSoFar else seg.lastModifiedMs
                    nowMs - effectiveTs >= minAgeMs
                }
            }.map { it.baseOffset }
        }

        var count = 0
        for (baseOffset in eligibleOffsets) {
            if (offloadClosedSegment(topic, partition, baseOffset)) {
                count += 1
            }
        }
        return count
    }

    private suspend fun ensureSegmentHydratedInHistoricalLane(
        tp: TopicPartition,
        segment: LogSegment,
    ) {
        if (Files.isRegularFile(segment.logFile)) return

        val marker = RemoteSegmentMarkerStore.readAndValidateOrNull(segment.remoteMarkerFile)
        if (marker == null || marker.baseOffset != segment.baseOffset) {
            throw CorruptRemoteSegmentException(
                "Missing or corrupt .s3 marker for offloaded segment ${segment.logFile.parent.fileName}/${segment.remoteMarkerFile.fileName}",
            )
        }
        val tierStore = remoteTierStore ?: throw RemoteSegmentUnavailableException(
            "RemoteSegmentTierStore is not configured to hydrate ${segment.logFile.fileName}",
        )

        val newFlight = CompletableDeferred<Unit>()
        val existingFlight = activeHydrations.putIfAbsent(segment.logFile, newFlight)
        if (existingFlight != null) {
            existingFlight.await()
            return
        }

        val tempFile = segment.logFile.resolveSibling("${segment.logFile.fileName}$HYDRATING_SUFFIX")
        try {
            if (!Files.isRegularFile(segment.logFile)) {
                val downloadedBytes = tierStore.downloadSegment(
                    descriptor = marker.toDescriptor(tp),
                    targetTempFile = tempFile,
                )
                ioLanes.throttleHistoricalBytes(downloadedBytes)
                if (Files.isRegularFile(segment.remoteMarkerFile)) {
                    moveAtomicallyWithFallback(tempFile, segment.logFile)
                    metrics?.recordRemoteSegmentHydrated(downloadedBytes)
                    logger.info {
                        "Hydrated remote segment ${segment.logFile.fileName} for ${tp.topic.value}-${tp.partition.value} " +
                            "(${downloadedBytes}B)"
                    }
                } else {
                    Files.deleteIfExists(tempFile)
                }
            }
            newFlight.complete(Unit)
        } catch (t: Throwable) {
            runCatching { Files.deleteIfExists(tempFile) }
            newFlight.completeExceptionally(t)
            throw t
        } finally {
            activeHydrations.remove(segment.logFile, newFlight)
        }
    }

    private fun recordPreparedSliceIntoSummaryBuilder(
        builder: SegmentSummaryBuilder?,
        payloadBytes: ByteArray,
        slice: RecordBatchCodec.PreparedBatchSlice,
    ) {
        if (builder == null) return
        if (slice.isControlBatch) {
            val isCommit = RecordBatchCodec.decodeControlMarkerIsCommit(
                batchBytes = payloadBytes,
                batchOffset = slice.offsetInPayload,
                batchTotalBytes = slice.lengthInBytes,
            )
            builder.onControlBatch(
                controlBatchOffset = slice.baseOffset,
                producerId = slice.producerId,
                producerEpoch = slice.producerEpoch,
                isCommit = isCommit,
            )
        } else {
            builder.onDataBatch(
                baseOffset = slice.baseOffset,
                lastOffsetDelta = slice.lastOffsetDelta,
                isTransactional = slice.isTransactional,
                producerId = slice.producerId,
                producerEpoch = slice.producerEpoch,
                baseSequence = slice.baseSequence,
            )
        }
    }

    private suspend fun finalizeClosedSegmentSummaryOnDisk(
        segment: LogSegment,
        closedNextOffset: Long,
    ) {
        val summary = valOrScanClosedSummary(segment, closedNextOffset)
        SegmentSummaryStore.writeAtomically(segment.summaryFile, summary)
        segment.summary = summary
        segment.activeSummaryBuilder = null
    }

    private suspend fun valOrScanClosedSummary(
        segment: LogSegment,
        closedNextOffset: Long,
    ): SegmentSummary {
        val activeBuilder = segment.activeSummaryBuilder
        if (activeBuilder != null) {
            val offsetEntries = segment.offsetIndex.entries()
            val timeEntries = segment.timeIndex.entries()
            return activeBuilder.build(
                baseOffset = segment.baseOffset,
                nextOffset = closedNextOffset,
                logSizeBytes = segment.sizeBytes,
                bytesSinceLastIndexEntry = segment.bytesSinceLastIndexEntry,
                maxTimestamp = segment.maxTimestampSoFar,
                offsetEntries = offsetEntries,
                timeEntries = timeEntries,
            )
        }
        // Fallback when activeSummaryBuilder was invalidated by an earlier in-place truncateFromOffset
        return recoverSingleSegment(
            partitionDir = segment.logFile.parent,
            segmentBaseOffset = segment.baseOffset,
            isActiveSegment = false,
            writeSummaryFile = false,
        ).segment.summary ?: SegmentSummary(
            baseOffset = segment.baseOffset,
            nextOffset = closedNextOffset,
            logSizeBytes = segment.sizeBytes,
            bytesSinceLastIndexEntry = segment.bytesSinceLastIndexEntry,
            maxTimestamp = segment.maxTimestampSoFar,
            offsetIndexEntryCount = segment.offsetIndex.size,
            offsetIndexCrc32c = OffsetIndex.computeEntriesCrc32c(segment.offsetIndex.entries()),
            timeIndexEntryCount = segment.timeIndex.size,
            timeIndexCrc32c = TimeIndex.computeEntriesCrc32c(segment.timeIndex.entries()),
        )
    }

    private fun buildSummaryFromDecodedBatches(
        segment: LogSegment,
        batches: List<DecodedRecordBatch>,
    ): SegmentSummary {
        val builder = SegmentSummaryBuilder()
        var nextOff = segment.baseOffset
        var maxTs = segment.maxTimestampSoFar
        for (batch in batches) {
            if (batch.isControlBatch) {
                builder.onControlBatch(
                    controlBatchOffset = batch.baseOffset,
                    producerId = batch.producerId,
                    producerEpoch = batch.producerEpoch,
                    isCommit = RecordBatchCodec.decodeControlMarkerIsCommitFromDecoded(batch),
                )
            } else {
                builder.onDataBatch(
                    baseOffset = batch.baseOffset,
                    lastOffsetDelta = batch.lastOffsetDelta,
                    isTransactional = batch.isTransactional,
                    producerId = batch.producerId,
                    producerEpoch = batch.producerEpoch,
                    baseSequence = batch.baseSequence,
                )
            }
            nextOff = maxOf(nextOff, batch.baseOffset + batch.lastOffsetDelta.toLong() + 1L)
            maxTs = if (maxTs == Long.MIN_VALUE) batch.maxTimestamp else maxOf(maxTs, batch.maxTimestamp)
        }
        val offsetEntries = segment.offsetIndex.entries()
        val timeEntries = segment.timeIndex.entries()
        return builder.build(
            baseOffset = segment.baseOffset,
            nextOffset = maxOf(segment.trackedNextOffset, nextOff),
            logSizeBytes = segment.sizeBytes,
            bytesSinceLastIndexEntry = segment.bytesSinceLastIndexEntry,
            maxTimestamp = maxTs,
            offsetEntries = offsetEntries,
            timeEntries = timeEntries,
        )
    }

    private suspend fun discoverOnDiskPartitions(): List<Pair<TopicPartition, Path>> =
        ioLanes.withWriteLane {
            if (!Files.isDirectory(baseLogDir)) {
                emptyList()
            } else {
                Files.list(baseLogDir).use { stream ->
                    stream.asSequence()
                        .filter { Files.isDirectory(it) }
                        .mapNotNull { dir -> parseTopicPartitionDir(dir) }
                        .toList()
                }
            }
        }

    private fun shouldRollSegment(
        currentSizeBytes: Long,
        segmentBaseOffset: Long,
        nextSlice: RecordBatchCodec.PreparedBatchSlice,
    ): Boolean {
        if (currentSizeBytes == 0L) return false
        if (currentSizeBytes >= segmentBytes.toLong()) return true
        if (currentSizeBytes + nextSlice.lengthInBytes.toLong() > segmentBytes.toLong()) return true
        if (nextSlice.lastOffset - segmentBaseOffset > Int.MAX_VALUE.toLong()) return true
        return false
    }

    private suspend fun ensureRecoveredLocked(
        state: PartitionState,
        partitionDir: Path,
    ): Long {
        state.recoveredNextOffset?.let { return it }

        val recovery = ioLanes.withWriteLane {
            recoverPartitionSegments(partitionDir)
        }
        state.producerFloor = recovery.producerFloor
        state.segments = recovery.segments
        state.recoveredNextOffset = recovery.nextOffset
        return recovery.nextOffset
    }

    private suspend fun recoverPartitionSegments(partitionDir: Path): PartitionRecovery {
        if (!Files.isDirectory(partitionDir)) {
            return PartitionRecovery(segments = emptyList(), nextOffset = 0L, producerFloor = null)
        }

        // Remove any incomplete .cleaned, .tmp, or .hydrating.tmp files left behind by an unclean crash
        Files.list(partitionDir).use { stream ->
            stream.asSequence()
                .filter { Files.isRegularFile(it) }
                .filter {
                    val name = it.fileName.toString()
                    name.endsWith(CLEANED_SUFFIX) || name.endsWith(".tmp") || name.endsWith(HYDRATING_SUFFIX)
                }
                .toList()
                .forEach { Files.deleteIfExists(it) }
        }

        val loadedFloor = ProducerFloorStore.readAndValidateOrNull(partitionDir)

        val discoveredBaseOffsets = Files.list(partitionDir).use { stream ->
            stream.asSequence()
                .filter { Files.isRegularFile(it) }
                .mapNotNull { path ->
                    val name = path.fileName.toString()
                    SegmentFileNames.parseBaseOffsetFromLogFileName(name)
                        ?: SegmentFileNames.parseBaseOffsetFromRemoteMarkerFileName(name)
                }
                .distinct()
                .sorted()
                .toList()
        }

        if (discoveredBaseOffsets.isEmpty()) {
            return PartitionRecovery(
                segments = emptyList(),
                nextOffset = loadedFloor?.upToOffsetExclusive ?: 0L,
                producerFloor = loadedFloor,
            )
        }

        val recoveredSegments = ArrayList<LogSegment>(discoveredBaseOffsets.size)
        var logEndOffset = maxOf(discoveredBaseOffsets.first(), loadedFloor?.upToOffsetExclusive ?: 0L)

        for ((idx, baseOffset) in discoveredBaseOffsets.withIndex()) {
            val isActiveSegment = idx == discoveredBaseOffsets.lastIndex
            val logFile = resolveSegmentSibling(partitionDir, SegmentFileNames.logFileName(baseOffset))
            val remoteMarkerFile = resolveSegmentSibling(partitionDir, SegmentFileNames.remoteMarkerFileName(baseOffset))
            val hasLocalLog = Files.isRegularFile(logFile)
            val hasRemoteMarker = Files.isRegularFile(remoteMarkerFile)

            val segRecovery = if (!hasLocalLog && hasRemoteMarker) {
                recoverOffloadedSegmentFromMarker(partitionDir, baseOffset, remoteMarkerFile)
            } else if (!isActiveSegment) {
                (tryRecoverClosedSegmentFromSummary(partitionDir, baseOffset)
                    ?.also { fastPathSummaryLoads.incrementAndGet() }
                    ?: recoverSingleSegment(
                        partitionDir = partitionDir,
                        segmentBaseOffset = baseOffset,
                        isActiveSegment = false,
                        writeSummaryFile = true,
                    )).also { rec ->
                    if (hasRemoteMarker) {
                        val validMarker = RemoteSegmentMarkerStore.readAndValidateOrNull(remoteMarkerFile)
                        if (validMarker != null && validMarker.logSizeBytes == rec.segment.sizeBytes) {
                            rec.segment.remoteMarker = validMarker
                        } else {
                            Files.deleteIfExists(remoteMarkerFile)
                        }
                    }
                }
            } else {
                val staleActiveSummary = resolveSegmentSibling(
                    partitionDir,
                    SegmentFileNames.summaryFileName(baseOffset),
                )
                Files.deleteIfExists(staleActiveSummary)
                recoverSingleSegment(
                    partitionDir = partitionDir,
                    segmentBaseOffset = baseOffset,
                    isActiveSegment = true,
                    writeSummaryFile = false,
                )
            }
            recoveredSegments.add(segRecovery.segment)
            logEndOffset = maxOf(logEndOffset, segRecovery.nextOffset)
        }

        return PartitionRecovery(
            segments = recoveredSegments,
            nextOffset = logEndOffset,
            producerFloor = loadedFloor,
        )
    }

    private fun recoverOffloadedSegmentFromMarker(
        partitionDir: Path,
        segmentBaseOffset: Long,
        remoteMarkerFile: Path,
    ): SingleSegmentRecovery {
        val marker = RemoteSegmentMarkerStore.readAndValidateOrNull(remoteMarkerFile)
        if (marker == null || marker.baseOffset != segmentBaseOffset) {
            throw CorruptRemoteSegmentException(
                "Corrupt or mismatched remote segment marker ${partitionDir.fileName}/${remoteMarkerFile.fileName}",
            )
        }

        val logFile = resolveSegmentSibling(partitionDir, SegmentFileNames.logFileName(segmentBaseOffset))
        val offsetIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.offsetIndexFileName(segmentBaseOffset))
        val timeIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.timeIndexFileName(segmentBaseOffset))
        val summaryFile = resolveSegmentSibling(partitionDir, SegmentFileNames.summaryFileName(segmentBaseOffset))

        val validatedOffsetIdx = OffsetIndex.readValidatedWithCrcFromDisk(
            indexFile = offsetIndexFile,
            logSizeBytes = marker.logSizeBytes,
        )
        val validatedTimeIdx = TimeIndex.readValidatedWithCrcFromDisk(timeIndexFile)

        val offsetEntries = validatedOffsetIdx?.entries ?: emptyList()
        val timeEntries = validatedTimeIdx?.entries ?: emptyList()

        val summary = SegmentSummaryStore.readAndValidateOrNull(summaryFile)
            ?.takeIf { it.baseOffset == segmentBaseOffset && it.logSizeBytes == marker.logSizeBytes }

        val segment = LogSegment(
            baseOffset = segmentBaseOffset,
            logFile = logFile,
            offsetIndexFile = offsetIndexFile,
            timeIndexFile = timeIndexFile,
            summaryFile = summaryFile,
            remoteMarkerFile = remoteMarkerFile,
            sizeBytes = marker.logSizeBytes,
            bytesSinceLastIndexEntry = summary?.bytesSinceLastIndexEntry ?: 0,
            maxTimestampSoFar = marker.maxTimestamp,
            lastModifiedMs = marker.uploadedAtMs,
            offsetIndex = OffsetIndex(offsetEntries),
            timeIndex = TimeIndex(timeEntries),
            trackedNextOffset = marker.nextOffset,
            summary = summary,
            activeSummaryBuilder = null,
            remoteMarker = marker,
        )

        return SingleSegmentRecovery(segment = segment, nextOffset = marker.nextOffset)
    }

    /**
     * $O(1)$ closed-segment boot fast-path: validates `<baseOffset>.sum` (`"KZSS"` + `CRC32C`),
     * verifies exact `.log` byte size, and checks `.index` / `.timeindex` counts & `CRC32C` digests.
     * When all checks pass, skips reading `.log` entirely; returns `null` to trigger full `.log` scan
     * and `.sum` regeneration if any artifact is missing or corrupted.
     */
    private fun tryRecoverClosedSegmentFromSummary(
        partitionDir: Path,
        segmentBaseOffset: Long,
    ): SingleSegmentRecovery? {
        val summaryFile = resolveSegmentSibling(partitionDir, SegmentFileNames.summaryFileName(segmentBaseOffset))
        if (!Files.isRegularFile(summaryFile)) return null

        val summary = SegmentSummaryStore.readAndValidateOrNull(summaryFile)
        if (summary == null || summary.baseOffset != segmentBaseOffset) {
            logger.warn {
                "Corrupt or mismatched segment summary ${partitionDir.fileName}/${summaryFile.fileName}; regenerating from .log"
            }
            return null
        }

        val logFile = resolveSegmentSibling(partitionDir, SegmentFileNames.logFileName(segmentBaseOffset))
        if (!Files.isRegularFile(logFile)) return null
        val actualLogSize = runCatching { Files.size(logFile) }.getOrNull() ?: return null
        if (actualLogSize != summary.logSizeBytes) {
            logger.warn {
                "Segment size mismatch for ${partitionDir.fileName}/${logFile.fileName} " +
                    "(disk=$actualLogSize, summary=${summary.logSizeBytes}); regenerating from .log"
            }
            return null
        }

        val offsetIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.offsetIndexFileName(segmentBaseOffset))
        val validatedOffsetIdx = OffsetIndex.readValidatedWithCrcFromDisk(
            indexFile = offsetIndexFile,
            logSizeBytes = summary.logSizeBytes,
        )
        if (
            validatedOffsetIdx == null ||
            validatedOffsetIdx.entries.size != summary.offsetIndexEntryCount ||
            validatedOffsetIdx.crc32c != summary.offsetIndexCrc32c
        ) {
            return null
        }

        val timeIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.timeIndexFileName(segmentBaseOffset))
        val validatedTimeIdx = TimeIndex.readValidatedWithCrcFromDisk(timeIndexFile)
        if (
            validatedTimeIdx == null ||
            validatedTimeIdx.entries.size != summary.timeIndexEntryCount ||
            validatedTimeIdx.crc32c != summary.timeIndexCrc32c
        ) {
            return null
        }

        val fileLastModifiedMs = runCatching { Files.getLastModifiedTime(logFile).toMillis() }
            .getOrElse { clock.millis() }

        val remoteMarkerFile = resolveSegmentSibling(partitionDir, SegmentFileNames.remoteMarkerFileName(segmentBaseOffset))
        val segment = LogSegment(
            baseOffset = segmentBaseOffset,
            logFile = logFile,
            offsetIndexFile = offsetIndexFile,
            timeIndexFile = timeIndexFile,
            summaryFile = summaryFile,
            remoteMarkerFile = remoteMarkerFile,
            sizeBytes = summary.logSizeBytes,
            bytesSinceLastIndexEntry = summary.bytesSinceLastIndexEntry,
            maxTimestampSoFar = summary.maxTimestamp,
            lastModifiedMs = fileLastModifiedMs,
            offsetIndex = OffsetIndex(validatedOffsetIdx.entries),
            timeIndex = TimeIndex(validatedTimeIdx.entries),
            trackedNextOffset = summary.nextOffset,
            summary = summary,
            activeSummaryBuilder = null,
        )

        return SingleSegmentRecovery(segment = segment, nextOffset = summary.nextOffset)
    }

    private suspend fun recoverSingleSegment(
        partitionDir: Path,
        segmentBaseOffset: Long,
        isActiveSegment: Boolean,
        writeSummaryFile: Boolean = !isActiveSegment,
    ): SingleSegmentRecovery {
        val logFile = resolveSegmentSibling(partitionDir, SegmentFileNames.logFileName(segmentBaseOffset))
        val offsetIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.offsetIndexFileName(segmentBaseOffset))
        val timeIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.timeIndexFileName(segmentBaseOffset))
        val summaryFile = resolveSegmentSibling(partitionDir, SegmentFileNames.summaryFileName(segmentBaseOffset))
        val remoteMarkerFile = resolveSegmentSibling(partitionDir, SegmentFileNames.remoteMarkerFileName(segmentBaseOffset))

        val fileLastModifiedMs = runCatching { Files.getLastModifiedTime(logFile).toMillis() }
            .getOrElse { clock.millis() }
        var fileSize: Long
        var logEndOffset = segmentBaseOffset
        var maxTimestampSoFar = Long.MIN_VALUE
        var bytesSinceLastIndex = 0
        val expectedOffsetEntries = ArrayList<OffsetIndexEntry>()
        val expectedTimeEntries = ArrayList<TimeIndexEntry>()
        val summaryBuilder = SegmentSummaryBuilder()
        var tornTailPosition: Long? = null
        var tornTailReason: String? = null

        channelCache.acquireForRead(logFile).use { lease ->
            val channel = lease.channel
            fileSize = channel.size()
            val headerBuf = ByteBuffer.allocate(RecordBatchCodec.HEADER_SIZE_BYTES)
            var position = 0L

            while (position < fileSize) {
                val remainingInFile = fileSize - position
                if (remainingInFile < RecordBatchCodec.HEADER_SIZE_BYTES) {
                    if (isActiveSegment) {
                        tornTailPosition = position
                        tornTailReason = "partial RecordBatch header (remaining=$remainingInFile bytes)"
                        break
                    }
                    throw CorruptRecordBatchException(
                        "Truncated RecordBatch header in $logFile at byte $position (remaining=$remainingInFile)",
                    )
                }

                headerBuf.clear()
                readFullyAt(channel, headerBuf, position)
                val headerBytes = headerBuf.array()

                val baseOffset = RecordBatchCodec.readInt64BigEndian(headerBytes, RecordBatchCodec.BASE_OFFSET_OFFSET)
                val batchLength = RecordBatchCodec.readInt32BigEndian(headerBytes, RecordBatchCodec.BATCH_LENGTH_OFFSET)
                val totalBatchBytes = RecordBatchCodec.BATCH_OVERHEAD_BYTES.toLong() + batchLength.toLong()

                if (batchLength < RecordBatchCodec.MIN_BATCH_LENGTH) {
                    throw CorruptRecordBatchException(
                        "Corrupt batchLength=$batchLength in $logFile at byte $position (remaining=$remainingInFile)",
                    )
                }

                val magic = headerBytes[RecordBatchCodec.MAGIC_OFFSET]
                if (magic != RecordBatchCodec.MAGIC_V2) {
                    throw CorruptRecordBatchException(
                        "Unsupported RecordBatch magic=$magic in $logFile at byte $position",
                    )
                }

                val storedCrc = RecordBatchCodec.readInt32BigEndian(headerBytes, RecordBatchCodec.CRC_OFFSET)
                val lastOffsetDelta = RecordBatchCodec.readInt32BigEndian(
                    headerBytes,
                    RecordBatchCodec.LAST_OFFSET_DELTA_OFFSET,
                )
                if (lastOffsetDelta < 0) {
                    throw CorruptRecordBatchException(
                        "Negative lastOffsetDelta=$lastOffsetDelta in $logFile at byte $position",
                    )
                }

                if (totalBatchBytes > remainingInFile) {
                    if (isActiveSegment) {
                        tornTailPosition = position
                        tornTailReason = "incomplete RecordBatch payload (expected=$totalBatchBytes bytes, remaining=$remainingInFile bytes)"
                        break
                    }
                    throw CorruptRecordBatchException(
                        "Corrupt batchLength=$batchLength in $logFile at byte $position (remaining=$remainingInFile)",
                    )
                }

                val batchMaxTimestamp = RecordBatchCodec.readInt64BigEndian(
                    headerBytes,
                    RecordBatchCodec.MAX_TIMESTAMP_OFFSET,
                )

                // Verify full Castagnoli CRC32C over [attributes .. endOfBatch)
                val crcRegionLength = totalBatchBytes.toInt() - RecordBatchCodec.ATTRIBUTES_OFFSET
                val crcRegionBytes = ByteArray(crcRegionLength)
                readFullyAt(
                    channel = channel,
                    target = ByteBuffer.wrap(crcRegionBytes),
                    filePosition = position + RecordBatchCodec.ATTRIBUTES_OFFSET,
                )
                if (!Crc32c.verify(crcRegionBytes, expectedCrc = storedCrc)) {
                    val isLastBatchInFile = (position + totalBatchBytes) == fileSize
                    if (isActiveSegment && isLastBatchInFile) {
                        tornTailPosition = position
                        tornTailReason = "CRC32C mismatch on trailing RecordBatch (baseOffset=$baseOffset)"
                        break
                    }
                    throw CorruptRecordBatchException(
                        "CRC32C integrity check failed in $logFile at byte $position (baseOffset=$baseOffset)",
                    )
                }

                val attributes = RecordBatchCodec.readInt16BigEndian(headerBytes, RecordBatchCodec.ATTRIBUTES_OFFSET)
                val producerId = RecordBatchCodec.readInt64BigEndian(headerBytes, RecordBatchCodec.PRODUCER_ID_OFFSET)
                val producerEpoch = RecordBatchCodec.readInt16BigEndian(headerBytes, RecordBatchCodec.PRODUCER_EPOCH_OFFSET)
                val baseSequence = RecordBatchCodec.readInt32BigEndian(headerBytes, RecordBatchCodec.BASE_SEQUENCE_OFFSET)
                val recordsCount = RecordBatchCodec.readInt32BigEndian(headerBytes, RecordBatchCodec.RECORDS_COUNT_OFFSET)
                val isControl = (attributes.toInt() and CONTROL_BATCH_MASK) != 0
                if (isControl) {
                    val payloadOffsetInCrc = RecordBatchCodec.HEADER_SIZE_BYTES - RecordBatchCodec.ATTRIBUTES_OFFSET
                    val isCommit = RecordBatchCodec.decodeControlMarkerIsCommitFromPayload(
                        attributes = attributes,
                        recordsCount = recordsCount,
                        recordsPayload = crcRegionBytes,
                        payloadOffset = payloadOffsetInCrc,
                        payloadLength = crcRegionBytes.size - payloadOffsetInCrc,
                    )
                    summaryBuilder.onControlBatch(
                        controlBatchOffset = baseOffset,
                        producerId = producerId,
                        producerEpoch = producerEpoch,
                        isCommit = isCommit,
                    )
                } else {
                    val isTxn = (attributes.toInt() and RecordBatchCodec.IS_TRANSACTIONAL_MASK) != 0
                    summaryBuilder.onDataBatch(
                        baseOffset = baseOffset,
                        lastOffsetDelta = lastOffsetDelta,
                        isTransactional = isTxn,
                        producerId = producerId,
                        producerEpoch = producerEpoch,
                        baseSequence = baseSequence,
                    )
                }

                maxTimestampSoFar = if (maxTimestampSoFar == Long.MIN_VALUE) {
                    batchMaxTimestamp
                } else {
                    maxOf(maxTimestampSoFar, batchMaxTimestamp)
                }

                val shouldIndex = if (indexIntervalBytes == 0) {
                    true
                } else {
                    bytesSinceLastIndex >= indexIntervalBytes
                }

                if (shouldIndex && baseOffset >= segmentBaseOffset && position <= Int.MAX_VALUE.toLong()) {
                    val relOffsetLong = baseOffset - segmentBaseOffset
                    if (relOffsetLong <= Int.MAX_VALUE.toLong()) {
                        val relOffset = relOffsetLong.toInt()
                        expectedOffsetEntries.add(
                            OffsetIndexEntry(relativeOffset = relOffset, physicalPosition = position.toInt()),
                        )
                        expectedTimeEntries.add(
                            TimeIndexEntry(timestamp = maxTimestampSoFar, relativeOffset = relOffset),
                        )
                        bytesSinceLastIndex = 0
                    }
                }

                bytesSinceLastIndex += totalBatchBytes.toInt()
                logEndOffset = maxOf(logEndOffset, baseOffset + lastOffsetDelta.toLong() + 1L)
                position += totalBatchBytes
            }
        }

        if (tornTailPosition != null) {
            val truncatedAt = tornTailPosition
            val previousSize = fileSize
            channelCache.invalidate(logFile)
            FileChannel.open(logFile, StandardOpenOption.WRITE).use { writeChannel ->
                writeChannel.truncate(truncatedAt)
                if (durableFlush) {
                    writeChannel.force(false)
                }
            }
            fileSize = truncatedAt
            metrics?.recordTruncatedTornBatch()
            logger.warn {
                "Auto-truncated torn write at tail of active segment ${logFile.parent.fileName}/${logFile.fileName} " +
                    "(truncatedAt=$truncatedAt, previousSize=$previousSize, recoveredNextOffset=$logEndOffset): $tornTailReason"
            }
        }

        val diskOffsetEntries = if (tornTailPosition == null) {
            OffsetIndex.readAndValidateFromDisk(offsetIndexFile, logSizeBytes = fileSize)
        } else {
            null
        }
        val diskTimeEntries = if (tornTailPosition == null) {
            TimeIndex.readAndValidateFromDisk(timeIndexFile)
        } else {
            null
        }

        val needsRebuild = tornTailPosition != null ||
            diskOffsetEntries == null ||
            diskTimeEntries == null ||
            diskOffsetEntries != expectedOffsetEntries ||
            diskTimeEntries != expectedTimeEntries

        if (needsRebuild) {
            OffsetIndex.writeAllEntriesToDisk(offsetIndexFile, expectedOffsetEntries, flush = durableFlush)
            TimeIndex.writeAllEntriesToDisk(timeIndexFile, expectedTimeEntries, flush = durableFlush)
            logger.info {
                "Reconstructed sparse indices for segment ${logFile.parent.fileName}/${logFile.fileName} " +
                    "(entries=${expectedOffsetEntries.size})"
            }
        }

        val builtClosedSummary = if (!isActiveSegment) {
            val sum = summaryBuilder.build(
                baseOffset = segmentBaseOffset,
                nextOffset = logEndOffset,
                logSizeBytes = fileSize,
                bytesSinceLastIndexEntry = bytesSinceLastIndex,
                maxTimestamp = maxTimestampSoFar,
                offsetEntries = expectedOffsetEntries,
                timeEntries = expectedTimeEntries,
            )
            if (writeSummaryFile) {
                SegmentSummaryStore.writeAtomically(summaryFile, sum)
            }
            sum
        } else {
            null
        }

        val segment = LogSegment(
            baseOffset = segmentBaseOffset,
            logFile = logFile,
            offsetIndexFile = offsetIndexFile,
            timeIndexFile = timeIndexFile,
            summaryFile = summaryFile,
            remoteMarkerFile = remoteMarkerFile,
            sizeBytes = fileSize,
            bytesSinceLastIndexEntry = bytesSinceLastIndex,
            maxTimestampSoFar = maxTimestampSoFar,
            lastModifiedMs = fileLastModifiedMs,
            offsetIndex = OffsetIndex(expectedOffsetEntries),
            timeIndex = TimeIndex(expectedTimeEntries),
            trackedNextOffset = logEndOffset,
            summary = builtClosedSummary,
            activeSummaryBuilder = if (isActiveSegment) summaryBuilder else null,
        )

        return SingleSegmentRecovery(segment = segment, nextOffset = logEndOffset)
    }

    private suspend fun readBatchesFromSegment(
        segmentFile: Path,
        startPosition: Long,
        fetchOffset: Long,
        highWatermark: Long,
        maxBytes: Int,
        output: BinaryWriter,
        throttleHistorical: Boolean = false,
    ): SegmentReadOutcome {
        channelCache.acquireForRead(segmentFile).use { lease ->
            val channel = lease.channel
            val fileSize = channel.size()
            if (fileSize == 0L || startPosition >= fileSize) {
                return SegmentReadOutcome.REACHED_EOF
            }

            val headerBuf = ByteBuffer.allocate(RecordBatchCodec.HEADER_SIZE_BYTES)
            var position = startPosition

            while (position < fileSize) {
                if (fileSize - position < RecordBatchCodec.HEADER_SIZE_BYTES) {
                    return SegmentReadOutcome.REACHED_EOF
                }

                headerBuf.clear()
                readFullyAt(channel, headerBuf, position)
                val headerBytes = headerBuf.array()

                val baseOffset = RecordBatchCodec.readInt64BigEndian(headerBytes, RecordBatchCodec.BASE_OFFSET_OFFSET)
                if (baseOffset >= highWatermark) {
                    return SegmentReadOutcome.STOPPED_AT_BUDGET_OR_HW
                }

                val batchLength = RecordBatchCodec.readInt32BigEndian(headerBytes, RecordBatchCodec.BATCH_LENGTH_OFFSET)
                val totalBatchBytesLong = RecordBatchCodec.BATCH_OVERHEAD_BYTES.toLong() + batchLength.toLong()
                if (batchLength < RecordBatchCodec.MIN_BATCH_LENGTH || position + totalBatchBytesLong > fileSize) {
                    throw CorruptRecordBatchException(
                        "Corrupt batch framing during read in $segmentFile at byte $position",
                    )
                }
                val totalBatchBytes = totalBatchBytesLong.toInt()
                val lastOffsetDelta = RecordBatchCodec.readInt32BigEndian(
                    headerBytes,
                    RecordBatchCodec.LAST_OFFSET_DELTA_OFFSET,
                )
                val batchLastOffset = baseOffset + lastOffsetDelta.toLong()

                if (batchLastOffset >= fetchOffset) {
                    if (output.size.toLong() + totalBatchBytes.toLong() > maxBytes.toLong()) {
                        return SegmentReadOutcome.STOPPED_AT_BUDGET_OR_HW
                    }
                    val batchBytes = ByteArray(totalBatchBytes)
                    readFullyAt(channel, ByteBuffer.wrap(batchBytes), position)
                    diskBatchReads.incrementAndGet()
                    output.writeBytes(batchBytes)
                    if (throttleHistorical) {
                        ioLanes.throttleHistoricalBytes(totalBatchBytesLong)
                    }
                }

                position += totalBatchBytesLong
            }

            return SegmentReadOutcome.REACHED_EOF
        }
    }

    private suspend fun scanSegmentForTimestamp(
        segmentFile: Path,
        startPosition: Long,
        highWatermark: Long,
        targetTimestamp: Long,
    ): TimestampedOffset? {
        channelCache.acquireForRead(segmentFile).use { lease ->
            val channel = lease.channel
            val fileSize = channel.size()
            if (fileSize == 0L || startPosition >= fileSize) return null

            val headerBuf = ByteBuffer.allocate(RecordBatchCodec.HEADER_SIZE_BYTES)
            var position = startPosition

            while (position < fileSize) {
                if (fileSize - position < RecordBatchCodec.HEADER_SIZE_BYTES) break

                headerBuf.clear()
                readFullyAt(channel, headerBuf, position)
                val headerBytes = headerBuf.array()

                val baseOffset = RecordBatchCodec.readInt64BigEndian(headerBytes, RecordBatchCodec.BASE_OFFSET_OFFSET)
                if (baseOffset >= highWatermark) break

                val batchLength = RecordBatchCodec.readInt32BigEndian(headerBytes, RecordBatchCodec.BATCH_LENGTH_OFFSET)
                val totalBatchBytesLong = RecordBatchCodec.BATCH_OVERHEAD_BYTES.toLong() + batchLength.toLong()
                if (batchLength < RecordBatchCodec.MIN_BATCH_LENGTH || position + totalBatchBytesLong > fileSize) {
                    throw CorruptRecordBatchException(
                        "Corrupt batch framing during timestamp scan in $segmentFile at byte $position",
                    )
                }

                val batchMaxTimestamp = RecordBatchCodec.readInt64BigEndian(
                    headerBytes,
                    RecordBatchCodec.MAX_TIMESTAMP_OFFSET,
                )
                if (batchMaxTimestamp >= targetTimestamp) {
                    val batchBytes = ByteArray(totalBatchBytesLong.toInt())
                    readFullyAt(channel, ByteBuffer.wrap(batchBytes), position)
                    ioLanes.throttleHistoricalBytes(totalBatchBytesLong)
                    val decodedBatch = RecordBatchCodec.decodeAllBatches(batchBytes).singleOrNull()
                        ?: throw CorruptRecordBatchException("Expected single RecordBatch at byte $position in $segmentFile")

                    for (record in decodedBatch.records) {
                        val recordOffset = decodedBatch.baseOffset + record.offsetDelta.toLong()
                        val recordTs = decodedBatch.baseTimestamp + record.timestampDelta
                        if (recordOffset < highWatermark && recordTs >= targetTimestamp) {
                            return TimestampedOffset(
                                offset = LogOffset(recordOffset),
                                timestamp = recordTs,
                            )
                        }
                    }
                }

                position += totalBatchBytesLong
            }
            return null
        }
    }

    private fun cachePreparedBatches(
        tp: TopicPartition,
        structureGeneration: Long,
        prepared: RecordBatchCodec.PreparedAppend,
    ) {
        if (hotBatchCache.maxBytes == 0L) return
        for (slice in prepared.batches) {
            if (slice.lengthInBytes.toLong() > hotBatchCache.maxBytes) continue
            val sliceBytes = prepared.bytes.copyOfRange(
                slice.offsetInPayload,
                slice.offsetInPayload + slice.lengthInBytes,
            )
            hotBatchCache.put(
                topicPartition = tp,
                structureGeneration = structureGeneration,
                baseOffset = slice.baseOffset,
                lastOffset = slice.lastOffset,
                batchBytes = sliceBytes,
            )
        }
    }

    private fun createNewSegmentOnDisk(
        partitionDir: Path,
        baseOffset: Long,
        createdMs: Long,
    ): LogSegment {
        val logFile = resolveSegmentSibling(partitionDir, SegmentFileNames.logFileName(baseOffset))
        val offsetIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.offsetIndexFileName(baseOffset))
        val timeIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.timeIndexFileName(baseOffset))
        val summaryFile = resolveSegmentSibling(partitionDir, SegmentFileNames.summaryFileName(baseOffset))
        val remoteMarkerFile = resolveSegmentSibling(partitionDir, SegmentFileNames.remoteMarkerFileName(baseOffset))

        Files.deleteIfExists(summaryFile)
        Files.deleteIfExists(remoteMarkerFile)
        ensureRegularFileExists(logFile)
        ensureRegularFileExists(offsetIndexFile)
        ensureRegularFileExists(timeIndexFile)

        return LogSegment(
            baseOffset = baseOffset,
            logFile = logFile,
            offsetIndexFile = offsetIndexFile,
            timeIndexFile = timeIndexFile,
            summaryFile = summaryFile,
            remoteMarkerFile = remoteMarkerFile,
            sizeBytes = 0L,
            bytesSinceLastIndexEntry = 0,
            maxTimestampSoFar = Long.MIN_VALUE,
            lastModifiedMs = createdMs,
            offsetIndex = OffsetIndex(),
            timeIndex = TimeIndex(),
            trackedNextOffset = baseOffset,
            summary = null,
            activeSummaryBuilder = SegmentSummaryBuilder(),
        )
    }

    private fun ensureRegularFileExists(file: Path) {
        if (!Files.exists(file)) {
            FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE).use { channel ->
                if (durableFlush) {
                    channel.force(false)
                }
            }
        }
    }

    private fun findStartSegmentIndex(segments: List<LogSegment>, targetOffset: Long): Int {
        var low = 0
        var high = segments.lastIndex
        var best = 0

        while (low <= high) {
            val mid = (low + high) ushr 1
            val segBase = segments[mid].baseOffset
            if (segBase <= targetOffset) {
                best = mid
                low = mid + 1
            } else {
                high = mid - 1
            }
        }
        return best
    }

    private fun writeFullyGathering(channel: FileChannel, buffers: Array<ByteBuffer>) {
        if (buffers.isEmpty()) return
        var firstIdx = 0
        while (firstIdx < buffers.size) {
            if (!buffers[firstIdx].hasRemaining()) {
                firstIdx += 1
                continue
            }
            channel.write(buffers, firstIdx, buffers.size - firstIdx)
        }
    }

    private fun readAllChannelBytes(channel: FileChannel): ByteArray {
        val size = channel.size()
        if (size == 0L) return EmptyBytes
        require(size <= Int.MAX_VALUE.toLong()) { "Segment size exceeds Int.MAX_VALUE: $size" }
        val bytes = ByteArray(size.toInt())
        readFullyAt(channel, ByteBuffer.wrap(bytes), 0L)
        return bytes
    }

    private fun readFullyAt(channel: FileChannel, target: ByteBuffer, filePosition: Long) {
        var currentPos = filePosition
        while (target.hasRemaining()) {
            val read = channel.read(target, currentPos)
            if (read < 0) {
                throw CorruptRecordBatchException("Unexpected EOF at byte $currentPos")
            }
            currentPos += read.toLong()
        }
    }

    private fun parseTopicPartitionDir(dir: Path): Pair<TopicPartition, Path>? {
        val normalized = dir.toAbsolutePath().normalize()
        if (normalized.parent != baseLogDir || !normalized.startsWith(baseLogDir)) return null
        val name = normalized.fileName.toString()
        val dashIdx = name.lastIndexOf('-')
        if (dashIdx <= 0 || dashIdx >= name.lastIndex) return null

        val topicStr = name.substring(0, dashIdx)
        val partitionStr = name.substring(dashIdx + 1)
        if (!partitionStr.all { it in '0'..'9' }) return null

        val partitionIdx = partitionStr.toIntOrNull() ?: return null
        val topic = TopicName(topicStr)
        val partition = PartitionId(partitionIdx)

        val valid = runCatching {
            TopicValidator.validateTopicName(topic)
            TopicValidator.validatePartitionId(partition)
        }.isSuccess

        return if (valid) TopicPartition(topic, partition) to normalized else null
    }

    private fun resolvePartitionDir(topic: TopicName, partition: PartitionId): Path {
        TopicValidator.validateTopicName(topic)
        TopicValidator.validatePartitionId(partition)

        val dirName = "${topic.value}-${partition.value}"
        val partitionDir = baseLogDir.resolve(dirName).normalize()
        if (partitionDir.parent != baseLogDir || !partitionDir.startsWith(baseLogDir)) {
            throw InvalidTopicPartitionException(
                "Resolved partition path escapes base log directory: $dirName",
            )
        }
        return partitionDir
    }

    private fun resolveSegmentSibling(partitionDir: Path, fileName: String): Path {
        val resolved = partitionDir.resolve(fileName).normalize()
        if (resolved.parent != partitionDir || !resolved.startsWith(partitionDir)) {
            throw InvalidTopicPartitionException(
                "Resolved segment file escapes partition directory: $resolved",
            )
        }
        return resolved
    }

    private enum class SegmentReadOutcome {
        REACHED_EOF,
        STOPPED_AT_BUDGET_OR_HW,
    }

    private class ByteArrayKey(private val bytes: ByteArray) {
        private val cachedHash: Int = bytes.contentHashCode()
        override fun equals(other: Any?): Boolean = other is ByteArrayKey && bytes.contentEquals(other.bytes)
        override fun hashCode(): Int = cachedHash
    }

    private class CompactedBatchFrame(
        val baseOffset: Long,
        val maxTimestamp: Long,
        val bytes: ByteArray,
    )

    private sealed interface StagedSegmentCompaction {
        val baseOffset: Long

        data class Unchanged(override val baseOffset: Long) : StagedSegmentCompaction
        data class EmptyDrop(
            override val baseOffset: Long,
            val droppedSummary: SegmentSummary,
        ) : StagedSegmentCompaction

        data class Rewritten(
            override val baseOffset: Long,
            val cleanedLogFile: Path,
            val cleanedOffsetIndexFile: Path,
            val cleanedTimeIndexFile: Path,
            val newSizeBytes: Long,
            val bytesSinceLastIndex: Int,
            val maxTimestampSoFar: Long,
            val offsetEntries: List<OffsetIndexEntry>,
            val timeEntries: List<TimeIndexEntry>,
            val updatedSummary: SegmentSummary,
        ) : StagedSegmentCompaction
    }

    private class LogSegment(
        val baseOffset: Long,
        val logFile: Path,
        val offsetIndexFile: Path,
        val timeIndexFile: Path,
        val summaryFile: Path,
        val remoteMarkerFile: Path,
        @Volatile var sizeBytes: Long,
        var bytesSinceLastIndexEntry: Int,
        @Volatile var maxTimestampSoFar: Long,
        @Volatile var lastModifiedMs: Long,
        val offsetIndex: OffsetIndex,
        val timeIndex: TimeIndex,
        @Volatile var trackedNextOffset: Long = baseOffset,
        @Volatile var summary: SegmentSummary? = null,
        var activeSummaryBuilder: SegmentSummaryBuilder? = null,
        @Volatile var remoteMarker: RemoteSegmentMarker? = null,
    )

    private class PendingAppendRequest(
        val topic: TopicName,
        val partition: PartitionId,
        val rawRecordsBytes: ByteArray,
        val preserveBatchBaseOffsets: Boolean,
        val beforeWrite: ((RecordBatchCodec.PreparedAppend) -> PreAppendDecision)?,
        val afterWrite: ((RecordBatchCodec.PreparedAppend) -> Unit)?,
        val wake: CompletableDeferred<Boolean> = CompletableDeferred(),
        val result: CompletableDeferred<AppendResult> = CompletableDeferred(),
        var becameLeader: Boolean = false,
        @Volatile var cancelled: Boolean = false,
    )

    private class AcceptedGroupAppend(
        val req: PendingAppendRequest,
        val prepared: RecordBatchCodec.PreparedAppend,
    )

    private class PartitionState {
        val mutex = Mutex()
        val queueLock = Any()
        val pendingAppends = ArrayDeque<PendingAppendRequest>()
        var leaderRunning: Boolean = false
        val structureGeneration = AtomicLong(0L)
        val appendNotifications = MutableSharedFlow<LogOffset>(
            replay = 0,
            extraBufferCapacity = APPEND_NOTIFICATION_BUFFER,
            onBufferOverflow = BufferOverflow.DROP_OLDEST,
        )

        @Volatile
        var segments: List<LogSegment> = emptyList()

        @Volatile
        var recoveredNextOffset: Long? = null

        @Volatile
        var producerFloor: ProducerFloorSnapshot? = null
    }

    private data class PartitionRecovery(
        val segments: List<LogSegment>,
        val nextOffset: Long,
        val producerFloor: ProducerFloorSnapshot? = null,
    )

    private data class SingleSegmentRecovery(
        val segment: LogSegment,
        val nextOffset: Long,
    )

    companion object {
        const val ACTIVE_SEGMENT_FILE_NAME: String = "00000000000000000000.log"
        private const val CLEANED_SUFFIX: String = ".cleaned"
        private const val HYDRATING_SUFFIX: String = ".hydrating.tmp"
        private const val CONTROL_BATCH_MASK: Int = 0x20
        private const val MAX_CLEANER_READ_RETRIES: Int = 6
        private const val APPEND_NOTIFICATION_BUFFER: Int = 64
        private val EmptyBytes = ByteArray(0)
    }
}
