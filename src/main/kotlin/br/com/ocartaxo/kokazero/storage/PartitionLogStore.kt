package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.Crc32c
import br.com.ocartaxo.kokazero.storage.compression.BatchCompressor
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.BufferOverflow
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
) {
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
    }

    private val baseLogDir: Path = logDir.toAbsolutePath().normalize()
    private val partitionStates = ConcurrentHashMap<TopicPartition, PartitionState>()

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

            // Publish segment list and transactional/idempotent metadata before advancing recoveredNextOffset & waking readers
            state.segments = updatedSegments
            afterWrite?.invoke(prepared)
            state.recoveredNextOffset = prepared.nextOffset
            state.appendNotifications.tryEmit(LogOffset(prepared.nextOffset))

            val logStartOffset = LogOffset(updatedSegments.firstOrNull()?.baseOffset ?: 0L)
            metrics?.recordStorageWrite(prepared.bytes.size)
            logger.debug {
                "Appended ${prepared.bytes.size} bytes to ${topic.value}-${partition.value} " +
                    "(baseOffset=${prepared.baseOffset}, nextOffset=${prepared.nextOffset}, " +
                    "segments=${updatedSegments.size}, fsync=$flushOnProduce)"
            }

            AppendResult(
                baseOffset = LogOffset(prepared.baseOffset),
                nextOffset = LogOffset(prepared.nextOffset),
                logStartOffset = logStartOffset,
            )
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
     * Truncates any batches in `(topic, partition)` whose `baseOffset >= targetNextOffset`, rebuilding
     * clean sparse indexes and updating `recoveredNextOffset` atomically.
     */
    internal suspend fun truncateFromOffset(
        topic: TopicName,
        partition: PartitionId,
        targetNextOffset: LogOffset,
    ) {
        require(targetNextOffset.value >= 0L) { "targetNextOffset must be >= 0, got: ${targetNextOffset.value}" }
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }

        state.mutex.withLock {
            val currentNext = ensureRecoveredLocked(state, partitionDir)
            if (targetNextOffset.value >= currentNext) {
                return@withLock
            }
            val startOffset = state.segments.firstOrNull()?.baseOffset ?: 0L
            if (targetNextOffset.value <= startOffset) {
                replacePartitionBatchesLocked(
                    state = state,
                    partitionDir = partitionDir,
                    topic = topic,
                    partition = partition,
                    rawBatchesBytes = EmptyBytes,
                    startingOffset = targetNextOffset.value,
                    preserveBatchBaseOffsets = true,
                )
                return@withLock
            }

            val survivingBytes = withContext(ioDispatcher) {
                val output = BinaryWriter()
                for (segment in state.segments) {
                    if (segment.baseOffset >= targetNextOffset.value) break
                    val outcome = readBatchesFromSegment(
                        segmentFile = segment.logFile,
                        startPosition = 0L,
                        fetchOffset = startOffset,
                        highWatermark = targetNextOffset.value,
                        maxBytes = Int.MAX_VALUE,
                        output = output,
                    )
                    if (outcome == SegmentReadOutcome.STOPPED_AT_BUDGET_OR_HW) break
                }
                output.toByteArray()
            }

            replacePartitionBatchesLocked(
                state = state,
                partitionDir = partitionDir,
                topic = topic,
                partition = partition,
                rawBatchesBytes = survivingBytes,
                startingOffset = startOffset,
                preserveBatchBaseOffsets = true,
            )
        }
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
        val oldSegments = state.segments
        if (rawBatchesBytes.isEmpty()) {
            publishSegmentMutationLocked(state, emptyList()) {
                deleteSegmentFilesOnDisk(oldSegments)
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
    ): List<LogSegment> {
        val nowMs = clock.millis()
        return withContext(ioDispatcher) {
            Files.createDirectories(partitionDir)
            val mutableSegments = existingSegments.toMutableList()
            var active = mutableSegments.lastOrNull() ?: createNewSegmentOnDisk(
                partitionDir = partitionDir,
                baseOffset = initialSegmentBaseOffset,
                createdMs = nowMs,
            ).also { mutableSegments.add(it) }

            var activeChannel = openAppendChannel(active.logFile)
            var currentSegmentDirty = false

            try {
                for (slice in prepared.batches) {
                    if (shouldRollSegment(active, slice)) {
                        if (flushOnProduce && currentSegmentDirty) {
                            activeChannel.force(false)
                        }
                        activeChannel.close()
                        currentSegmentDirty = false

                        active = createNewSegmentOnDisk(
                            partitionDir = partitionDir,
                            baseOffset = slice.baseOffset,
                            createdMs = nowMs,
                        )
                        mutableSegments.add(active)
                        activeChannel = openAppendChannel(active.logFile)
                        logger.debug {
                            "Rolled new segment ${active.logFile.fileName} for ${topic.value}-${partition.value}"
                        }
                    }

                    val batchPosition = active.sizeBytes
                    active.maxTimestampSoFar = if (active.maxTimestampSoFar == Long.MIN_VALUE) {
                        slice.maxTimestamp
                    } else {
                        maxOf(active.maxTimestampSoFar, slice.maxTimestamp)
                    }
                    active.lastModifiedMs = nowMs

                    val shouldIndex = if (indexIntervalBytes == 0) {
                        true
                    } else {
                        active.bytesSinceLastIndexEntry >= indexIntervalBytes
                    }

                    if (shouldIndex) {
                        val relOffset = (slice.baseOffset - active.baseOffset).toInt()
                        val physPos = batchPosition.toInt()
                        val offsetEntry = OffsetIndexEntry(
                            relativeOffset = relOffset,
                            physicalPosition = physPos,
                        )
                        val timeEntry = TimeIndexEntry(
                            timestamp = active.maxTimestampSoFar,
                            relativeOffset = relOffset,
                        )
                        OffsetIndex.appendEntryToDisk(active.offsetIndexFile, offsetEntry, flush = flushOnProduce)
                        TimeIndex.appendEntryToDisk(active.timeIndexFile, timeEntry, flush = flushOnProduce)
                        active.offsetIndex.appendInMemory(offsetEntry)
                        active.timeIndex.appendInMemory(timeEntry)
                        active.bytesSinceLastIndexEntry = 0
                    }

                    val buf = ByteBuffer.wrap(prepared.bytes, slice.offsetInPayload, slice.lengthInBytes)
                    while (buf.hasRemaining()) {
                        activeChannel.write(buf)
                    }
                    currentSegmentDirty = true
                    active.sizeBytes = batchPosition + slice.lengthInBytes.toLong()
                    active.bytesSinceLastIndexEntry += slice.lengthInBytes
                }

                if (flushOnProduce && currentSegmentDirty) {
                    activeChannel.force(false)
                }
            } finally {
                runCatching { activeChannel.close() }
            }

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
        val state = partitionStates[TopicPartition(topic, partition)]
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

            val startSegmentIdx = findStartSegmentIndex(segments, fetchOffset.value)
            val candidateBytes: ByteArray? = try {
                withContext(ioDispatcher) {
                    val output = BinaryWriter(initialCapacity = maxBytes.coerceAtMost(65_536))
                    for (idx in startSegmentIdx until segments.size) {
                        val segment = segments[idx]
                        if (segment.baseOffset >= effectiveUpperBound) break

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
                        )
                        if (outcome == SegmentReadOutcome.STOPPED_AT_BUDGET_OR_HW) {
                            break
                        }
                    }
                    output.toByteArray()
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

        return withContext(ioDispatcher) {
            for (segment in segments) {
                if (segment.baseOffset >= highWatermark.value) break
                if (segment.sizeBytes == 0L || segment.maxTimestampSoFar < targetTimestamp) continue
                if (!Files.isRegularFile(segment.logFile)) continue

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
                    return@withContext matched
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

            publishSegmentMutationLocked(state = state, newSegments = survivors) {
                deleteSegmentFilesOnDisk(expired)
            }
            logger.info {
                "Deleted ${expired.size} time-expired segment(s) from ${topic.value}-${partition.value} " +
                    "(newLogStartOffset=${survivors.first().baseOffset})"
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

            var totalBytes = current.sumOf { it.sizeBytes }
            if (totalBytes <= retentionBytes) return@withLock 0

            val toDelete = ArrayList<LogSegment>()
            val survivors = ArrayList<LogSegment>(current)

            while (totalBytes > retentionBytes && survivors.size > 1) {
                val oldestClosed = survivors.removeFirst()
                totalBytes -= oldestClosed.sizeBytes
                toDelete.add(oldestClosed)
            }

            if (toDelete.isEmpty()) return@withLock 0

            publishSegmentMutationLocked(state = state, newSegments = survivors) {
                deleteSegmentFilesOnDisk(toDelete)
            }
            logger.info {
                "Deleted ${toDelete.size} size-exceeded segment(s) from ${topic.value}-${partition.value} " +
                    "(newLogStartOffset=${survivors.first().baseOffset}, remainingBytes=$totalBytes)"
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
        val stagedPlans = withContext(ioDispatcher) {
            stageCompactionPlansOnDisk(closedSnapshot)
        }
        if (stagedPlans.all { it is StagedSegmentCompaction.Unchanged }) {
            return 0
        }

        // Phase 3: Atomically swap .cleaned files into place and update in-memory segment snapshot under mutex
        return state.mutex.withLock {
            var compactedCount = 0
            val plansByBaseOffset = stagedPlans.associateBy { it.baseOffset }
            val currentSegments = state.segments
            val emptySegmentsToDelete = ArrayList<LogSegment>()

            state.structureGeneration.incrementAndGet() // enter odd generation (mutation in progress)
            try {
                val rebuilt = withContext(ioDispatcher) {
                    val result = ArrayList<LogSegment>(currentSegments.size)
                    for ((idx, seg) in currentSegments.withIndex()) {
                        val isCurrentlyActive = idx == currentSegments.lastIndex
                        val plan = if (isCurrentlyActive) null else plansByBaseOffset[seg.baseOffset]

                        when (plan) {
                            null, is StagedSegmentCompaction.Unchanged -> result.add(seg)
                            is StagedSegmentCompaction.EmptyDrop -> {
                                emptySegmentsToDelete.add(seg)
                                compactedCount += 1
                            }
                            is StagedSegmentCompaction.Rewritten -> {
                                moveAtomicallyWithFallback(plan.cleanedLogFile, seg.logFile)
                                moveAtomicallyWithFallback(plan.cleanedOffsetIndexFile, seg.offsetIndexFile)
                                moveAtomicallyWithFallback(plan.cleanedTimeIndexFile, seg.timeIndexFile)
                                result.add(
                                    LogSegment(
                                        baseOffset = seg.baseOffset,
                                        logFile = seg.logFile,
                                        offsetIndexFile = seg.offsetIndexFile,
                                        timeIndexFile = seg.timeIndexFile,
                                        sizeBytes = plan.newSizeBytes,
                                        bytesSinceLastIndexEntry = plan.bytesSinceLastIndex,
                                        maxTimestampSoFar = plan.maxTimestampSoFar,
                                        lastModifiedMs = clock.millis(),
                                        offsetIndex = OffsetIndex(plan.offsetEntries),
                                        timeIndex = TimeIndex(plan.timeEntries),
                                    ),
                                )
                                compactedCount += 1
                            }
                        }
                    }
                    if (emptySegmentsToDelete.isNotEmpty()) {
                        for (emptySeg in emptySegmentsToDelete) {
                            Files.deleteIfExists(emptySeg.logFile)
                            Files.deleteIfExists(emptySeg.offsetIndexFile)
                            Files.deleteIfExists(emptySeg.timeIndexFile)
                        }
                    }
                    result.toList()
                }
                state.segments = rebuilt
            } finally {
                // Clean up any leftover staged .cleaned files if cancelled or skipped, then restore even generation
                withContext(ioDispatcher) {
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

    private fun stageCompactionPlansOnDisk(closedSegments: List<LogSegment>): List<StagedSegmentCompaction> {
        val decodedBySegment = ArrayList<Pair<LogSegment, List<DecodedRecordBatch>>>(closedSegments.size)
        val latestOffsetByKey = HashMap<ByteArrayKey, Long>()

        for (seg in closedSegments) {
            if (!Files.isRegularFile(seg.logFile)) {
                decodedBySegment.add(seg to emptyList())
                continue
            }
            val rawBytes = Files.readAllBytes(seg.logFile)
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

                if (survivingBatchPayloads.isEmpty()) {
                    staged.add(StagedSegmentCompaction.EmptyDrop(seg.baseOffset))
                    continue
                }

                staged.add(writeStagedCleanedSegment(seg, survivingBatchPayloads))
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

            if (flushOnProduce) {
                logChannel.force(false)
            }
        }

        writeRawOffsetEntries(cleanedOffsetIdx, offsetEntries)
        writeRawTimeEntries(cleanedTimeIdx, timeEntries)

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
            if (flushOnProduce) {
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
            if (flushOnProduce) {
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
        withContext(ioDispatcher) {
            for (seg in segments) {
                Files.deleteIfExists(seg.logFile)
                Files.deleteIfExists(seg.offsetIndexFile)
                Files.deleteIfExists(seg.timeIndexFile)
            }
        }
    }

    private suspend fun discoverOnDiskPartitions(): List<Pair<TopicPartition, Path>> =
        withContext(ioDispatcher) {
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
        active: LogSegment,
        nextSlice: RecordBatchCodec.PreparedBatchSlice,
    ): Boolean {
        if (active.sizeBytes == 0L) return false
        if (active.sizeBytes >= segmentBytes.toLong()) return true
        if (active.sizeBytes + nextSlice.lengthInBytes.toLong() > segmentBytes.toLong()) return true
        if (nextSlice.lastOffset - active.baseOffset > Int.MAX_VALUE.toLong()) return true
        return false
    }

    private suspend fun ensureRecoveredLocked(
        state: PartitionState,
        partitionDir: Path,
    ): Long {
        state.recoveredNextOffset?.let { return it }

        val recovery = withContext(ioDispatcher) {
            recoverPartitionSegments(partitionDir)
        }
        state.segments = recovery.segments
        state.recoveredNextOffset = recovery.nextOffset
        return recovery.nextOffset
    }

    private fun recoverPartitionSegments(partitionDir: Path): PartitionRecovery {
        if (!Files.isDirectory(partitionDir)) {
            return PartitionRecovery(segments = emptyList(), nextOffset = 0L)
        }

        // Remove any incomplete .cleaned or .tmp files left behind by an unclean crash
        Files.list(partitionDir).use { stream ->
            stream.asSequence()
                .filter { Files.isRegularFile(it) }
                .filter {
                    val name = it.fileName.toString()
                    name.endsWith(CLEANED_SUFFIX) || name.endsWith(".tmp")
                }
                .toList()
                .forEach { Files.deleteIfExists(it) }
        }

        val logFilesByBaseOffset = Files.list(partitionDir).use { stream ->
            stream.asSequence()
                .filter { Files.isRegularFile(it) }
                .mapNotNull { path ->
                    val base = SegmentFileNames.parseBaseOffsetFromLogFileName(path.fileName.toString())
                    if (base != null) base to path else null
                }
                .sortedBy { it.first }
                .toList()
        }

        if (logFilesByBaseOffset.isEmpty()) {
            return PartitionRecovery(segments = emptyList(), nextOffset = 0L)
        }

        val recoveredSegments = ArrayList<LogSegment>(logFilesByBaseOffset.size)
        var logEndOffset = logFilesByBaseOffset.first().first

        for ((baseOffset, _) in logFilesByBaseOffset) {
            val segRecovery = recoverSingleSegment(partitionDir = partitionDir, segmentBaseOffset = baseOffset)
            recoveredSegments.add(segRecovery.segment)
            logEndOffset = maxOf(logEndOffset, segRecovery.nextOffset)
        }

        return PartitionRecovery(segments = recoveredSegments, nextOffset = logEndOffset)
    }

    private fun recoverSingleSegment(partitionDir: Path, segmentBaseOffset: Long): SingleSegmentRecovery {
        val logFile = resolveSegmentSibling(partitionDir, SegmentFileNames.logFileName(segmentBaseOffset))
        val offsetIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.offsetIndexFileName(segmentBaseOffset))
        val timeIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.timeIndexFileName(segmentBaseOffset))

        val fileLastModifiedMs = runCatching { Files.getLastModifiedTime(logFile).toMillis() }
            .getOrElse { clock.millis() }
        var fileSize: Long
        var logEndOffset = segmentBaseOffset
        var maxTimestampSoFar = Long.MIN_VALUE
        var bytesSinceLastIndex = 0
        val expectedOffsetEntries = ArrayList<OffsetIndexEntry>()
        val expectedTimeEntries = ArrayList<TimeIndexEntry>()

        FileChannel.open(logFile, StandardOpenOption.READ).use { channel ->
            fileSize = channel.size()
            val headerBuf = ByteBuffer.allocate(RecordBatchCodec.HEADER_SIZE_BYTES)
            var position = 0L

            while (position < fileSize) {
                val remainingInFile = fileSize - position
                if (remainingInFile < RecordBatchCodec.HEADER_SIZE_BYTES) {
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

                if (batchLength < RecordBatchCodec.MIN_BATCH_LENGTH || totalBatchBytes > remainingInFile) {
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
                    throw CorruptRecordBatchException(
                        "CRC32C integrity check failed in $logFile at byte $position (baseOffset=$baseOffset)",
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

        val diskOffsetEntries = OffsetIndex.readAndValidateFromDisk(offsetIndexFile, logSizeBytes = fileSize)
        val diskTimeEntries = TimeIndex.readAndValidateFromDisk(timeIndexFile)

        val needsRebuild = diskOffsetEntries == null ||
            diskTimeEntries == null ||
            diskOffsetEntries != expectedOffsetEntries ||
            diskTimeEntries != expectedTimeEntries

        if (needsRebuild) {
            OffsetIndex.writeAllEntriesToDisk(offsetIndexFile, expectedOffsetEntries, flush = flushOnProduce)
            TimeIndex.writeAllEntriesToDisk(timeIndexFile, expectedTimeEntries, flush = flushOnProduce)
            logger.info {
                "Reconstructed sparse indices for segment ${logFile.parent.fileName}/${logFile.fileName} " +
                    "(entries=${expectedOffsetEntries.size})"
            }
        }

        val segment = LogSegment(
            baseOffset = segmentBaseOffset,
            logFile = logFile,
            offsetIndexFile = offsetIndexFile,
            timeIndexFile = timeIndexFile,
            sizeBytes = fileSize,
            bytesSinceLastIndexEntry = bytesSinceLastIndex,
            maxTimestampSoFar = maxTimestampSoFar,
            lastModifiedMs = fileLastModifiedMs,
            offsetIndex = OffsetIndex(expectedOffsetEntries),
            timeIndex = TimeIndex(expectedTimeEntries),
        )

        return SingleSegmentRecovery(segment = segment, nextOffset = logEndOffset)
    }

    private fun readBatchesFromSegment(
        segmentFile: Path,
        startPosition: Long,
        fetchOffset: Long,
        highWatermark: Long,
        maxBytes: Int,
        output: BinaryWriter,
    ): SegmentReadOutcome {
        FileChannel.open(segmentFile, StandardOpenOption.READ).use { channel ->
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
                    output.writeBytes(batchBytes)
                }

                position += totalBatchBytesLong
            }

            return SegmentReadOutcome.REACHED_EOF
        }
    }

    private fun scanSegmentForTimestamp(
        segmentFile: Path,
        startPosition: Long,
        highWatermark: Long,
        targetTimestamp: Long,
    ): TimestampedOffset? {
        FileChannel.open(segmentFile, StandardOpenOption.READ).use { channel ->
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

    private fun createNewSegmentOnDisk(
        partitionDir: Path,
        baseOffset: Long,
        createdMs: Long,
    ): LogSegment {
        val logFile = resolveSegmentSibling(partitionDir, SegmentFileNames.logFileName(baseOffset))
        val offsetIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.offsetIndexFileName(baseOffset))
        val timeIndexFile = resolveSegmentSibling(partitionDir, SegmentFileNames.timeIndexFileName(baseOffset))

        ensureRegularFileExists(logFile)
        ensureRegularFileExists(offsetIndexFile)
        ensureRegularFileExists(timeIndexFile)

        return LogSegment(
            baseOffset = baseOffset,
            logFile = logFile,
            offsetIndexFile = offsetIndexFile,
            timeIndexFile = timeIndexFile,
            sizeBytes = 0L,
            bytesSinceLastIndexEntry = 0,
            maxTimestampSoFar = Long.MIN_VALUE,
            lastModifiedMs = createdMs,
            offsetIndex = OffsetIndex(),
            timeIndex = TimeIndex(),
        )
    }

    private fun ensureRegularFileExists(file: Path) {
        if (!Files.exists(file)) {
            FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE).use { channel ->
                if (flushOnProduce) {
                    channel.force(false)
                }
            }
        }
    }

    private fun openAppendChannel(logFile: Path): FileChannel =
        FileChannel.open(
            logFile,
            StandardOpenOption.CREATE,
            StandardOpenOption.WRITE,
            StandardOpenOption.APPEND,
        )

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
        data class EmptyDrop(override val baseOffset: Long) : StagedSegmentCompaction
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
        ) : StagedSegmentCompaction
    }

    private class LogSegment(
        val baseOffset: Long,
        val logFile: Path,
        val offsetIndexFile: Path,
        val timeIndexFile: Path,
        @Volatile var sizeBytes: Long,
        var bytesSinceLastIndexEntry: Int,
        @Volatile var maxTimestampSoFar: Long,
        @Volatile var lastModifiedMs: Long,
        val offsetIndex: OffsetIndex,
        val timeIndex: TimeIndex,
    )

    private class PartitionState {
        val mutex = Mutex()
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
    }

    private data class PartitionRecovery(
        val segments: List<LogSegment>,
        val nextOffset: Long,
    )

    private data class SingleSegmentRecovery(
        val segment: LogSegment,
        val nextOffset: Long,
    )

    companion object {
        const val ACTIVE_SEGMENT_FILE_NAME: String = "00000000000000000000.log"
        private const val CLEANED_SUFFIX: String = ".cleaned"
        private const val CONTROL_BATCH_MASK: Int = 0x20
        private const val MAX_CLEANER_READ_RETRIES: Int = 6
        private const val APPEND_NOTIFICATION_BUFFER: Int = 64
        private val EmptyBytes = ByteArray(0)
    }
}
