package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.Crc32c
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.util.concurrent.ConcurrentHashMap
import kotlin.streams.asSequence

private val logger = KotlinLogging.logger {}

/**
 * Asynchronous multi-segment append-only storage engine persisting native Kafka `RecordBatch` v2 logs
 * alongside sparse `.index` (8-byte entries) and `.timeindex` (12-byte entries) files.
 *
 * Concurrency & safety guarantees:
 * - Fine-grained non-blocking [Mutex] per `(topicName, partitionIndex)` avoids global write contention.
 * - Lock-free concurrent reads via immutable segment snapshots, $O(\log S)$ segment binary search,
 *   $O(\log N)$ sparse `.index` / `.timeindex` binary search, and positional `FileChannel` reads.
 * - All blocking filesystem operations are isolated inside `withContext(ioDispatcher)`.
 * - Automatic segment rotation at `segmentBytes` and automatic index reconstruction on startup.
 */
class PartitionLogStore(
    logDir: Path,
    private val flushOnProduce: Boolean = false,
    private val segmentBytes: Int = BrokerConfig.DEFAULT_SEGMENT_BYTES,
    private val indexIntervalBytes: Int = BrokerConfig.DEFAULT_INDEX_INTERVAL_BYTES,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val metrics: BrokerMetrics? = null,
) {
    init {
        require(segmentBytes >= BrokerConfig.MIN_SEGMENT_BYTES) {
            "segmentBytes must be >= ${BrokerConfig.MIN_SEGMENT_BYTES}, got: $segmentBytes"
        }
        require(indexIntervalBytes >= 0) {
            "indexIntervalBytes must be >= 0, got: $indexIntervalBytes"
        }
    }

    private val baseLogDir: Path = logDir.toAbsolutePath().normalize()
    private val partitionStates = ConcurrentHashMap<TopicPartition, PartitionState>()

    /**
     * Eagerly scans [baseLogDir] on broker startup, validating all existing partition segments
     * and automatically reconstructing any missing, truncated, or corrupted `.index` / `.timeindex` files.
     */
    suspend fun initialize() {
        val discoveredPartitions = withContext(ioDispatcher) {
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

        for ((tp, partitionDir) in discoveredPartitions) {
            val state = partitionStates.computeIfAbsent(tp) { PartitionState() }
            state.mutex.withLock {
                ensureRecoveredLocked(state, partitionDir)
            }
        }
    }

    suspend fun append(
        topic: TopicName,
        partition: PartitionId,
        rawRecordsBytes: ByteArray,
    ): AppendResult {
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }

        return state.mutex.withLock {
            val currentOffset = ensureRecoveredLocked(state, partitionDir)
            val prepared = RecordBatchCodec.prepareBatchesForAppend(
                rawBytes = rawRecordsBytes,
                startingOffset = currentOffset,
            )

            val updatedSegments = withContext(ioDispatcher) {
                Files.createDirectories(partitionDir)
                val mutableSegments = state.segments.toMutableList()
                var active = mutableSegments.lastOrNull() ?: createNewSegmentOnDisk(
                    partitionDir = partitionDir,
                    baseOffset = currentOffset,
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

            // Publish segment list before advancing recoveredNextOffset to preserve happens-before for readers
            state.segments = updatedSegments
            state.recoveredNextOffset = prepared.nextOffset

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

    suspend fun nextOffset(topic: TopicName, partition: PartitionId): LogOffset {
        val partitionDir = resolvePartitionDir(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }

        state.recoveredNextOffset?.let { return LogOffset(it) }

        return state.mutex.withLock {
            LogOffset(ensureRecoveredLocked(state, partitionDir))
        }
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
    ): LogReadResult {
        require(fetchOffset.value >= 0L) { "fetchOffset must be non-negative: ${fetchOffset.value}" }
        require(maxBytes >= 0) { "maxBytes must be non-negative: $maxBytes" }

        val highWatermark = nextOffset(topic, partition)
        val state = partitionStates[TopicPartition(topic, partition)]
        val segments = state?.segments.orEmpty()
        val logStartOffset = LogOffset(segments.firstOrNull()?.baseOffset ?: 0L)

        if (maxBytes == 0 || fetchOffset.value >= highWatermark.value || segments.isEmpty()) {
            return LogReadResult(
                recordsBytes = EmptyBytes,
                highWatermark = highWatermark,
                logStartOffset = logStartOffset,
            )
        }

        val startSegmentIdx = findStartSegmentIndex(segments, fetchOffset.value)
        val matchingBytes = withContext(ioDispatcher) {
            val output = BinaryWriter(initialCapacity = maxBytes.coerceAtMost(65_536))
            for (idx in startSegmentIdx until segments.size) {
                val segment = segments[idx]
                if (segment.baseOffset >= highWatermark.value) break
                if (!Files.isRegularFile(segment.logFile)) break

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
                    highWatermark = highWatermark.value,
                    maxBytes = maxBytes,
                    output = output,
                )
                if (outcome == SegmentReadOutcome.STOPPED_AT_BUDGET_OR_HW) {
                    break
                }
            }
            output.toByteArray()
        }

        metrics?.recordStorageRead(matchingBytes.size)

        return LogReadResult(
            recordsBytes = matchingBytes,
            highWatermark = highWatermark,
            logStartOffset = logStartOffset,
        )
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

                    decodedBatch.records.forEachIndexed { recordIdx, record ->
                        val recordOffset = decodedBatch.baseOffset + recordIdx.toLong()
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

    private fun createNewSegmentOnDisk(partitionDir: Path, baseOffset: Long): LogSegment {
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

    private class LogSegment(
        val baseOffset: Long,
        val logFile: Path,
        val offsetIndexFile: Path,
        val timeIndexFile: Path,
        @Volatile var sizeBytes: Long,
        var bytesSinceLastIndexEntry: Int,
        @Volatile var maxTimestampSoFar: Long,
        val offsetIndex: OffsetIndex,
        val timeIndex: TimeIndex,
    )

    private class PartitionState {
        val mutex = Mutex()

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
        private val EmptyBytes = ByteArray(0)
    }
}
