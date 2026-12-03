package br.com.ocartaxo.kokazero.storage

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

private val logger = KotlinLogging.logger {}

/**
 * Asynchronous append-only storage engine persisting native Kafka `RecordBatch` v2 segments on disk.
 *
 * Concurrency & safety guarantees:
 * - Fine-grained non-blocking [Mutex] per `(topicName, partitionIndex)` avoids global write contention.
 * - All blocking filesystem operations are isolated inside `withContext(ioDispatcher)`.
 * - Strict path normalization and containment checks prevent directory traversal outside [logDir].
 * - Configurable durability via [flushOnProduce] (`FileChannel.force(false)` vs. OS page cache).
 */
class PartitionLogStore(
    logDir: Path,
    private val flushOnProduce: Boolean = false,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val metrics: BrokerMetrics? = null,
) {
    private val baseLogDir: Path = logDir.toAbsolutePath().normalize()
    private val partitionStates = ConcurrentHashMap<TopicPartition, PartitionState>()

    suspend fun append(
        topic: TopicName,
        partition: PartitionId,
        rawRecordsBytes: ByteArray,
    ): AppendResult {
        val paths = resolvePartitionPaths(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }

        return state.mutex.withLock {
            val currentOffset = ensureRecoveredNextOffsetLocked(state, paths)
            val prepared = RecordBatchCodec.prepareBatchesForAppend(
                rawBytes = rawRecordsBytes,
                startingOffset = currentOffset,
            )

            withContext(ioDispatcher) {
                Files.createDirectories(paths.partitionDir)
                FileChannel.open(
                    paths.segmentFile,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE,
                    StandardOpenOption.APPEND,
                ).use { channel ->
                    val buffer = ByteBuffer.wrap(prepared.bytes)
                    while (buffer.hasRemaining()) {
                        channel.write(buffer)
                    }
                    if (flushOnProduce) {
                        channel.force(false)
                    }
                }
            }

            state.recoveredNextOffset = prepared.nextOffset
            metrics?.recordStorageWrite(prepared.bytes.size)
            logger.debug {
                "Appended ${prepared.bytes.size} bytes to ${topic.value}-${partition.value} " +
                    "(baseOffset=${prepared.baseOffset}, nextOffset=${prepared.nextOffset}, fsync=$flushOnProduce)"
            }

            AppendResult(
                baseOffset = LogOffset(prepared.baseOffset),
                nextOffset = LogOffset(prepared.nextOffset),
            )
        }
    }

    suspend fun nextOffset(topic: TopicName, partition: PartitionId): LogOffset {
        val paths = resolvePartitionPaths(topic, partition)
        val state = partitionStates.computeIfAbsent(TopicPartition(topic, partition)) { PartitionState() }

        state.recoveredNextOffset?.let { return LogOffset(it) }

        return state.mutex.withLock {
            LogOffset(ensureRecoveredNextOffsetLocked(state, paths))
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

        val paths = resolvePartitionPaths(topic, partition)
        val highWatermark = nextOffset(topic, partition)

        if (maxBytes == 0 || fetchOffset.value >= highWatermark.value) {
            return LogReadResult(recordsBytes = EmptyBytes, highWatermark = highWatermark)
        }

        val matchingBytes = withContext(ioDispatcher) {
            if (!Files.isRegularFile(paths.segmentFile)) {
                return@withContext EmptyBytes
            }
            readBatchesFromChannel(
                segmentFile = paths.segmentFile,
                fetchOffset = fetchOffset.value,
                highWatermark = highWatermark.value,
                maxBytes = maxBytes,
            )
        }

        metrics?.recordStorageRead(matchingBytes.size)

        return LogReadResult(
            recordsBytes = matchingBytes,
            highWatermark = highWatermark,
        )
    }

    private suspend fun ensureRecoveredNextOffsetLocked(
        state: PartitionState,
        paths: PartitionPaths,
    ): Long {
        state.recoveredNextOffset?.let { return it }

        val recovered = withContext(ioDispatcher) {
            if (!Files.isRegularFile(paths.segmentFile)) {
                0L
            } else {
                recoverLogEndOffset(paths.segmentFile)
            }
        }
        state.recoveredNextOffset = recovered
        return recovered
    }

    private fun recoverLogEndOffset(segmentFile: Path): Long {
        FileChannel.open(segmentFile, StandardOpenOption.READ).use { channel ->
            val fileSize = channel.size()
            if (fileSize == 0L) return 0L

            val headerBuf = ByteBuffer.allocate(RecordBatchCodec.HEADER_SIZE_BYTES)
            var position = 0L
            var logEndOffset = 0L

            while (position < fileSize) {
                val remainingInFile = fileSize - position
                if (remainingInFile < RecordBatchCodec.HEADER_SIZE_BYTES) {
                    throw CorruptRecordBatchException(
                        "Truncated RecordBatch header in $segmentFile at byte $position (remaining=$remainingInFile)",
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
                        "Corrupt batchLength=$batchLength in $segmentFile at byte $position (remaining=$remainingInFile)",
                    )
                }

                val magic = headerBytes[RecordBatchCodec.MAGIC_OFFSET]
                if (magic != RecordBatchCodec.MAGIC_V2) {
                    throw CorruptRecordBatchException(
                        "Unsupported RecordBatch magic=$magic in $segmentFile at byte $position",
                    )
                }

                val storedCrc = RecordBatchCodec.readInt32BigEndian(headerBytes, RecordBatchCodec.CRC_OFFSET)
                val lastOffsetDelta = RecordBatchCodec.readInt32BigEndian(
                    headerBytes,
                    RecordBatchCodec.LAST_OFFSET_DELTA_OFFSET,
                )
                if (lastOffsetDelta < 0) {
                    throw CorruptRecordBatchException(
                        "Negative lastOffsetDelta=$lastOffsetDelta in $segmentFile at byte $position",
                    )
                }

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
                        "CRC32C integrity check failed in $segmentFile at byte $position (baseOffset=$baseOffset)",
                    )
                }

                logEndOffset = maxOf(logEndOffset, baseOffset + lastOffsetDelta.toLong() + 1L)
                position += totalBatchBytes
            }

            return logEndOffset
        }
    }

    private fun readBatchesFromChannel(
        segmentFile: Path,
        fetchOffset: Long,
        highWatermark: Long,
        maxBytes: Int,
    ): ByteArray {
        FileChannel.open(segmentFile, StandardOpenOption.READ).use { channel ->
            val fileSize = channel.size()
            if (fileSize == 0L) return EmptyBytes

            val headerBuf = ByteBuffer.allocate(RecordBatchCodec.HEADER_SIZE_BYTES)
            val output = BinaryWriter(initialCapacity = maxBytes.coerceAtMost(65_536))
            var position = 0L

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
                        break
                    }
                    val batchBytes = ByteArray(totalBatchBytes)
                    readFullyAt(channel, ByteBuffer.wrap(batchBytes), position)
                    output.writeBytes(batchBytes)
                }

                position += totalBatchBytesLong
            }

            return output.toByteArray()
        }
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

    private fun resolvePartitionPaths(topic: TopicName, partition: PartitionId): PartitionPaths {
        TopicValidator.validateTopicName(topic)
        TopicValidator.validatePartitionId(partition)

        val dirName = "${topic.value}-${partition.value}"
        val partitionDir = baseLogDir.resolve(dirName).normalize()
        if (partitionDir.parent != baseLogDir || !partitionDir.startsWith(baseLogDir)) {
            throw InvalidTopicPartitionException(
                "Resolved partition path escapes base log directory: $dirName",
            )
        }

        val segmentFile = partitionDir.resolve(ACTIVE_SEGMENT_FILE_NAME).normalize()
        if (segmentFile.parent != partitionDir || !segmentFile.startsWith(partitionDir)) {
            throw InvalidTopicPartitionException(
                "Resolved segment file escapes partition directory: $segmentFile",
            )
        }

        return PartitionPaths(partitionDir = partitionDir, segmentFile = segmentFile)
    }

    private class PartitionState {
        val mutex = Mutex()

        @Volatile
        var recoveredNextOffset: Long? = null
    }

    private data class PartitionPaths(
        val partitionDir: Path,
        val segmentFile: Path,
    )

    companion object {
        const val ACTIVE_SEGMENT_FILE_NAME: String = "00000000000000000000.log"
        private val EmptyBytes = ByteArray(0)
    }
}
