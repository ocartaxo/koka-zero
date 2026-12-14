package br.com.ocartaxo.kokazero.metadata

import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.Crc32c
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import kotlin.streams.asSequence

/**
 * Decoded in-memory representation of a compacted `__cluster_metadata-0` `.checkpoint` snapshot.
 */
data class PersistedMetadataSnapshot(
    val lastIncludedIndex: Long,
    val lastIncludedTerm: Long,
    val records: List<MetadataRecord>,
)

/**
 * Metadata and raw wire payload of an on-disk `.checkpoint` snapshot file.
 */
data class LoadedMetadataSnapshot(
    val file: Path,
    val snapshot: PersistedMetadataSnapshot,
    val rawCheckpointBytes: ByteArray,
)

class CorruptMetadataSnapshotException(message: String) : MetadataException(message)

/**
 * Atomic writer/reader for compacted KRaft metadata snapshots
 * (`<log-dir>/__cluster_metadata-0/<20-digit-index>-<10-digit-term>.checkpoint`) protected by Castagnoli `CRC32C`.
 */
class MetadataSnapshotStore(
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
) {

    suspend fun writeSnapshot(
        metadataPartitionDir: Path,
        lastIncludedIndex: Long,
        lastIncludedTerm: Long,
        records: List<MetadataRecord>,
    ): LoadedMetadataSnapshot {
        require(lastIncludedIndex >= 0L) { "Snapshot lastIncludedIndex must be >= 0, got: $lastIncludedIndex" }
        require(lastIncludedTerm >= 0L) { "Snapshot lastIncludedTerm must be >= 0, got: $lastIncludedTerm" }

        val persisted = PersistedMetadataSnapshot(
            lastIncludedIndex = lastIncludedIndex,
            lastIncludedTerm = lastIncludedTerm,
            records = records,
        )
        val encodedBytes = encodeCheckpointBytes(persisted)
        val targetFileName = checkpointFileName(lastIncludedIndex, lastIncludedTerm)

        return withContext(ioDispatcher) {
            Files.createDirectories(metadataPartitionDir)
            val targetFile = metadataPartitionDir.resolve(targetFileName).normalize()
            val tmpFile = metadataPartitionDir.resolve("$targetFileName$TMP_SUFFIX").normalize()

            FileChannel.open(
                tmpFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING,
            ).use { channel ->
                val buffer = ByteBuffer.wrap(encodedBytes)
                while (buffer.hasRemaining()) {
                    channel.write(buffer)
                }
                channel.force(true)
            }

            atomicReplace(tmpFile, targetFile)
            pruneOlderSnapshots(metadataPartitionDir, keepFile = targetFile)

            LoadedMetadataSnapshot(
                file = targetFile,
                snapshot = persisted,
                rawCheckpointBytes = encodedBytes,
            )
        }
    }

    suspend fun installRawCheckpoint(
        metadataPartitionDir: Path,
        rawCheckpointBytes: ByteArray,
    ): LoadedMetadataSnapshot {
        val decoded = decodeCheckpointBytes(rawCheckpointBytes)
        val targetFileName = checkpointFileName(decoded.lastIncludedIndex, decoded.lastIncludedTerm)

        return withContext(ioDispatcher) {
            Files.createDirectories(metadataPartitionDir)
            val targetFile = metadataPartitionDir.resolve(targetFileName).normalize()
            val tmpFile = metadataPartitionDir.resolve("$targetFileName$TMP_SUFFIX").normalize()

            FileChannel.open(
                tmpFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING,
            ).use { channel ->
                val buffer = ByteBuffer.wrap(rawCheckpointBytes)
                while (buffer.hasRemaining()) {
                    channel.write(buffer)
                }
                channel.force(true)
            }

            atomicReplace(tmpFile, targetFile)
            pruneOlderSnapshots(metadataPartitionDir, keepFile = targetFile)

            LoadedMetadataSnapshot(
                file = targetFile,
                snapshot = decoded,
                rawCheckpointBytes = rawCheckpointBytes.copyOf(),
            )
        }
    }

    suspend fun loadLatestSnapshot(metadataPartitionDir: Path): LoadedMetadataSnapshot? =
        withContext(ioDispatcher) {
            if (!Files.isDirectory(metadataPartitionDir)) {
                return@withContext null
            }

            val candidates = Files.list(metadataPartitionDir).use { stream ->
                stream.asSequence()
                    .filter { Files.isRegularFile(it) }
                    .mapNotNull { path -> parseCheckpointCoordinates(path)?.let { coords -> coords to path } }
                    .sortedWith(
                        compareBy<Pair<Pair<Long, Long>, Path>> { it.first.first }
                            .thenBy { it.first.second },
                    )
                    .toList()
            }

            val latestPath = candidates.lastOrNull()?.second ?: return@withContext null
            val rawBytes = Files.readAllBytes(latestPath)
            val decoded = decodeCheckpointBytes(rawBytes)
            LoadedMetadataSnapshot(
                file = latestPath,
                snapshot = decoded,
                rawCheckpointBytes = rawBytes,
            )
        }

    companion object {
        const val CHECKPOINT_SUFFIX: String = ".checkpoint"
        private const val TMP_SUFFIX: String = ".tmp"
        private const val MAGIC_HEADER: Int = 0x4B5A5331 // "KZS1"
        private const val HEADER_PREFIX_BYTES: Int = 8 // magic(4) + crc32c(4)
        private const val MIN_CHECKPOINT_BYTES: Int = 28 // magic(4) + crc(4) + index(8) + term(8) + count(4)
        private const val MAX_SNAPSHOT_RECORDS: Int = 1_000_000
        private const val MAX_SINGLE_RECORD_BYTES: Int = 16 * 1024 * 1024

        fun checkpointFileName(lastIncludedIndex: Long, lastIncludedTerm: Long): String =
            "%020d-%010d%s".format(lastIncludedIndex, lastIncludedTerm, CHECKPOINT_SUFFIX)

        fun encodeCheckpointBytes(snapshot: PersistedMetadataSnapshot): ByteArray {
            val bodyBytes = BinaryWriter().apply {
                writeInt64(snapshot.lastIncludedIndex)
                writeInt64(snapshot.lastIncludedTerm)
                writeInt32(snapshot.records.size)
                for (record in snapshot.records) {
                    val encodedRecord = MetadataRecordCodec.encode(record)
                    writeInt32(encodedRecord.size)
                    writeBytes(encodedRecord)
                }
            }.toByteArray()

            val crc = Crc32c.compute(bodyBytes).toInt()
            return BinaryWriter(initialCapacity = HEADER_PREFIX_BYTES + bodyBytes.size).apply {
                writeInt32(MAGIC_HEADER)
                writeInt32(crc)
                writeBytes(bodyBytes)
            }.toByteArray()
        }

        fun decodeCheckpointBytes(rawBytes: ByteArray): PersistedMetadataSnapshot {
            if (rawBytes.size < MIN_CHECKPOINT_BYTES) {
                throw CorruptMetadataSnapshotException(
                    "Metadata snapshot too short: ${rawBytes.size} bytes (expected >= $MIN_CHECKPOINT_BYTES)",
                )
            }
            val reader = BinaryReader(rawBytes)
            val magic = reader.readInt32()
            if (magic != MAGIC_HEADER) {
                throw CorruptMetadataSnapshotException(
                    "Invalid metadata snapshot magic header: 0x${magic.toUInt().toString(16)}",
                )
            }
            val expectedCrc = reader.readInt32().toUInt()
            val actualCrc = Crc32c.compute(
                bytes = rawBytes,
                offset = HEADER_PREFIX_BYTES,
                length = rawBytes.size - HEADER_PREFIX_BYTES,
            )
            if (expectedCrc != actualCrc) {
                throw CorruptMetadataSnapshotException(
                    "Metadata snapshot CRC32C mismatch: expected=0x${expectedCrc.toString(16)}, actual=0x${actualCrc.toString(16)}",
                )
            }

            val lastIncludedIndex = reader.readInt64()
            val lastIncludedTerm = reader.readInt64()
            if (lastIncludedIndex < 0L || lastIncludedTerm < 0L) {
                throw CorruptMetadataSnapshotException(
                    "Negative metadata snapshot coordinates: index=$lastIncludedIndex, term=$lastIncludedTerm",
                )
            }

            val count = reader.readInt32()
            if (count < 0 || count > MAX_SNAPSHOT_RECORDS) {
                throw CorruptMetadataSnapshotException("Invalid snapshot record count: $count")
            }

            val records = ArrayList<MetadataRecord>(count)
            repeat(count) {
                if (reader.remaining < 4) {
                    throw CorruptMetadataSnapshotException("Truncated record length in metadata snapshot")
                }
                val recordLen = reader.readInt32()
                if (recordLen <= 0 || recordLen > MAX_SINGLE_RECORD_BYTES || recordLen > reader.remaining) {
                    throw CorruptMetadataSnapshotException("Invalid record length $recordLen in metadata snapshot")
                }
                val recordBytes = reader.readBytes(recordLen)
                records.add(MetadataRecordCodec.decode(recordBytes))
            }
            return PersistedMetadataSnapshot(
                lastIncludedIndex = lastIncludedIndex,
                lastIncludedTerm = lastIncludedTerm,
                records = records,
            )
        }

        private fun parseCheckpointCoordinates(path: Path): Pair<Long, Long>? {
            val fileName = path.fileName.toString()
            if (!fileName.endsWith(CHECKPOINT_SUFFIX)) return null
            val stem = fileName.removeSuffix(CHECKPOINT_SUFFIX)
            val dashIdx = stem.indexOf('-')
            if (dashIdx <= 0 || dashIdx >= stem.lastIndex) return null
            val index = stem.substring(0, dashIdx).toLongOrNull() ?: return null
            val term = stem.substring(dashIdx + 1).toLongOrNull() ?: return null
            return if (index >= 0L && term >= 0L) index to term else null
        }

        private fun atomicReplace(source: Path, target: Path) {
            try {
                Files.move(
                    source,
                    target,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING,
                )
            } catch (_: AtomicMoveNotSupportedException) {
                Files.move(source, target, StandardCopyOption.REPLACE_EXISTING)
            }
        }

        private fun pruneOlderSnapshots(dir: Path, keepFile: Path) {
            Files.list(dir).use { stream ->
                stream.asSequence()
                    .filter { Files.isRegularFile(it) }
                    .filter { it.fileName.toString().endsWith(CHECKPOINT_SUFFIX) }
                    .filter { it.normalize() != keepFile.normalize() }
                    .forEach { oldFile -> runCatching { Files.deleteIfExists(oldFile) } }
            }
        }
    }
}
