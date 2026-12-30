package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.protocol.Crc32c
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.util.Locale

/**
 * Canonical naming conventions for Kafka partition segment files (`<20-digit-baseOffset>.{log,index,timeindex,sum}`).
 */
object SegmentFileNames {
    const val BASE_OFFSET_DIGITS: Int = 20
    const val LOG_EXTENSION: String = ".log"
    const val OFFSET_INDEX_EXTENSION: String = ".index"
    const val TIME_INDEX_EXTENSION: String = ".timeindex"
    const val SUMMARY_EXTENSION: String = ".sum"
    const val REMOTE_TIER_EXTENSION: String = ".s3"

    fun formatBaseOffset(baseOffset: Long): String {
        require(baseOffset >= 0L) { "Segment baseOffset must be non-negative, got: $baseOffset" }
        return "%020d".format(Locale.ROOT, baseOffset)
    }

    fun logFileName(baseOffset: Long): String = "${formatBaseOffset(baseOffset)}$LOG_EXTENSION"

    fun offsetIndexFileName(baseOffset: Long): String = "${formatBaseOffset(baseOffset)}$OFFSET_INDEX_EXTENSION"

    fun timeIndexFileName(baseOffset: Long): String = "${formatBaseOffset(baseOffset)}$TIME_INDEX_EXTENSION"

    fun summaryFileName(baseOffset: Long): String = "${formatBaseOffset(baseOffset)}$SUMMARY_EXTENSION"

    fun remoteMarkerFileName(baseOffset: Long): String = "${formatBaseOffset(baseOffset)}$REMOTE_TIER_EXTENSION"

    fun parseBaseOffsetFromLogFileName(fileName: String): Long? =
        parseBaseOffsetWithExtension(fileName, LOG_EXTENSION)

    fun parseBaseOffsetFromRemoteMarkerFileName(fileName: String): Long? =
        parseBaseOffsetWithExtension(fileName, REMOTE_TIER_EXTENSION)

    private fun parseBaseOffsetWithExtension(fileName: String, extension: String): Long? {
        if (fileName.length != BASE_OFFSET_DIGITS + extension.length) return null
        if (!fileName.endsWith(extension)) return null
        val prefix = fileName.substring(0, BASE_OFFSET_DIGITS)
        if (!prefix.all { it in '0'..'9' }) return null
        return prefix.toLongOrNull()
    }
}

/**
 * 8-byte sparse `.index` entry mapping a segment-relative offset (`INT32`) to a byte position in `.log` (`INT32`).
 */
data class OffsetIndexEntry(
    val relativeOffset: Int,
    val physicalPosition: Int,
) {
    init {
        require(relativeOffset >= 0) { "relativeOffset must be non-negative, got: $relativeOffset" }
        require(physicalPosition >= 0) { "physicalPosition must be non-negative, got: $physicalPosition" }
    }
}

/**
 * 12-byte sparse `.timeindex` entry mapping a monotonic max timestamp (`INT64`) to a segment-relative offset (`INT32`).
 */
data class TimeIndexEntry(
    val timestamp: Long,
    val relativeOffset: Int,
) {
    init {
        require(relativeOffset >= 0) { "relativeOffset must be non-negative, got: $relativeOffset" }
    }
}

internal data class ValidatedOffsetIndex(
    val entries: List<OffsetIndexEntry>,
    val crc32c: Int,
)

internal data class ValidatedTimeIndex(
    val entries: List<TimeIndexEntry>,
    val crc32c: Int,
)

/**
 * Lock-free reader / single-writer sparse offset index (`.index`) with $O(\log N)$ binary search.
 */
class OffsetIndex(
    initialEntries: List<OffsetIndexEntry> = emptyList(),
) {
    @Volatile
    private var entriesSnapshot: List<OffsetIndexEntry> = initialEntries.toList()

    val size: Int
        get() = entriesSnapshot.size

    fun entries(): List<OffsetIndexEntry> = entriesSnapshot

    /**
     * Performs an $O(\log N)$ binary search for the largest indexed entry whose absolute offset
     * (`segmentBaseOffset + relativeOffset`) is `<= targetOffset`.
     *
     * Returns `null` if the index is empty or [targetOffset] precedes the first sparse entry
     * (meaning callers should begin scanning `.log` at byte position `0`).
     */
    fun lookup(segmentBaseOffset: Long, targetOffset: Long): OffsetIndexEntry? =
        lookupFloor(segmentBaseOffset, targetOffset)

    /**
     * Performs an $O(\log N)$ binary search for the largest indexed entry whose absolute offset
     * (`segmentBaseOffset + relativeOffset`) is `<= targetOffset`.
     *
     * Returns `null` if the index is empty or [targetOffset] precedes the first sparse entry
     * (meaning callers should begin scanning `.log` at byte position `0`).
     */
    fun lookupFloor(segmentBaseOffset: Long, targetOffset: Long): OffsetIndexEntry? {
        if (targetOffset < segmentBaseOffset) return null
        val list = entriesSnapshot
        if (list.isEmpty()) return null

        var low = 0
        var high = list.lastIndex
        var best: OffsetIndexEntry? = null

        while (low <= high) {
            val mid = (low + high) ushr 1
            val candidate = list[mid]
            val candidateOffset = segmentBaseOffset + candidate.relativeOffset.toLong()
            if (candidateOffset <= targetOffset) {
                best = candidate
                low = mid + 1
            } else {
                high = mid - 1
            }
        }
        return best
    }

    internal fun appendInMemory(entry: OffsetIndexEntry) {
        val current = entriesSnapshot
        val last = current.lastOrNull()
        if (last != null) {
            require(entry.relativeOffset > last.relativeOffset) {
                "OffsetIndex relativeOffset must be strictly increasing (${entry.relativeOffset} <= ${last.relativeOffset})"
            }
            require(entry.physicalPosition > last.physicalPosition) {
                "OffsetIndex physicalPosition must be strictly increasing (${entry.physicalPosition} <= ${last.physicalPosition})"
            }
        }
        val updated = ArrayList<OffsetIndexEntry>(current.size + 1)
        updated.addAll(current)
        updated.add(entry)
        entriesSnapshot = updated
    }

    companion object {
        const val ENTRY_SIZE_BYTES: Int = 8

        internal fun appendEntryToDisk(indexFile: Path, entry: OffsetIndexEntry, flush: Boolean) {
            appendEntriesToDisk(indexFile, listOf(entry), flush)
        }

        internal fun appendEntriesToDisk(indexFile: Path, entries: List<OffsetIndexEntry>, flush: Boolean) {
            if (entries.isEmpty()) return
            FileChannel.open(
                indexFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND,
            ).use { channel ->
                val buf = ByteBuffer.allocate(entries.size * ENTRY_SIZE_BYTES)
                for (entry in entries) {
                    buf.putInt(entry.relativeOffset)
                    buf.putInt(entry.physicalPosition)
                }
                buf.flip()
                while (buf.hasRemaining()) {
                    channel.write(buf)
                }
                if (flush) {
                    channel.force(false)
                }
            }
        }

        internal fun writeAllEntriesToDisk(indexFile: Path, entries: List<OffsetIndexEntry>, flush: Boolean) {
            val tmpFile = indexFile.resolveSibling("${indexFile.fileName}.tmp")
            FileChannel.open(
                tmpFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING,
            ).use { channel ->
                if (entries.isNotEmpty()) {
                    val buf = ByteBuffer.allocate(entries.size * ENTRY_SIZE_BYTES)
                    for (entry in entries) {
                        buf.putInt(entry.relativeOffset)
                        buf.putInt(entry.physicalPosition)
                    }
                    buf.flip()
                    while (buf.hasRemaining()) {
                        channel.write(buf)
                    }
                }
                if (flush) {
                    channel.force(false)
                }
            }
            moveAtomicallyWithFallback(tmpFile, indexFile)
        }

        internal fun computeEntriesCrc32c(entries: List<OffsetIndexEntry>): Int {
            if (entries.isEmpty()) return Crc32c.computeInt(EmptyIndexBytes)
            val buf = ByteBuffer.allocate(entries.size * ENTRY_SIZE_BYTES)
            for (entry in entries) {
                buf.putInt(entry.relativeOffset)
                buf.putInt(entry.physicalPosition)
            }
            return Crc32c.computeInt(buf.array())
        }

        /**
         * Reads and validates all 8-byte entries from [indexFile].
         * Returns `null` if the file is missing, truncated (not a multiple of 8 bytes), or structurally invalid.
         */
        internal fun readAndValidateFromDisk(indexFile: Path, logSizeBytes: Long): List<OffsetIndexEntry>? =
            readValidatedWithCrcFromDisk(indexFile, logSizeBytes)?.entries

        internal fun readValidatedWithCrcFromDisk(indexFile: Path, logSizeBytes: Long): ValidatedOffsetIndex? {
            if (!Files.isRegularFile(indexFile)) return null
            val fileSize = Files.size(indexFile)
            if (fileSize % ENTRY_SIZE_BYTES.toLong() != 0L) return null
            if (fileSize == 0L) {
                return ValidatedOffsetIndex(
                    entries = emptyList(),
                    crc32c = Crc32c.computeInt(EmptyIndexBytes),
                )
            }
            if (fileSize > Int.MAX_VALUE.toLong()) return null

            val raw = Files.readAllBytes(indexFile)
            if (raw.size % ENTRY_SIZE_BYTES != 0) return null

            val count = raw.size / ENTRY_SIZE_BYTES
            val entries = ArrayList<OffsetIndexEntry>(count)
            val buf = ByteBuffer.wrap(raw)
            var prevRelOffset = -1
            var prevPhysPos = -1

            repeat(count) {
                val relOffset = buf.int
                val physPos = buf.int
                if (relOffset < 0 || physPos < 0 || physPos.toLong() >= logSizeBytes) {
                    return null
                }
                if (relOffset <= prevRelOffset || physPos <= prevPhysPos) {
                    return null
                }
                prevRelOffset = relOffset
                prevPhysPos = physPos
                entries.add(OffsetIndexEntry(relativeOffset = relOffset, physicalPosition = physPos))
            }
            return ValidatedOffsetIndex(
                entries = entries,
                crc32c = Crc32c.computeInt(raw),
            )
        }

        private val EmptyIndexBytes = ByteArray(0)
    }
}

/**
 * Lock-free reader / single-writer sparse timestamp index (`.timeindex`) with $O(\log N)$ binary search.
 */
class TimeIndex(
    initialEntries: List<TimeIndexEntry> = emptyList(),
) {
    @Volatile
    private var entriesSnapshot: List<TimeIndexEntry> = initialEntries.toList()

    val size: Int
        get() = entriesSnapshot.size

    fun entries(): List<TimeIndexEntry> = entriesSnapshot

    /**
     * Performs an $O(\log N)$ binary search for the largest indexed entry with `timestamp < targetTimestamp`.
     *
     * Because each entry stores the cumulative `maxTimestampSoFar` up to and including that batch,
     * any entry with `timestamp < targetTimestamp` guarantees that no batch prior to `entry.relativeOffset`
     * can contain a record with `timestamp >= targetTimestamp`.
     */
    fun lookup(targetTimestamp: Long): TimeIndexEntry? {
        val list = entriesSnapshot
        if (list.isEmpty()) return null

        var low = 0
        var high = list.lastIndex
        var best: TimeIndexEntry? = null

        while (low <= high) {
            val mid = (low + high) ushr 1
            val candidate = list[mid]
            if (candidate.timestamp < targetTimestamp) {
                best = candidate
                low = mid + 1
            } else {
                high = mid - 1
            }
        }
        return best
    }

    internal fun appendInMemory(entry: TimeIndexEntry) {
        val current = entriesSnapshot
        val last = current.lastOrNull()
        if (last != null) {
            require(entry.timestamp >= last.timestamp) {
                "TimeIndex timestamp must be non-decreasing (${entry.timestamp} < ${last.timestamp})"
            }
            require(entry.relativeOffset > last.relativeOffset) {
                "TimeIndex relativeOffset must be strictly increasing (${entry.relativeOffset} <= ${last.relativeOffset})"
            }
        }
        val updated = ArrayList<TimeIndexEntry>(current.size + 1)
        updated.addAll(current)
        updated.add(entry)
        entriesSnapshot = updated
    }

    companion object {
        const val ENTRY_SIZE_BYTES: Int = 12

        internal fun appendEntryToDisk(timeIndexFile: Path, entry: TimeIndexEntry, flush: Boolean) {
            appendEntriesToDisk(timeIndexFile, listOf(entry), flush)
        }

        internal fun appendEntriesToDisk(timeIndexFile: Path, entries: List<TimeIndexEntry>, flush: Boolean) {
            if (entries.isEmpty()) return
            FileChannel.open(
                timeIndexFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND,
            ).use { channel ->
                val buf = ByteBuffer.allocate(entries.size * ENTRY_SIZE_BYTES)
                for (entry in entries) {
                    buf.putLong(entry.timestamp)
                    buf.putInt(entry.relativeOffset)
                }
                buf.flip()
                while (buf.hasRemaining()) {
                    channel.write(buf)
                }
                if (flush) {
                    channel.force(false)
                }
            }
        }

        internal fun writeAllEntriesToDisk(timeIndexFile: Path, entries: List<TimeIndexEntry>, flush: Boolean) {
            val tmpFile = timeIndexFile.resolveSibling("${timeIndexFile.fileName}.tmp")
            FileChannel.open(
                tmpFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING,
            ).use { channel ->
                if (entries.isNotEmpty()) {
                    val buf = ByteBuffer.allocate(entries.size * ENTRY_SIZE_BYTES)
                    for (entry in entries) {
                        buf.putLong(entry.timestamp)
                        buf.putInt(entry.relativeOffset)
                    }
                    buf.flip()
                    while (buf.hasRemaining()) {
                        channel.write(buf)
                    }
                }
                if (flush) {
                    channel.force(false)
                }
            }
            moveAtomicallyWithFallback(tmpFile, timeIndexFile)
        }

        internal fun computeEntriesCrc32c(entries: List<TimeIndexEntry>): Int {
            if (entries.isEmpty()) return Crc32c.computeInt(EmptyTimeBytes)
            val buf = ByteBuffer.allocate(entries.size * ENTRY_SIZE_BYTES)
            for (entry in entries) {
                buf.putLong(entry.timestamp)
                buf.putInt(entry.relativeOffset)
            }
            return Crc32c.computeInt(buf.array())
        }

        /**
         * Reads and validates all 12-byte entries from [timeIndexFile].
         * Returns `null` if the file is missing, truncated (not a multiple of 12 bytes), or non-monotonic.
         */
        internal fun readAndValidateFromDisk(timeIndexFile: Path): List<TimeIndexEntry>? =
            readValidatedWithCrcFromDisk(timeIndexFile)?.entries

        internal fun readValidatedWithCrcFromDisk(timeIndexFile: Path): ValidatedTimeIndex? {
            if (!Files.isRegularFile(timeIndexFile)) return null
            val fileSize = Files.size(timeIndexFile)
            if (fileSize % ENTRY_SIZE_BYTES.toLong() != 0L) return null
            if (fileSize == 0L) {
                return ValidatedTimeIndex(
                    entries = emptyList(),
                    crc32c = Crc32c.computeInt(EmptyTimeBytes),
                )
            }
            if (fileSize > Int.MAX_VALUE.toLong()) return null

            val raw = Files.readAllBytes(timeIndexFile)
            if (raw.size % ENTRY_SIZE_BYTES != 0) return null

            val count = raw.size / ENTRY_SIZE_BYTES
            val entries = ArrayList<TimeIndexEntry>(count)
            val buf = ByteBuffer.wrap(raw)
            var prevTimestamp = Long.MIN_VALUE
            var prevRelOffset = -1

            repeat(count) {
                val ts = buf.long
                val relOffset = buf.int
                if (relOffset < 0) return null
                if (ts < prevTimestamp || relOffset <= prevRelOffset) {
                    return null
                }
                prevTimestamp = ts
                prevRelOffset = relOffset
                entries.add(TimeIndexEntry(timestamp = ts, relativeOffset = relOffset))
            }
            return ValidatedTimeIndex(
                entries = entries,
                crc32c = Crc32c.computeInt(raw),
            )
        }

        private val EmptyTimeBytes = ByteArray(0)
    }
}

internal fun moveAtomicallyWithFallback(source: Path, target: Path) {
    try {
        Files.move(source, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
    } catch (_: AtomicMoveNotSupportedException) {
        Files.move(source, target, StandardCopyOption.REPLACE_EXISTING)
    }
}
