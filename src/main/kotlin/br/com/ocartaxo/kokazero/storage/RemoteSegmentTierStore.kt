package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.Crc32c
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.time.Clock
import java.util.concurrent.atomic.AtomicLong
import java.util.zip.CRC32C

class CorruptRemoteSegmentException(
    message: String,
    cause: Throwable? = null,
) : CorruptRecordBatchException(message, cause)

class RemoteSegmentUnavailableException(
    message: String,
    cause: Throwable? = null,
) : StorageException(message, cause)

/**
 * Full descriptor of a closed segment offloaded to a [RemoteSegmentTierStore].
 */
data class RemoteSegmentDescriptor(
    val topicPartition: TopicPartition,
    val baseOffset: Long,
    val nextOffset: Long,
    val logSizeBytes: Long,
    val maxTimestamp: Long,
    val payloadCrc32c: Int,
    val remoteObjectKey: String,
    val uploadedAtMs: Long,
)

/**
 * On-disk `<20-digit-baseOffset>.s3` marker persisted atomically when a closed `.log` segment
 * is offloaded and removed from local disk.
 */
data class RemoteSegmentMarker(
    val baseOffset: Long,
    val nextOffset: Long,
    val logSizeBytes: Long,
    val maxTimestamp: Long,
    val payloadCrc32c: Int,
    val uploadedAtMs: Long,
    val remoteObjectKey: String,
) {
    fun toDescriptor(topicPartition: TopicPartition): RemoteSegmentDescriptor = RemoteSegmentDescriptor(
        topicPartition = topicPartition,
        baseOffset = baseOffset,
        nextOffset = nextOffset,
        logSizeBytes = logSizeBytes,
        maxTimestamp = maxTimestamp,
        payloadCrc32c = payloadCrc32c,
        remoteObjectKey = remoteObjectKey,
        uploadedAtMs = uploadedAtMs,
    )
}

/**
 * Atomic binary codec & persistence helper for `<20-digit-baseOffset>.s3` markers
 * (`magic = "KZS3"`, Castagnoli `CRC32C`, `.tmp` + `fsync` + `ATOMIC_MOVE`).
 */
object RemoteSegmentMarkerStore {
    const val MAGIC_KZS3: Int = 0x4B5A5333 // "KZS3"
    const val FORMAT_VERSION: Short = 1

    private const val HEADER_PREFIX_BYTES: Int = 8 // magic(4) + crc32c(4)
    private const val MIN_MARKER_BYTES: Int = HEADER_PREFIX_BYTES + 2 + 8 + 8 + 8 + 8 + 4 + 8 + 4
    private const val MAX_KEY_LENGTH: Int = 4_096

    fun writeAtomically(markerFile: Path, marker: RemoteSegmentMarker) {
        val encoded = encode(marker)
        val tmpFile = markerFile.resolveSibling("${markerFile.fileName}.tmp")
        try {
            FileChannel.open(
                tmpFile,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING,
            ).use { channel ->
                val buf = ByteBuffer.wrap(encoded)
                while (buf.hasRemaining()) {
                    channel.write(buf)
                }
                channel.force(true)
            }
            moveAtomicallyWithFallback(tmpFile, markerFile)
        } catch (t: Throwable) {
            runCatching { Files.deleteIfExists(tmpFile) }
            throw t
        }
    }

    fun readAndValidateOrNull(markerFile: Path): RemoteSegmentMarker? {
        if (!Files.isRegularFile(markerFile)) return null
        val raw = runCatching { Files.readAllBytes(markerFile) }.getOrNull() ?: return null
        return runCatching { decodeOrNull(raw) }.getOrNull()
    }

    fun encode(marker: RemoteSegmentMarker): ByteArray {
        val keyBytes = marker.remoteObjectKey.toByteArray(Charsets.UTF_8)
        require(keyBytes.isNotEmpty() && keyBytes.size <= MAX_KEY_LENGTH) {
            "remoteObjectKey UTF-8 length must be in 1..$MAX_KEY_LENGTH, got: ${keyBytes.size}"
        }
        val bodyBytes = BinaryWriter(initialCapacity = 52 + keyBytes.size).apply {
            writeInt16(FORMAT_VERSION)
            writeInt64(marker.baseOffset)
            writeInt64(marker.nextOffset)
            writeInt64(marker.logSizeBytes)
            writeInt64(marker.maxTimestamp)
            writeInt32(marker.payloadCrc32c)
            writeInt64(marker.uploadedAtMs)
            writeInt32(keyBytes.size)
            writeBytes(keyBytes)
        }.toByteArray()

        val crc = Crc32c.computeInt(bodyBytes)
        return BinaryWriter(initialCapacity = HEADER_PREFIX_BYTES + bodyBytes.size).apply {
            writeInt32(MAGIC_KZS3)
            writeInt32(crc)
            writeBytes(bodyBytes)
        }.toByteArray()
    }

    fun decodeOrNull(rawBytes: ByteArray): RemoteSegmentMarker? {
        if (rawBytes.size < MIN_MARKER_BYTES) return null
        val reader = BinaryReader(rawBytes)
        if (reader.readInt32() != MAGIC_KZS3) return null
        val expectedCrc = reader.readInt32()
        if (!Crc32c.verify(rawBytes, offset = HEADER_PREFIX_BYTES, length = rawBytes.size - HEADER_PREFIX_BYTES, expectedCrc = expectedCrc)) {
            return null
        }

        val version = reader.readInt16()
        if (version != FORMAT_VERSION) return null

        val baseOffset = reader.readInt64()
        val nextOffset = reader.readInt64()
        val logSizeBytes = reader.readInt64()
        val maxTimestamp = reader.readInt64()
        val payloadCrc32c = reader.readInt32()
        val uploadedAtMs = reader.readInt64()
        val keyLen = reader.readInt32()

        if (
            baseOffset < 0L ||
            nextOffset < baseOffset ||
            logSizeBytes < 0L ||
            keyLen <= 0 ||
            keyLen > MAX_KEY_LENGTH ||
            reader.remaining != keyLen
        ) {
            return null
        }

        val key = reader.readBytes(keyLen).toString(Charsets.UTF_8)
        return RemoteSegmentMarker(
            baseOffset = baseOffset,
            nextOffset = nextOffset,
            logSizeBytes = logSizeBytes,
            maxTimestamp = maxTimestamp,
            payloadCrc32c = payloadCrc32c,
            uploadedAtMs = uploadedAtMs,
            remoteObjectKey = key,
        )
    }
}

/**
 * Tiered Storage backend contract (KIP-405 style) for offloading immutable closed `.log` segments
 * without re-compression and hydrating them on demand with end-to-end `CRC32C` verification.
 */
interface RemoteSegmentTierStore {
    suspend fun uploadSegment(
        topicPartition: TopicPartition,
        baseOffset: Long,
        localLogFile: Path,
        nextOffset: Long,
        maxTimestamp: Long,
    ): RemoteSegmentDescriptor

    suspend fun downloadSegment(
        descriptor: RemoteSegmentDescriptor,
        targetTempFile: Path,
    ): Long

    suspend fun exists(descriptor: RemoteSegmentDescriptor): Boolean

    suspend fun deleteSegment(descriptor: RemoteSegmentDescriptor): Boolean
}

/**
 * Deterministic local-directory implementation of [RemoteSegmentTierStore] preserving raw `.log` bytes
 * with streaming `CRC32C` validation and atomic file placement.
 */
class LocalRemoteSegmentTierStore(
    rootDir: Path,
    private val clock: Clock = Clock.systemUTC(),
) : RemoteSegmentTierStore {

    private val baseRootDir: Path = rootDir.toAbsolutePath().normalize()
    private val uploads = AtomicLong(0L)
    private val downloads = AtomicLong(0L)
    private val deletes = AtomicLong(0L)

    fun uploadCount(): Long = uploads.get()

    fun downloadCount(): Long = downloads.get()

    fun deleteCount(): Long = deletes.get()

    override suspend fun uploadSegment(
        topicPartition: TopicPartition,
        baseOffset: Long,
        localLogFile: Path,
        nextOffset: Long,
        maxTimestamp: Long,
    ): RemoteSegmentDescriptor {
        TopicValidator.validateTopicName(topicPartition.topic)
        TopicValidator.validatePartitionId(topicPartition.partition)
        require(baseOffset >= 0L) { "baseOffset must be >= 0, got: $baseOffset" }

        val objectKey = "${topicPartition.topic.value}-${topicPartition.partition.value}/${SegmentFileNames.logFileName(baseOffset)}"
        val targetPath = resolveObjectPath(objectKey)
        Files.createDirectories(targetPath.parent)
        val tmpPath = targetPath.resolveSibling("${targetPath.fileName}.tmp")

        val (bytesWritten, crc32c) = try {
            streamCopyWithCrc32c(source = localLogFile, target = tmpPath, flush = true)
        } catch (t: Throwable) {
            runCatching { Files.deleteIfExists(tmpPath) }
            throw t
        }
        moveAtomicallyWithFallback(tmpPath, targetPath)
        uploads.incrementAndGet()

        return RemoteSegmentDescriptor(
            topicPartition = topicPartition,
            baseOffset = baseOffset,
            nextOffset = nextOffset,
            logSizeBytes = bytesWritten,
            maxTimestamp = maxTimestamp,
            payloadCrc32c = crc32c,
            remoteObjectKey = objectKey,
            uploadedAtMs = clock.millis(),
        )
    }

    override suspend fun downloadSegment(
        descriptor: RemoteSegmentDescriptor,
        targetTempFile: Path,
    ): Long {
        val sourcePath = resolveObjectPath(descriptor.remoteObjectKey)
        if (!Files.isRegularFile(sourcePath)) {
            throw RemoteSegmentUnavailableException(
                "Remote segment object '${descriptor.remoteObjectKey}' not found in tier store",
            )
        }

        val (bytesRead, actualCrc32c) = try {
            streamCopyWithCrc32c(source = sourcePath, target = targetTempFile, flush = false)
        } catch (t: Throwable) {
            runCatching { Files.deleteIfExists(targetTempFile) }
            throw t
        }

        if (bytesRead != descriptor.logSizeBytes) {
            runCatching { Files.deleteIfExists(targetTempFile) }
            throw CorruptRemoteSegmentException(
                "Remote segment '${descriptor.remoteObjectKey}' size mismatch: " +
                    "expected=${descriptor.logSizeBytes}B, actual=${bytesRead}B",
            )
        }
        if (actualCrc32c != descriptor.payloadCrc32c) {
            runCatching { Files.deleteIfExists(targetTempFile) }
            throw CorruptRemoteSegmentException(
                "Remote segment '${descriptor.remoteObjectKey}' CRC32C mismatch: " +
                    "expected=0x${descriptor.payloadCrc32c.toUInt().toString(16)}, " +
                    "actual=0x${actualCrc32c.toUInt().toString(16)}",
            )
        }

        downloads.incrementAndGet()
        return bytesRead
    }

    override suspend fun exists(descriptor: RemoteSegmentDescriptor): Boolean =
        Files.isRegularFile(resolveObjectPath(descriptor.remoteObjectKey))

    override suspend fun deleteSegment(descriptor: RemoteSegmentDescriptor): Boolean {
        val targetPath = resolveObjectPath(descriptor.remoteObjectKey)
        val deleted = Files.deleteIfExists(targetPath)
        if (deleted) {
            deletes.incrementAndGet()
        }
        return deleted
    }

    internal fun resolveObjectPath(remoteObjectKey: String): Path {
        require(remoteObjectKey.isNotBlank() && !remoteObjectKey.startsWith("/")) {
            "Invalid remoteObjectKey: '$remoteObjectKey'"
        }
        val resolved = baseRootDir.resolve(remoteObjectKey).normalize()
        if (!resolved.startsWith(baseRootDir) || resolved == baseRootDir) {
            throw InvalidTopicPartitionException(
                "Remote segment key escapes tier store root: $remoteObjectKey",
            )
        }
        return resolved
    }

    private fun streamCopyWithCrc32c(
        source: Path,
        target: Path,
        flush: Boolean,
    ): Pair<Long, Int> {
        val crc = CRC32C()
        var totalBytes = 0L
        val buffer = ByteArray(STREAM_BUFFER_BYTES)
        val byteBuf = ByteBuffer.wrap(buffer)

        FileChannel.open(source, StandardOpenOption.READ).use { srcChannel ->
            FileChannel.open(
                target,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING,
            ).use { dstChannel ->
                while (true) {
                    byteBuf.clear()
                    val read = srcChannel.read(byteBuf)
                    if (read <= 0) break
                    crc.update(buffer, 0, read)
                    byteBuf.flip()
                    while (byteBuf.hasRemaining()) {
                        dstChannel.write(byteBuf)
                    }
                    totalBytes += read.toLong()
                }
                if (flush) {
                    dstChannel.force(true)
                }
            }
        }
        return totalBytes to crc.value.toInt()
    }

    companion object {
        private const val STREAM_BUFFER_BYTES: Int = 64 * 1024
    }
}

internal fun computeFileCrc32c(file: Path): Pair<Long, Int> {
    val crc = CRC32C()
    var totalBytes = 0L
    val buffer = ByteArray(64 * 1024)
    val byteBuf = ByteBuffer.wrap(buffer)
    FileChannel.open(file, StandardOpenOption.READ).use { ch ->
        while (true) {
            byteBuf.clear()
            val read = ch.read(byteBuf)
            if (read <= 0) break
            crc.update(buffer, 0, read)
            totalBytes += read.toLong()
        }
    }
    return totalBytes to crc.value.toInt()
}
