package br.com.ocartaxo.kokazero.storage.compression

import br.com.ocartaxo.kokazero.storage.CorruptRecordBatchException
import com.github.luben.zstd.ZstdInputStream
import com.github.luben.zstd.ZstdOutputStream
import net.jpountz.lz4.LZ4FrameInputStream
import net.jpountz.lz4.LZ4FrameOutputStream
import org.xerial.snappy.Snappy
import org.xerial.snappy.SnappyInputStream
import org.xerial.snappy.SnappyOutputStream
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.io.OutputStream
import java.util.zip.GZIPInputStream
import java.util.zip.GZIPOutputStream

/**
 * Kafka `RecordBatch` v2 compression codec identifier encoded in `attributes & 0x07`.
 */
enum class CompressionType(val id: Int, val codecName: String) {
    NONE(id = 0, codecName = "none"),
    GZIP(id = 1, codecName = "gzip"),
    SNAPPY(id = 2, codecName = "snappy"),
    LZ4(id = 3, codecName = "lz4"),
    ZSTD(id = 4, codecName = "zstd"),
    ;

    fun applyToAttributes(baseAttributes: Short): Short =
        ((baseAttributes.toInt() and ATTRIBUTES_CLEAR_MASK) or id).toShort()

    companion object {
        const val ATTRIBUTES_MASK: Int = 0x07
        private const val ATTRIBUTES_CLEAR_MASK: Int = 0x07.inv()

        fun fromAttributes(attributes: Short): CompressionType {
            val code = attributes.toInt() and ATTRIBUTES_MASK
            return fromId(code)
                ?: throw CorruptRecordBatchException("Unsupported RecordBatch compression code=$code in attributes=$attributes")
        }

        fun fromId(id: Int): CompressionType? = when (id) {
            0 -> NONE
            1 -> GZIP
            2 -> SNAPPY
            3 -> LZ4
            4 -> ZSTD
            else -> null
        }
    }
}

/**
 * Thrown when decompressing a `RecordBatch` payload exceeds the configured safety ceiling,
 * protecting the broker from OOM / decompression bomb attacks.
 */
class DecompressionLimitExceededException(
    val codec: CompressionType,
    val limitBytes: Int,
) : CorruptRecordBatchException(
    "Decompressed ${codec.codecName} RecordBatch payload exceeds maximum allowed size ($limitBytes bytes)",
)

/**
 * Encapsulated compression/decompression contract isolating third-party native/JNI codec libraries
 * (`snappy-java`, `lz4-java`, `zstd-jni`) and JDK `GZIP` behind a uniform bounded streaming API.
 */
sealed interface BatchCompressor {
    val type: CompressionType

    fun compress(rawBytes: ByteArray, offset: Int = 0, length: Int = rawBytes.size - offset): ByteArray

    fun decompressBounded(
        compressedBytes: ByteArray,
        offset: Int = 0,
        length: Int = compressedBytes.size - offset,
        maxUncompressedBytes: Int = DEFAULT_MAX_UNCOMPRESSED_BATCH_BYTES,
    ): ByteArray

    companion object {
        const val DEFAULT_MAX_UNCOMPRESSED_BATCH_BYTES: Int = 16 * 1024 * 1024 // 16 MiB
        private const val STREAM_CHUNK_BYTES: Int = 8 * 1024

        // Xerial Snappy framing magic header used by standard Java Kafka clients: [-126, 'S', 'N', 'A', 'P', 'P', 'Y', 0]
        private val XERIAL_SNAPPY_MAGIC = byteArrayOf(
            0x82.toByte(),
            'S'.code.toByte(),
            'N'.code.toByte(),
            'A'.code.toByte(),
            'P'.code.toByte(),
            'P'.code.toByte(),
            'Y'.code.toByte(),
            0x00,
        )

        fun forType(type: CompressionType): BatchCompressor = when (type) {
            CompressionType.NONE -> NoopBatchCompressor
            CompressionType.GZIP -> GzipBatchCompressor
            CompressionType.SNAPPY -> SnappyBatchCompressor
            CompressionType.LZ4 -> Lz4BatchCompressor
            CompressionType.ZSTD -> ZstdBatchCompressor
        }

        internal fun drainBounded(
            input: InputStream,
            codec: CompressionType,
            maxUncompressedBytes: Int,
            initialCapacityHint: Int,
        ): ByteArray {
            require(maxUncompressedBytes >= 0) { "maxUncompressedBytes must be >= 0, got: $maxUncompressedBytes" }
            val sink = BoundedByteArrayOutputStream(
                codec = codec,
                maxBytes = maxUncompressedBytes,
                initialCapacity = initialCapacityHint.coerceIn(64, maxOf(64, minOf(maxUncompressedBytes, 65_536))),
            )
            val chunk = ByteArray(STREAM_CHUNK_BYTES)
            while (true) {
                val read = input.read(chunk)
                if (read < 0) break
                if (read > 0) {
                    sink.write(chunk, 0, read)
                }
            }
            return sink.toByteArray()
        }

        internal fun hasXerialHeader(bytes: ByteArray, offset: Int, length: Int): Boolean {
            if (length < XERIAL_SNAPPY_MAGIC.size) return false
            for (i in XERIAL_SNAPPY_MAGIC.indices) {
                if (bytes[offset + i] != XERIAL_SNAPPY_MAGIC[i]) return false
            }
            return true
        }
    }
}

private data object NoopBatchCompressor : BatchCompressor {
    override val type: CompressionType = CompressionType.NONE

    override fun compress(rawBytes: ByteArray, offset: Int, length: Int): ByteArray =
        rawBytes.copyOfRange(offset, offset + length)

    override fun decompressBounded(
        compressedBytes: ByteArray,
        offset: Int,
        length: Int,
        maxUncompressedBytes: Int,
    ): ByteArray {
        if (length > maxUncompressedBytes) {
            throw DecompressionLimitExceededException(type, maxUncompressedBytes)
        }
        return compressedBytes.copyOfRange(offset, offset + length)
    }
}

private data object GzipBatchCompressor : BatchCompressor {
    override val type: CompressionType = CompressionType.GZIP

    override fun compress(rawBytes: ByteArray, offset: Int, length: Int): ByteArray {
        val out = ByteArrayOutputStream(maxOf(64, length / 2))
        GZIPOutputStream(out).use { gzip ->
            gzip.write(rawBytes, offset, length)
        }
        return out.toByteArray()
    }

    override fun decompressBounded(
        compressedBytes: ByteArray,
        offset: Int,
        length: Int,
        maxUncompressedBytes: Int,
    ): ByteArray =
        try {
            GZIPInputStream(ByteArrayInputStream(compressedBytes, offset, length)).use { gzip ->
                BatchCompressor.drainBounded(
                    input = gzip,
                    codec = type,
                    maxUncompressedBytes = maxUncompressedBytes,
                    initialCapacityHint = length * 2,
                )
            }
        } catch (e: DecompressionLimitExceededException) {
            throw e
        } catch (e: Exception) {
            throw CorruptRecordBatchException("Corrupt GZIP RecordBatch payload: ${e.message}", e)
        }
}

private data object SnappyBatchCompressor : BatchCompressor {
    override val type: CompressionType = CompressionType.SNAPPY

    override fun compress(rawBytes: ByteArray, offset: Int, length: Int): ByteArray {
        val out = ByteArrayOutputStream(maxOf(64, length / 2))
        SnappyOutputStream(out).use { snappy ->
            snappy.write(rawBytes, offset, length)
        }
        return out.toByteArray()
    }

    override fun decompressBounded(
        compressedBytes: ByteArray,
        offset: Int,
        length: Int,
        maxUncompressedBytes: Int,
    ): ByteArray =
        try {
            if (BatchCompressor.hasXerialHeader(compressedBytes, offset, length)) {
                SnappyInputStream(ByteArrayInputStream(compressedBytes, offset, length)).use { snappy ->
                    BatchCompressor.drainBounded(
                        input = snappy,
                        codec = type,
                        maxUncompressedBytes = maxUncompressedBytes,
                        initialCapacityHint = length * 2,
                    )
                }
            } else {
                // Fallback for non-Java Kafka clients emitting raw unframed Snappy blocks
                val slice = if (offset == 0 && length == compressedBytes.size) {
                    compressedBytes
                } else {
                    compressedBytes.copyOfRange(offset, offset + length)
                }
                val declaredUncompressedLength = Snappy.uncompressedLength(slice)
                if (declaredUncompressedLength < 0) {
                    throw CorruptRecordBatchException("Negative Snappy uncompressed length: $declaredUncompressedLength")
                }
                if (declaredUncompressedLength > maxUncompressedBytes) {
                    throw DecompressionLimitExceededException(type, maxUncompressedBytes)
                }
                Snappy.uncompress(slice)
            }
        } catch (e: DecompressionLimitExceededException) {
            throw e
        } catch (e: CorruptRecordBatchException) {
            throw e
        } catch (e: Exception) {
            throw CorruptRecordBatchException("Corrupt SNAPPY RecordBatch payload: ${e.message}", e)
        }
}

private data object Lz4BatchCompressor : BatchCompressor {
    override val type: CompressionType = CompressionType.LZ4

    override fun compress(rawBytes: ByteArray, offset: Int, length: Int): ByteArray {
        val out = ByteArrayOutputStream(maxOf(64, length / 2))
        LZ4FrameOutputStream(
            out,
            LZ4FrameOutputStream.BLOCKSIZE.SIZE_64KB,
            -1L,
            LZ4FrameOutputStream.FLG.Bits.BLOCK_INDEPENDENCE,
        ).use { lz4 ->
            lz4.write(rawBytes, offset, length)
        }
        return out.toByteArray()
    }

    override fun decompressBounded(
        compressedBytes: ByteArray,
        offset: Int,
        length: Int,
        maxUncompressedBytes: Int,
    ): ByteArray =
        try {
            LZ4FrameInputStream(ByteArrayInputStream(compressedBytes, offset, length)).use { lz4 ->
                BatchCompressor.drainBounded(
                    input = lz4,
                    codec = type,
                    maxUncompressedBytes = maxUncompressedBytes,
                    initialCapacityHint = length * 2,
                )
            }
        } catch (e: DecompressionLimitExceededException) {
            throw e
        } catch (e: Exception) {
            throw CorruptRecordBatchException("Corrupt LZ4 RecordBatch payload: ${e.message}", e)
        }
}

private data object ZstdBatchCompressor : BatchCompressor {
    override val type: CompressionType = CompressionType.ZSTD

    override fun compress(rawBytes: ByteArray, offset: Int, length: Int): ByteArray {
        val out = ByteArrayOutputStream(maxOf(64, length / 2))
        ZstdOutputStream(out).use { zstd ->
            zstd.write(rawBytes, offset, length)
        }
        return out.toByteArray()
    }

    override fun decompressBounded(
        compressedBytes: ByteArray,
        offset: Int,
        length: Int,
        maxUncompressedBytes: Int,
    ): ByteArray =
        try {
            ZstdInputStream(ByteArrayInputStream(compressedBytes, offset, length)).use { zstd ->
                BatchCompressor.drainBounded(
                    input = zstd,
                    codec = type,
                    maxUncompressedBytes = maxUncompressedBytes,
                    initialCapacityHint = length * 2,
                )
            }
        } catch (e: DecompressionLimitExceededException) {
            throw e
        } catch (e: Exception) {
            throw CorruptRecordBatchException("Corrupt ZSTD RecordBatch payload: ${e.message}", e)
        }
}

private class BoundedByteArrayOutputStream(
    private val codec: CompressionType,
    private val maxBytes: Int,
    initialCapacity: Int,
) : OutputStream() {
    private var buf = ByteArray(initialCapacity)
    private var count = 0

    override fun write(b: Int) {
        ensureWithinLimit(1)
        buf[count++] = b.toByte()
    }

    override fun write(b: ByteArray, off: Int, len: Int) {
        if (len == 0) return
        require(off >= 0 && len >= 0 && off <= b.size - len) {
            "Invalid slice off=$off len=$len size=${b.size}"
        }
        ensureWithinLimit(len)
        System.arraycopy(b, off, buf, count, len)
        count += len
    }

    fun toByteArray(): ByteArray = buf.copyOf(count)

    private fun ensureWithinLimit(additional: Int) {
        val needed = count.toLong() + additional.toLong()
        if (needed > maxBytes.toLong()) {
            throw DecompressionLimitExceededException(codec = codec, limitBytes = maxBytes)
        }
        if (needed > buf.size) {
            var nextCap = buf.size.toLong().coerceAtLeast(32L)
            while (nextCap < needed) {
                nextCap = (nextCap * 2L).coerceAtMost(maxBytes.toLong().coerceAtLeast(needed))
            }
            buf = buf.copyOf(nextCap.toInt())
        }
    }
}
