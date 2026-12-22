package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.Crc32c
import br.com.ocartaxo.kokazero.protocol.ProtocolDecodeException
import br.com.ocartaxo.kokazero.storage.compression.BatchCompressor
import br.com.ocartaxo.kokazero.storage.compression.CompressionType

/**
 * Immutable header key/value entry inside a Kafka `Record` v2.
 */
class RecordHeaderEntry(
    val key: String,
    value: ByteArray?,
) {
    private val rawValue: ByteArray? = value?.copyOf()

    val value: ByteArray?
        get() = rawValue?.copyOf()

    internal fun writeValueTo(writer: BinaryWriter) {
        val bytes = rawValue
        if (bytes == null) {
            writer.writeVarint(-1)
        } else {
            writer.writeVarint(bytes.size)
            writer.writeBytes(bytes)
        }
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is RecordHeaderEntry) return false
        return key == other.key && rawValue.contentEquals(other.rawValue)
    }

    override fun hashCode(): Int = 31 * key.hashCode() + (rawValue?.contentHashCode() ?: 0)
}

/**
 * Immutable representation of an individual Kafka `Record` inside a `RecordBatch` v2.
 */
class RecordEntry(
    key: ByteArray?,
    value: ByteArray?,
    val timestampDelta: Long = 0L,
    val attributes: Byte = 0,
    val headers: List<RecordHeaderEntry> = emptyList(),
    val offsetDelta: Int = 0,
) {
    private val rawKey: ByteArray? = key?.copyOf()
    private val rawValue: ByteArray? = value?.copyOf()

    val key: ByteArray?
        get() = rawKey?.copyOf()

    val value: ByteArray?
        get() = rawValue?.copyOf()

    internal fun writeKeyAndValueTo(writer: BinaryWriter) {
        val k = rawKey
        if (k == null) {
            writer.writeVarint(-1)
        } else {
            writer.writeVarint(k.size)
            writer.writeBytes(k)
        }

        val v = rawValue
        if (v == null) {
            writer.writeVarint(-1)
        } else {
            writer.writeVarint(v.size)
            writer.writeBytes(v)
        }
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is RecordEntry) return false
        return timestampDelta == other.timestampDelta &&
            offsetDelta == other.offsetDelta &&
            attributes == other.attributes &&
            rawKey.contentEquals(other.rawKey) &&
            rawValue.contentEquals(other.rawValue) &&
            headers == other.headers
    }

    override fun hashCode(): Int {
        var result = rawKey?.contentHashCode() ?: 0
        result = 31 * result + (rawValue?.contentHashCode() ?: 0)
        result = 31 * result + timestampDelta.hashCode()
        result = 31 * result + offsetDelta
        result = 31 * result + attributes.toInt()
        result = 31 * result + headers.hashCode()
        return result
    }
}

/**
 * Decoded view of a Kafka `RecordBatch` v2 for inspection, metadata replay, and testing.
 */
data class DecodedRecordBatch(
    val baseOffset: Long,
    val partitionLeaderEpoch: Int,
    val attributes: Short,
    val lastOffsetDelta: Int,
    val baseTimestamp: Long,
    val maxTimestamp: Long,
    val producerId: Long,
    val producerEpoch: Short,
    val baseSequence: Int,
    val records: List<RecordEntry>,
) {
    val compressionType: CompressionType
        get() = CompressionType.fromAttributes(attributes)

    val isTransactional: Boolean
        get() = (attributes.toInt() and RecordBatchCodec.IS_TRANSACTIONAL_MASK) != 0

    val isControlBatch: Boolean
        get() = (attributes.toInt() and RecordBatchCodec.CONTROL_BATCH_MASK) != 0
}

/**
 * Codec and integrity validator for native Kafka `RecordBatch` v2 (`magic = 2`, 61-byte header).
 */
object RecordBatchCodec {
    const val MAGIC_V2: Byte = 2
    const val BATCH_OVERHEAD_BYTES: Int = 12 // baseOffset (8) + batchLength (4)
    const val HEADER_SIZE_BYTES: Int = 61
    const val MIN_BATCH_LENGTH: Int = HEADER_SIZE_BYTES - BATCH_OVERHEAD_BYTES // 49
    const val IS_TRANSACTIONAL_MASK: Int = 0x10
    const val CONTROL_BATCH_MASK: Int = 0x20

    const val NO_PRODUCER_ID: Long = -1L
    const val NO_PRODUCER_EPOCH: Short = -1
    const val NO_SEQUENCE: Int = -1

    const val BASE_OFFSET_OFFSET: Int = 0
    const val BATCH_LENGTH_OFFSET: Int = 8
    const val MAGIC_OFFSET: Int = 16
    const val CRC_OFFSET: Int = 17
    const val ATTRIBUTES_OFFSET: Int = 21
    const val LAST_OFFSET_DELTA_OFFSET: Int = 23
    const val BASE_TIMESTAMP_OFFSET: Int = 27
    const val MAX_TIMESTAMP_OFFSET: Int = 35
    const val PRODUCER_ID_OFFSET: Int = 43
    const val PRODUCER_EPOCH_OFFSET: Int = 51
    const val BASE_SEQUENCE_OFFSET: Int = 53
    const val RECORDS_COUNT_OFFSET: Int = 57

    fun encodeControlBatch(
        producerId: Long,
        producerEpoch: Short,
        isCommit: Boolean,
        coordinatorEpoch: Int = 0,
        baseTimestamp: Long = 0L,
        partitionLeaderEpoch: Int = 0,
    ): ByteArray {
        val controlKey = BinaryWriter(initialCapacity = 4).apply {
            writeInt16(0) // ControlRecordType schema version 0
            writeInt16(if (isCommit) 1 else 0) // 0 = ABORT, 1 = COMMIT
        }.toByteArray()
        val controlValue = BinaryWriter(initialCapacity = 6).apply {
            writeInt16(0) // EndTransactionMarker schema version 0
            writeInt32(coordinatorEpoch)
        }.toByteArray()

        return encodeBatch(
            records = listOf(RecordEntry(key = controlKey, value = controlValue)),
            baseOffset = 0L,
            partitionLeaderEpoch = partitionLeaderEpoch,
            attributes = (IS_TRANSACTIONAL_MASK or CONTROL_BATCH_MASK).toShort(),
            baseTimestamp = baseTimestamp,
            producerId = producerId,
            producerEpoch = producerEpoch,
            baseSequence = NO_SEQUENCE,
            compressionType = CompressionType.NONE,
        )
    }

    fun encodeBatch(
        records: List<RecordEntry>,
        baseOffset: Long = 0L,
        partitionLeaderEpoch: Int = 0,
        attributes: Short = 0,
        baseTimestamp: Long = 0L,
        producerId: Long = -1L,
        producerEpoch: Short = -1,
        baseSequence: Int = -1,
        compressionType: CompressionType? = null,
    ): ByteArray {
        require(records.isNotEmpty()) { "RecordBatch v2 must contain at least one record" }

        val effectiveAttributes = if (compressionType != null) {
            compressionType.applyToAttributes(attributes)
        } else {
            attributes
        }
        val effectiveCodec = CompressionType.fromAttributes(effectiveAttributes)

        val uncompressedRecords = BinaryWriter().apply {
            records.forEachIndexed { index, record ->
                val recordBody = BinaryWriter().apply {
                    writeInt8(record.attributes)
                    writeVarlong(record.timestampDelta)
                    writeVarint(index) // offsetDelta
                    record.writeKeyAndValueTo(this)
                    writeVarint(record.headers.size)
                    for (header in record.headers) {
                        val keyBytes = header.key.encodeToByteArray()
                        writeVarint(keyBytes.size)
                        writeBytes(keyBytes)
                        header.writeValueTo(this)
                    }
                }.toByteArray()

                writeVarint(recordBody.size)
                writeBytes(recordBody)
            }
        }.toByteArray()

        val payloadRecords = if (effectiveCodec == CompressionType.NONE) {
            uncompressedRecords
        } else {
            BatchCompressor.forType(effectiveCodec).compress(uncompressedRecords)
        }

        val maxTimestamp = records.maxOf { baseTimestamp + it.timestampDelta }
        val batchLength = MIN_BATCH_LENGTH + payloadRecords.size

        val bytes = BinaryWriter(initialCapacity = BATCH_OVERHEAD_BYTES + batchLength).apply {
            writeInt64(baseOffset)
            writeInt32(batchLength)
            writeInt32(partitionLeaderEpoch)
            writeInt8(MAGIC_V2)
            writeInt32(0) // placeholder for CRC32C
            writeInt16(effectiveAttributes)
            writeInt32(records.size - 1) // lastOffsetDelta
            writeInt64(baseTimestamp)
            writeInt64(maxTimestamp)
            writeInt64(producerId)
            writeInt16(producerEpoch)
            writeInt32(baseSequence)
            writeInt32(records.size)
            writeBytes(payloadRecords)
        }.toByteArray()

        val crc = Crc32c.computeInt(
            bytes = bytes,
            offset = ATTRIBUTES_OFFSET,
            length = bytes.size - ATTRIBUTES_OFFSET,
        )
        writeInt32BigEndian(bytes, CRC_OFFSET, crc)
        return bytes
    }

    fun decodeAllBatches(
        bytes: ByteArray,
        maxUncompressedBatchBytes: Int = BatchCompressor.DEFAULT_MAX_UNCOMPRESSED_BATCH_BYTES,
    ): List<DecodedRecordBatch> {
        if (bytes.isEmpty()) return emptyList()
        require(maxUncompressedBatchBytes > 0) {
            "maxUncompressedBatchBytes must be > 0, got: $maxUncompressedBatchBytes"
        }
        val reader = BinaryReader(bytes)
        val batches = mutableListOf<DecodedRecordBatch>()

        while (reader.hasRemaining()) {
            if (reader.remaining < HEADER_SIZE_BYTES) {
                throw CorruptRecordBatchException(
                    "Truncated RecordBatch header: expected at least $HEADER_SIZE_BYTES bytes, got ${reader.remaining}",
                )
            }
            val batchStart = reader.position
            val baseOffset = reader.readInt64()
            val batchLength = reader.readInt32()
            if (batchLength < MIN_BATCH_LENGTH || batchLength > reader.remaining) {
                throw CorruptRecordBatchException(
                    "Invalid RecordBatch batchLength=$batchLength (remaining=${reader.remaining})",
                )
            }

            val batchBodyReader = reader.slice(batchLength)
            val partitionLeaderEpoch = batchBodyReader.readInt32()
            val magic = batchBodyReader.readInt8()
            if (magic != MAGIC_V2) {
                throw CorruptRecordBatchException("Unsupported RecordBatch magic=$magic (expected $MAGIC_V2)")
            }
            val storedCrc = batchBodyReader.readInt32()
            val crcRegionOffset = batchStart + ATTRIBUTES_OFFSET
            val crcRegionLength = (BATCH_OVERHEAD_BYTES + batchLength) - ATTRIBUTES_OFFSET
            if (!Crc32c.verify(bytes, offset = crcRegionOffset, length = crcRegionLength, expectedCrc = storedCrc)) {
                throw CorruptRecordBatchException("CRC32C mismatch in RecordBatch at baseOffset=$baseOffset")
            }

            val attributes = batchBodyReader.readInt16()
            val codec = CompressionType.fromAttributes(attributes)
            val lastOffsetDelta = batchBodyReader.readInt32()
            val baseTimestamp = batchBodyReader.readInt64()
            val maxTimestamp = batchBodyReader.readInt64()
            val producerId = batchBodyReader.readInt64()
            val producerEpoch = batchBodyReader.readInt16()
            val baseSequence = batchBodyReader.readInt32()
            val recordsCount = batchBodyReader.readInt32()
            if (recordsCount < 0 || lastOffsetDelta < 0) {
                throw CorruptRecordBatchException(
                    "Invalid RecordBatch counts: recordsCount=$recordsCount, lastOffsetDelta=$lastOffsetDelta",
                )
            }

            val recordsReader = if (codec == CompressionType.NONE) {
                if (batchBodyReader.remaining > maxUncompressedBatchBytes) {
                    throw CorruptRecordBatchException(
                        "Uncompressed RecordBatch records section (${batchBodyReader.remaining} bytes) exceeds limit ($maxUncompressedBatchBytes)",
                    )
                }
                batchBodyReader
            } else {
                val compressedPayloadOffset = batchStart + HEADER_SIZE_BYTES
                val compressedPayloadLength = batchBodyReader.remaining
                batchBodyReader.skipBytes(compressedPayloadLength)
                val uncompressedBytes = BatchCompressor.forType(codec).decompressBounded(
                    compressedBytes = bytes,
                    offset = compressedPayloadOffset,
                    length = compressedPayloadLength,
                    maxUncompressedBytes = maxUncompressedBatchBytes,
                )
                BinaryReader(uncompressedBytes)
            }

            val records = try {
                decodeRecords(recordsReader, recordsCount)
            } catch (e: ProtocolDecodeException) {
                throw CorruptRecordBatchException("Malformed Record v2 payload at baseOffset=$baseOffset", e)
            }

            if (recordsReader.hasRemaining()) {
                throw CorruptRecordBatchException(
                    "Trailing ${recordsReader.remaining} unconsumed bytes in RecordBatch records payload at baseOffset=$baseOffset",
                )
            }

            batches.add(
                DecodedRecordBatch(
                    baseOffset = baseOffset,
                    partitionLeaderEpoch = partitionLeaderEpoch,
                    attributes = attributes,
                    lastOffsetDelta = lastOffsetDelta,
                    baseTimestamp = baseTimestamp,
                    maxTimestamp = maxTimestamp,
                    producerId = producerId,
                    producerEpoch = producerEpoch,
                    baseSequence = baseSequence,
                    records = records,
                ),
            )
        }

        return batches
    }

    fun readBatchCrc(batchBytes: ByteArray, batchStartOffset: Int = 0): Int {
        require(batchStartOffset >= 0 && batchBytes.size - batchStartOffset >= HEADER_SIZE_BYTES) {
            "Insufficient bytes to read RecordBatch header"
        }
        return readInt32BigEndian(batchBytes, batchStartOffset + CRC_OFFSET)
    }

    fun verifyBatchCrc(batchBytes: ByteArray, batchStartOffset: Int = 0): Boolean {
        if (batchStartOffset < 0 || batchBytes.size - batchStartOffset < HEADER_SIZE_BYTES) return false
        val batchLength = readInt32BigEndian(batchBytes, batchStartOffset + BATCH_LENGTH_OFFSET)
        val totalBatchBytes = BATCH_OVERHEAD_BYTES + batchLength
        if (batchLength < MIN_BATCH_LENGTH || batchBytes.size - batchStartOffset < totalBatchBytes) return false
        val storedCrc = readInt32BigEndian(batchBytes, batchStartOffset + CRC_OFFSET)
        return Crc32c.verify(
            bytes = batchBytes,
            offset = batchStartOffset + ATTRIBUTES_OFFSET,
            length = totalBatchBytes - ATTRIBUTES_OFFSET,
            expectedCrc = storedCrc,
        )
    }

    /**
     * Validates one or more concatenated `RecordBatch` v2 frames (including CRC32C and bounded decompression
     * validation for compressed batches), assigns sequential monotonic `baseOffset`s starting at [startingOffset],
     * and preserves the exact compressed payload bytes (*zero re-compression / zero re-serialization* on `Fetch`).
     *
     * Note: Because `CRC32C` covers bytes `[21..end)` (`attributes` onwards) and `baseOffset` sits at bytes `[0..7]`,
     * updating `baseOffset` does **not** alter the batch's `CRC32C`! Validating incoming `CRC32C` first ensures
     * corrupted client frames are rejected immediately before touching disk.
     */
    internal fun prepareBatchesForAppend(
        rawBytes: ByteArray,
        startingOffset: Long,
        maxUncompressedBatchBytes: Int = BatchCompressor.DEFAULT_MAX_UNCOMPRESSED_BATCH_BYTES,
        preserveBatchBaseOffsets: Boolean = false,
    ): PreparedAppend {
        if (rawBytes.size < HEADER_SIZE_BYTES) {
            throw CorruptRecordBatchException(
                "RecordBatch payload too small: ${rawBytes.size} bytes (minimum $HEADER_SIZE_BYTES)",
            )
        }

        val prepared = rawBytes.copyOf()
        val slices = ArrayList<PreparedBatchSlice>(4)
        var cursor = 0
        var nextOffset = startingOffset

        while (cursor < prepared.size) {
            val remaining = prepared.size - cursor
            if (remaining < HEADER_SIZE_BYTES) {
                throw CorruptRecordBatchException(
                    "Trailing truncated RecordBatch header at byte $cursor (remaining=$remaining)",
                )
            }

            val batchLength = readInt32BigEndian(prepared, cursor + BATCH_LENGTH_OFFSET)
            val totalBatchSizeLong = BATCH_OVERHEAD_BYTES.toLong() + batchLength.toLong()
            if (batchLength < MIN_BATCH_LENGTH || totalBatchSizeLong > remaining.toLong()) {
                throw CorruptRecordBatchException(
                    "Invalid RecordBatch batchLength=$batchLength at byte $cursor (remaining=$remaining)",
                )
            }
            val totalBatchSize = totalBatchSizeLong.toInt()

            val magic = prepared[cursor + MAGIC_OFFSET]
            if (magic != MAGIC_V2) {
                throw CorruptRecordBatchException(
                    "Unsupported RecordBatch magic=$magic at byte $cursor (expected $MAGIC_V2)",
                )
            }

            val storedCrc = readInt32BigEndian(prepared, cursor + CRC_OFFSET)
            val computedCrc = Crc32c.computeInt(
                bytes = prepared,
                offset = cursor + ATTRIBUTES_OFFSET,
                length = totalBatchSize - ATTRIBUTES_OFFSET,
            )
            if (storedCrc == 0) {
                writeInt32BigEndian(prepared, cursor + CRC_OFFSET, computedCrc)
            } else if (storedCrc != computedCrc) {
                throw CorruptRecordBatchException(
                    "CRC32C mismatch in incoming RecordBatch at byte $cursor (stored=$storedCrc, computed=$computedCrc)",
                )
            }

            val attributes = readInt16BigEndian(prepared, cursor + ATTRIBUTES_OFFSET)
            val codec = CompressionType.fromAttributes(attributes)

            val lastOffsetDelta = readInt32BigEndian(prepared, cursor + LAST_OFFSET_DELTA_OFFSET)
            val recordsCount = readInt32BigEndian(prepared, cursor + RECORDS_COUNT_OFFSET)
            if (lastOffsetDelta < 0 || recordsCount <= 0) {
                throw CorruptRecordBatchException(
                    "Invalid RecordBatch metadata: lastOffsetDelta=$lastOffsetDelta, recordsCount=$recordsCount",
                )
            }

            // Bounded decompression & record structure inspection when compressed (defends against zip bombs & malformed inner records)
            if (codec != CompressionType.NONE) {
                val compressedOffset = cursor + HEADER_SIZE_BYTES
                val compressedLength = totalBatchSize - HEADER_SIZE_BYTES
                if (compressedLength <= 0) {
                    throw CorruptRecordBatchException(
                        "Compressed ${codec.codecName} RecordBatch has empty payload at byte $cursor",
                    )
                }
                val decompressed = BatchCompressor.forType(codec).decompressBounded(
                    compressedBytes = prepared,
                    offset = compressedOffset,
                    length = compressedLength,
                    maxUncompressedBytes = maxUncompressedBatchBytes,
                )
                val innerReader = BinaryReader(decompressed)
                val innerRecords = try {
                    decodeRecords(innerReader, recordsCount)
                } catch (e: ProtocolDecodeException) {
                    throw CorruptRecordBatchException(
                        "Malformed inner Record v2 inside ${codec.codecName} RecordBatch at byte $cursor",
                        e,
                    )
                }
                if (innerReader.hasRemaining()) {
                    throw CorruptRecordBatchException(
                        "Trailing ${innerReader.remaining} bytes inside decompressed ${codec.codecName} RecordBatch",
                    )
                }
                val actualMaxDelta = innerRecords.maxOf { it.offsetDelta }
                if (actualMaxDelta > lastOffsetDelta) {
                    throw CorruptRecordBatchException(
                        "Inner Record offsetDelta ($actualMaxDelta) exceeds batch lastOffsetDelta ($lastOffsetDelta)",
                    )
                }
            } else if (totalBatchSize - HEADER_SIZE_BYTES > maxUncompressedBatchBytes) {
                throw CorruptRecordBatchException(
                    "Uncompressed RecordBatch payload (${totalBatchSize - HEADER_SIZE_BYTES} bytes) exceeds limit ($maxUncompressedBatchBytes)",
                )
            }

            val maxTimestamp = readInt64BigEndian(prepared, cursor + MAX_TIMESTAMP_OFFSET)
            val producerId = readInt64BigEndian(prepared, cursor + PRODUCER_ID_OFFSET)
            val producerEpoch = readInt16BigEndian(prepared, cursor + PRODUCER_EPOCH_OFFSET)
            val baseSequence = readInt32BigEndian(prepared, cursor + BASE_SEQUENCE_OFFSET)
            val batchBaseOffset = if (preserveBatchBaseOffsets) {
                val existingBase = readInt64BigEndian(prepared, cursor + BASE_OFFSET_OFFSET)
                if (existingBase < nextOffset) {
                    throw CorruptRecordBatchException(
                        "Non-monotonic replicated batch baseOffset=$existingBase (expected >= $nextOffset)",
                    )
                }
                existingBase
            } else {
                nextOffset
            }
            val batchLastOffset = batchBaseOffset + lastOffsetDelta.toLong()

            if (!preserveBatchBaseOffsets) {
                // Patching baseOffset [0..7] leaves [21..end) and CRC32C [17..20] 100% untouched (zero re-compression)!
                writeInt64BigEndian(prepared, cursor + BASE_OFFSET_OFFSET, batchBaseOffset)
            }

            slices.add(
                PreparedBatchSlice(
                    offsetInPayload = cursor,
                    lengthInBytes = totalBatchSize,
                    baseOffset = batchBaseOffset,
                    lastOffset = batchLastOffset,
                    maxTimestamp = maxTimestamp,
                    attributes = attributes,
                    lastOffsetDelta = lastOffsetDelta,
                    producerId = producerId,
                    producerEpoch = producerEpoch,
                    baseSequence = baseSequence,
                ),
            )

            nextOffset = batchLastOffset + 1L
            cursor += totalBatchSize
        }

        val firstOffset = slices.firstOrNull()?.baseOffset ?: startingOffset
        return PreparedAppend(
            bytes = prepared,
            baseOffset = firstOffset,
            nextOffset = nextOffset,
            batches = slices,
        )
    }

    internal data class PreparedBatchSlice(
        val offsetInPayload: Int,
        val lengthInBytes: Int,
        val baseOffset: Long,
        val lastOffset: Long,
        val maxTimestamp: Long,
        val attributes: Short = 0,
        val lastOffsetDelta: Int = 0,
        val producerId: Long = NO_PRODUCER_ID,
        val producerEpoch: Short = NO_PRODUCER_EPOCH,
        val baseSequence: Int = NO_SEQUENCE,
    ) {
        val isTransactional: Boolean
            get() = (attributes.toInt() and IS_TRANSACTIONAL_MASK) != 0

        val isControlBatch: Boolean
            get() = (attributes.toInt() and CONTROL_BATCH_MASK) != 0
    }

    internal class PreparedAppend(
        val bytes: ByteArray,
        val baseOffset: Long,
        val nextOffset: Long,
        val batches: List<PreparedBatchSlice>,
    )

    private fun decodeRecords(reader: BinaryReader, recordsCount: Int): List<RecordEntry> {
        if (recordsCount == 0) return emptyList()
        if (recordsCount > reader.remaining) {
            throw CorruptRecordBatchException(
                "RecordBatch declares $recordsCount records, exceeding remaining ${reader.remaining} bytes",
            )
        }
        val records = ArrayList<RecordEntry>(recordsCount)
        repeat(recordsCount) {
            val recordLength = reader.readVarint()
            if (recordLength < 0 || recordLength > reader.remaining) {
                throw CorruptRecordBatchException("Invalid Record v2 length=$recordLength")
            }
            val recReader = reader.slice(recordLength)
            val recAttributes = recReader.readInt8()
            val timestampDelta = recReader.readVarlong()
            val offsetDelta = recReader.readVarint()
            if (offsetDelta < 0) {
                throw CorruptRecordBatchException("Invalid negative Record offsetDelta=$offsetDelta")
            }

            val keyLen = recReader.readVarint()
            val key = when {
                keyLen == -1 -> null
                keyLen >= 0 -> recReader.readBytes(keyLen)
                else -> throw CorruptRecordBatchException("Invalid Record keyLength=$keyLen")
            }

            val valueLen = recReader.readVarint()
            val value = when {
                valueLen == -1 -> null
                valueLen >= 0 -> recReader.readBytes(valueLen)
                else -> throw CorruptRecordBatchException("Invalid Record valueLength=$valueLen")
            }

            val headerCount = recReader.readVarint()
            if (headerCount < 0 || headerCount > recReader.remaining) {
                throw CorruptRecordBatchException("Invalid Record headersCount=$headerCount")
            }
            val headers = ArrayList<RecordHeaderEntry>(headerCount)
            repeat(headerCount) {
                val hKeyLen = recReader.readVarint()
                if (hKeyLen < 0 || hKeyLen > recReader.remaining) {
                    throw CorruptRecordBatchException("Invalid Record header key length=$hKeyLen")
                }
                val hKey = recReader.readBytes(hKeyLen).decodeToString()
                val hValLen = recReader.readVarint()
                val hVal = when {
                    hValLen == -1 -> null
                    hValLen >= 0 -> recReader.readBytes(hValLen)
                    else -> throw CorruptRecordBatchException("Invalid Record header value length=$hValLen")
                }
                headers.add(RecordHeaderEntry(key = hKey, value = hVal))
            }

            records.add(
                RecordEntry(
                    key = key,
                    value = value,
                    timestampDelta = timestampDelta,
                    attributes = recAttributes,
                    headers = headers,
                    offsetDelta = offsetDelta,
                ),
            )
        }
        return records
    }

    internal fun addSequenceNumber(baseSequence: Int, delta: Int): Int =
        ((baseSequence.toLong() + delta.toLong()) and 0x7FFF_FFFFL).toInt()

    internal fun decodeControlMarkerIsCommit(
        batchBytes: ByteArray,
        batchOffset: Int = 0,
        batchTotalBytes: Int = batchBytes.size - batchOffset,
    ): Boolean? {
        if (batchOffset < 0 || batchTotalBytes < HEADER_SIZE_BYTES || batchOffset + batchTotalBytes > batchBytes.size) {
            return null
        }
        val attributes = readInt16BigEndian(batchBytes, batchOffset + ATTRIBUTES_OFFSET)
        if ((attributes.toInt() and CONTROL_BATCH_MASK) == 0) return null
        val recordsCount = readInt32BigEndian(batchBytes, batchOffset + RECORDS_COUNT_OFFSET)
        return decodeControlMarkerIsCommitFromPayload(
            attributes = attributes,
            recordsCount = recordsCount,
            recordsPayload = batchBytes,
            payloadOffset = batchOffset + HEADER_SIZE_BYTES,
            payloadLength = batchTotalBytes - HEADER_SIZE_BYTES,
        )
    }

    internal fun decodeControlMarkerIsCommitFromPayload(
        attributes: Short,
        recordsCount: Int,
        recordsPayload: ByteArray,
        payloadOffset: Int = 0,
        payloadLength: Int = recordsPayload.size - payloadOffset,
    ): Boolean? {
        if ((attributes.toInt() and CONTROL_BATCH_MASK) == 0 || recordsCount <= 0 || payloadLength <= 0) {
            return null
        }
        return runCatching {
            val codec = CompressionType.fromAttributes(attributes)
            val recordsBytes = if (codec == CompressionType.NONE) {
                recordsPayload.copyOfRange(payloadOffset, payloadOffset + payloadLength)
            } else {
                BatchCompressor.forType(codec).decompressBounded(
                    compressedBytes = recordsPayload,
                    offset = payloadOffset,
                    length = payloadLength,
                    maxUncompressedBytes = 4_096,
                )
            }
            val reader = BinaryReader(recordsBytes)
            val firstRecord = decodeRecords(reader, 1).firstOrNull() ?: return@runCatching null
            decodeControlKeyIsCommit(firstRecord.key)
        }.getOrNull()
    }

    internal fun decodeControlMarkerIsCommitFromDecoded(batch: DecodedRecordBatch): Boolean? {
        if (!batch.isControlBatch) return null
        return decodeControlKeyIsCommit(batch.records.firstOrNull()?.key)
    }

    private fun decodeControlKeyIsCommit(keyBytes: ByteArray?): Boolean? {
        if (keyBytes == null || keyBytes.size < 4) return null
        val version = readInt16BigEndian(keyBytes, 0)
        if (version != 0.toShort()) return null
        return when (readInt16BigEndian(keyBytes, 2).toInt()) {
            0 -> false
            1 -> true
            else -> null
        }
    }

    internal fun readInt16BigEndian(bytes: ByteArray, offset: Int): Short =
        (((bytes[offset].toInt() and 0xFF) shl 8) or (bytes[offset + 1].toInt() and 0xFF)).toShort()

    internal fun readInt32BigEndian(bytes: ByteArray, offset: Int): Int =
        ((bytes[offset].toInt() and 0xFF) shl 24) or
            ((bytes[offset + 1].toInt() and 0xFF) shl 16) or
            ((bytes[offset + 2].toInt() and 0xFF) shl 8) or
            (bytes[offset + 3].toInt() and 0xFF)

    internal fun readInt64BigEndian(bytes: ByteArray, offset: Int): Long {
        var result = 0L
        for (i in 0 until 8) {
            result = (result shl 8) or (bytes[offset + i].toLong() and 0xFFL)
        }
        return result
    }

    private fun writeInt32BigEndian(bytes: ByteArray, offset: Int, value: Int) {
        bytes[offset] = (value ushr 24).toByte()
        bytes[offset + 1] = (value ushr 16).toByte()
        bytes[offset + 2] = (value ushr 8).toByte()
        bytes[offset + 3] = value.toByte()
    }

    internal fun writeInt64BigEndian(bytes: ByteArray, offset: Int, value: Long) {
        bytes[offset] = (value ushr 56).toByte()
        bytes[offset + 1] = (value ushr 48).toByte()
        bytes[offset + 2] = (value ushr 40).toByte()
        bytes[offset + 3] = (value ushr 32).toByte()
        bytes[offset + 4] = (value ushr 24).toByte()
        bytes[offset + 5] = (value ushr 16).toByte()
        bytes[offset + 6] = (value ushr 8).toByte()
        bytes[offset + 7] = value.toByte()
    }
}
