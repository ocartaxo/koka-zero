package br.com.ocartaxo.kokazero.protocol

import java.util.UUID

/**
 * Defensive big-endian binary reader for the Kafka Wire Protocol.
 *
 * Validates remaining frame bytes prior to every read or collection allocation to prevent
 * `BufferUnderflowException`, `NegativeArraySizeException`, and OOM/DoS attacks.
 */
class BinaryReader(
    private val buffer: ByteArray,
    offset: Int = 0,
    length: Int = buffer.size - offset,
) {
    private var curPos: Int = offset
    private val limit: Int = offset + length

    init {
        require(offset >= 0 && length >= 0 && offset <= buffer.size - length) {
            "Invalid BinaryReader slice: offset=$offset, length=$length, bufferSize=${buffer.size}"
        }
    }

    val position: Int
        get() = curPos

    val remaining: Int
        get() = limit - curPos

    fun hasRemaining(): Boolean = curPos < limit

    fun readInt8(): Byte {
        ensureRemaining(1)
        return buffer[curPos++]
    }

    fun readInt16(): Short {
        ensureRemaining(2)
        val b0 = buffer[curPos++].toInt() and 0xFF
        val b1 = buffer[curPos++].toInt() and 0xFF
        return ((b0 shl 8) or b1).toShort()
    }

    fun readInt32(): Int {
        ensureRemaining(4)
        val b0 = buffer[curPos++].toInt() and 0xFF
        val b1 = buffer[curPos++].toInt() and 0xFF
        val b2 = buffer[curPos++].toInt() and 0xFF
        val b3 = buffer[curPos++].toInt() and 0xFF
        return (b0 shl 24) or (b1 shl 16) or (b2 shl 8) or b3
    }

    fun readInt64(): Long {
        ensureRemaining(8)
        var result = 0L
        repeat(8) {
            result = (result shl 8) or (buffer[curPos++].toLong() and 0xFFL)
        }
        return result
    }

    fun readBoolean(): Boolean = readInt8().toInt() != 0

    fun readUuid(): UUID {
        ensureRemaining(16)
        val msb = readInt64()
        val lsb = readInt64()
        return UUID(msb, lsb)
    }

    fun readUnsignedVarint(): UInt {
        var value = 0u
        var shift = 0
        while (shift < 35) {
            val byte = readInt8().toInt() and 0xFF
            if (shift == 28 && (byte and 0xF0) != 0) {
                throw ProtocolDecodeException("UNSIGNED_VARINT overflows 32-bit unsigned integer")
            }
            value = value or ((byte and 0x7F).toUInt() shl shift)
            if ((byte and 0x80) == 0) {
                return value
            }
            shift += 7
        }
        throw ProtocolDecodeException("Malformed UNSIGNED_VARINT: exceeds maximum 5 bytes")
    }

    fun readVarint(): Int {
        val raw = readUnsignedVarint().toInt()
        return (raw ushr 1) xor -(raw and 1)
    }

    fun readVarlong(): Long {
        var value = 0UL
        var shift = 0
        while (shift < 70) {
            val byte = readInt8().toInt() and 0xFF
            if (shift == 63 && (byte and 0xFE) != 0) {
                throw ProtocolDecodeException("VARLONG overflows 64-bit integer")
            }
            value = value or ((byte and 0x7F).toULong() shl shift)
            if ((byte and 0x80) == 0) {
                val raw = value.toLong()
                return (raw ushr 1) xor -(raw and 1L)
            }
            shift += 7
        }
        throw ProtocolDecodeException("Malformed VARLONG: exceeds maximum 10 bytes")
    }

    fun readString(): String {
        val length = readInt16().toInt()
        if (length < 0) {
            throw ProtocolDecodeException("Non-nullable STRING has negative length: $length")
        }
        return readUtf8Bytes(length)
    }

    fun readNullableString(): String? {
        val length = readInt16().toInt()
        if (length == -1) return null
        if (length < -1) {
            throw ProtocolDecodeException("Invalid NULLABLE_STRING length: $length")
        }
        return readUtf8Bytes(length)
    }

    fun readCompactString(): String {
        val rawLength = readUnsignedVarint()
        if (rawLength == 0u) {
            throw ProtocolDecodeException("Non-nullable COMPACT_STRING cannot have raw length 0 (null)")
        }
        val byteLength = decodeCompactByteLength("COMPACT_STRING", rawLength)
        return readUtf8Bytes(byteLength)
    }

    fun readCompactNullableString(): String? {
        val rawLength = readUnsignedVarint()
        if (rawLength == 0u) return null
        val byteLength = decodeCompactByteLength("COMPACT_NULLABLE_STRING", rawLength)
        return readUtf8Bytes(byteLength)
    }

    fun readCompactBytes(): ByteArray {
        val rawLength = readUnsignedVarint()
        if (rawLength == 0u) {
            throw ProtocolDecodeException("Non-nullable COMPACT_BYTES cannot have raw length 0 (null)")
        }
        val byteLength = decodeCompactByteLength("COMPACT_BYTES", rawLength)
        return readBytes(byteLength)
    }

    fun readCompactNullableBytes(): ByteArray? {
        val rawLength = readUnsignedVarint()
        if (rawLength == 0u) return null
        val byteLength = decodeCompactByteLength("COMPACT_NULLABLE_BYTES", rawLength)
        return readBytes(byteLength)
    }

    fun readBytes(length: Int): ByteArray {
        if (length < 0) {
            throw ProtocolDecodeException("Negative byte slice length: $length")
        }
        if (length == 0) return EmptyByteArray
        ensureRemaining(length)
        val result = buffer.copyOfRange(curPos, curPos + length)
        curPos += length
        return result
    }

    fun skipBytes(length: Int) {
        if (length < 0) {
            throw ProtocolDecodeException("Negative skip length: $length")
        }
        ensureRemaining(length)
        curPos += length
    }

    fun slice(length: Int): BinaryReader {
        if (length < 0) {
            throw ProtocolDecodeException("Negative slice length: $length")
        }
        ensureRemaining(length)
        val subReader = BinaryReader(buffer, offset = curPos, length = length)
        curPos += length
        return subReader
    }

    fun <T> readArray(
        minElementBytes: Int = 1,
        elementReader: BinaryReader.() -> T,
    ): List<T> {
        require(minElementBytes >= 1) { "minElementBytes must be >= 1" }
        val count = readInt32()
        if (count < 0) {
            throw ProtocolDecodeException("Non-nullable ARRAY cannot have negative length: $count")
        }
        if (count == 0) return emptyList()
        val maxPossibleElements = remaining / minElementBytes
        if (count > maxPossibleElements) {
            throw ProtocolDecodeException(
                "ARRAY declares $count elements (minElementBytes=$minElementBytes), " +
                    "exceeding remaining frame bytes ($remaining)",
            )
        }
        val list = ArrayList<T>(count)
        repeat(count) {
            list.add(elementReader())
        }
        return list
    }

    fun <T> readCompactArray(
        minElementBytes: Int = 1,
        elementReader: BinaryReader.() -> T,
    ): List<T> {
        require(minElementBytes >= 1) { "minElementBytes must be >= 1" }
        val rawCount = readUnsignedVarint()
        if (rawCount == 0u) {
            throw ProtocolDecodeException("Non-nullable COMPACT_ARRAY cannot have raw length 0 (null)")
        }
        return readCompactElements(rawCount, minElementBytes, elementReader)
    }

    fun <T> readCompactNullableArray(
        minElementBytes: Int = 1,
        elementReader: BinaryReader.() -> T,
    ): List<T>? {
        require(minElementBytes >= 1) { "minElementBytes must be >= 1" }
        val rawCount = readUnsignedVarint()
        if (rawCount == 0u) return null
        return readCompactElements(rawCount, minElementBytes, elementReader)
    }

    fun readTagBuffer(): List<TaggedField> {
        val count = readValidatedTagCount()
        if (count == 0) return emptyList()

        val fields = ArrayList<TaggedField>(count)
        repeat(count) {
            val tag = readUnsignedVarint()
            val length = readValidatedTaggedFieldLength(tag)
            fields.add(TaggedField(tag = tag, data = readBytes(length)))
        }
        return fields
    }

    fun skipTagBuffer() {
        val count = readValidatedTagCount()
        repeat(count) {
            val tag = readUnsignedVarint()
            val length = readValidatedTaggedFieldLength(tag)
            skipBytes(length)
        }
    }

    private fun readValidatedTagCount(): Int {
        val rawCount = readUnsignedVarint()
        if (rawCount == 0u) return 0
        // Each tagged field requires at least 2 bytes on the wire (1-byte tag + 1-byte length)
        val maxPossibleFields = remaining / 2
        if (rawCount.toLong() > maxPossibleFields.toLong()) {
            throw ProtocolDecodeException(
                "TAG_BUFFER declares $rawCount fields, exceeding remaining byte budget ($remaining bytes)",
            )
        }
        return rawCount.toInt()
    }

    private fun readValidatedTaggedFieldLength(tag: UInt): Int {
        val rawSize = readUnsignedVarint()
        if (rawSize.toLong() > remaining.toLong()) {
            throw ProtocolDecodeException(
                "TaggedField(tag=$tag) declares $rawSize bytes, but only $remaining bytes remain",
            )
        }
        return rawSize.toInt()
    }

    private fun <T> readCompactElements(
        rawCount: UInt,
        minElementBytes: Int,
        elementReader: BinaryReader.() -> T,
    ): List<T> {
        val countLong = rawCount.toLong() - 1L
        if (countLong == 0L) return emptyList()
        val maxPossibleElements = remaining.toLong() / minElementBytes.toLong()
        if (countLong > maxPossibleElements || countLong > Int.MAX_VALUE.toLong()) {
            throw ProtocolDecodeException(
                "COMPACT_ARRAY declares $countLong elements (minElementBytes=$minElementBytes), " +
                    "exceeding remaining frame bytes ($remaining)",
            )
        }
        val count = countLong.toInt()
        val list = ArrayList<T>(count)
        repeat(count) {
            list.add(elementReader())
        }
        return list
    }

    private fun decodeCompactByteLength(typeName: String, rawLength: UInt): Int {
        val lengthLong = rawLength.toLong() - 1L
        if (lengthLong > remaining.toLong() || lengthLong > Int.MAX_VALUE.toLong()) {
            throw ProtocolDecodeException(
                "$typeName declares $lengthLong bytes, exceeding remaining frame bytes ($remaining)",
            )
        }
        return lengthLong.toInt()
    }

    private fun readUtf8Bytes(length: Int): String {
        if (length == 0) return ""
        ensureRemaining(length)
        val decoded = String(buffer, curPos, length, Charsets.UTF_8)
        curPos += length
        return decoded
    }

    private fun ensureRemaining(requiredBytes: Int) {
        if (requiredBytes > remaining) {
            throw ProtocolDecodeException(
                "Buffer underflow: required $requiredBytes bytes at offset $curPos, " +
                    "but only $remaining bytes remain",
            )
        }
    }

    private companion object {
        val EmptyByteArray = ByteArray(0)
    }
}
