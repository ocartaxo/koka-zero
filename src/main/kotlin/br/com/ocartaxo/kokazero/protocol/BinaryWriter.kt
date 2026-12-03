package br.com.ocartaxo.kokazero.protocol

import java.util.UUID

/**
 * Expandable big-endian binary writer for encoding Kafka Wire Protocol frames and records.
 */
class BinaryWriter(initialCapacity: Int = DEFAULT_INITIAL_CAPACITY) {

    init {
        require(initialCapacity >= 0) { "initialCapacity must be non-negative: $initialCapacity" }
    }

    private var buffer: ByteArray = ByteArray(initialCapacity.coerceAtLeast(16))
    private var count: Int = 0

    val size: Int
        get() = count

    fun writeInt8(value: Byte) {
        ensureCapacity(1)
        buffer[count++] = value
    }

    fun writeInt8(value: Int) {
        writeInt8(value.toByte())
    }

    fun writeInt16(value: Short) {
        ensureCapacity(2)
        val intVal = value.toInt()
        buffer[count++] = (intVal ushr 8).toByte()
        buffer[count++] = intVal.toByte()
    }

    fun writeInt16(value: Int) {
        require(value in Short.MIN_VALUE..Short.MAX_VALUE) {
            "INT16 value out of range: $value"
        }
        writeInt16(value.toShort())
    }

    fun writeInt32(value: Int) {
        ensureCapacity(4)
        buffer[count++] = (value ushr 24).toByte()
        buffer[count++] = (value ushr 16).toByte()
        buffer[count++] = (value ushr 8).toByte()
        buffer[count++] = value.toByte()
    }

    fun writeInt64(value: Long) {
        ensureCapacity(8)
        buffer[count++] = (value ushr 56).toByte()
        buffer[count++] = (value ushr 48).toByte()
        buffer[count++] = (value ushr 40).toByte()
        buffer[count++] = (value ushr 32).toByte()
        buffer[count++] = (value ushr 24).toByte()
        buffer[count++] = (value ushr 16).toByte()
        buffer[count++] = (value ushr 8).toByte()
        buffer[count++] = value.toByte()
    }

    fun writeBoolean(value: Boolean) {
        writeInt8(if (value) 1 else 0)
    }

    fun writeUuid(value: UUID) {
        writeInt64(value.mostSignificantBits)
        writeInt64(value.leastSignificantBits)
    }

    fun writeUnsignedVarint(value: UInt) {
        ensureCapacity(5)
        var current = value
        while ((current and 0xFFFFFF80u) != 0u) {
            buffer[count++] = ((current and 0x7Fu) or 0x80u).toByte()
            current = current shr 7
        }
        buffer[count++] = current.toByte()
    }

    fun writeVarint(value: Int) {
        val zigzag = ((value shl 1) xor (value shr 31)).toUInt()
        writeUnsignedVarint(zigzag)
    }

    fun writeVarlong(value: Long) {
        ensureCapacity(10)
        var current = ((value shl 1) xor (value shr 63)).toULong()
        while ((current and 0xFFFFFFFFFFFFFF80UL) != 0UL) {
            buffer[count++] = ((current and 0x7FUL) or 0x80UL).toByte()
            current = current shr 7
        }
        buffer[count++] = current.toByte()
    }

    fun writeString(value: String) {
        val utf8 = value.encodeToByteArray()
        require(utf8.size <= Short.MAX_VALUE) {
            "STRING exceeds INT16 max byte length (${Short.MAX_VALUE}): ${utf8.size}"
        }
        writeInt16(utf8.size.toShort())
        writeBytes(utf8)
    }

    fun writeNullableString(value: String?) {
        if (value == null) {
            writeInt16((-1).toShort())
            return
        }
        writeString(value)
    }

    fun writeCompactString(value: String) {
        val utf8 = value.encodeToByteArray()
        writeCompactLengthPrefix(utf8.size)
        writeBytes(utf8)
    }

    fun writeCompactNullableString(value: String?) {
        if (value == null) {
            writeUnsignedVarint(0u)
            return
        }
        writeCompactString(value)
    }

    fun writeCompactBytes(bytes: ByteArray, offset: Int = 0, length: Int = bytes.size - offset) {
        require(offset >= 0 && length >= 0 && offset <= bytes.size - length) {
            "Invalid byte range: offset=$offset, length=$length, arraySize=${bytes.size}"
        }
        writeCompactLengthPrefix(length)
        writeBytes(bytes, offset, length)
    }

    fun writeCompactNullableBytes(bytes: ByteArray?) {
        if (bytes == null) {
            writeUnsignedVarint(0u)
            return
        }
        writeCompactBytes(bytes)
    }

    fun <T> writeArray(elements: List<T>, elementWriter: BinaryWriter.(T) -> Unit) {
        writeInt32(elements.size)
        for (element in elements) {
            elementWriter(element)
        }
    }

    fun <T> writeCompactArray(elements: List<T>, elementWriter: BinaryWriter.(T) -> Unit) {
        writeCompactLengthPrefix(elements.size)
        for (element in elements) {
            elementWriter(element)
        }
    }

    fun <T> writeCompactNullableArray(elements: List<T>?, elementWriter: BinaryWriter.(T) -> Unit) {
        if (elements == null) {
            writeUnsignedVarint(0u)
            return
        }
        writeCompactArray(elements, elementWriter)
    }

    fun writeEmptyTagBuffer() {
        writeUnsignedVarint(0u)
    }

    fun writeTagBuffer(fields: List<TaggedField>) {
        if (fields.isEmpty()) {
            writeEmptyTagBuffer()
            return
        }
        writeUnsignedVarint(fields.size.toUInt())
        for (field in fields) {
            writeUnsignedVarint(field.tag)
            writeUnsignedVarint(field.size.toUInt())
            field.writePayloadTo(this)
        }
    }

    fun writeBytes(source: ByteArray, offset: Int = 0, length: Int = source.size - offset) {
        require(offset >= 0 && length >= 0 && offset <= source.size - length) {
            "Invalid source slice: offset=$offset, length=$length, sourceSize=${source.size}"
        }
        if (length == 0) return
        ensureCapacity(length)
        System.arraycopy(source, offset, buffer, count, length)
        count += length
    }

    /**
     * Writes an `INT32` size prefix followed by the bytes emitted by [body], patching the exact
     * payload size in place without secondary buffer allocations.
     */
    inline fun writeSizePrefixed(body: BinaryWriter.() -> Unit) {
        val lengthOffset = reserveInt32()
        val payloadStart = size
        body()
        val payloadLength = size - payloadStart
        patchInt32(lengthOffset, payloadLength)
    }

    @PublishedApi
    internal fun reserveInt32(): Int {
        val offset = count
        writeInt32(0)
        return offset
    }

    @PublishedApi
    internal fun patchInt32(offset: Int, value: Int) {
        require(offset >= 0 && offset + 4 <= count) {
            "Invalid patchInt32 offset=$offset for writer size=$count"
        }
        buffer[offset] = (value ushr 24).toByte()
        buffer[offset + 1] = (value ushr 16).toByte()
        buffer[offset + 2] = (value ushr 8).toByte()
        buffer[offset + 3] = value.toByte()
    }

    fun toByteArray(): ByteArray = buffer.copyOf(count)

    private fun writeCompactLengthPrefix(actualSize: Int) {
        require(actualSize >= 0) { "Compact length must be non-negative: $actualSize" }
        writeUnsignedVarint(actualSize.toUInt() + 1u)
    }

    private fun ensureCapacity(additionalBytes: Int) {
        val required = count.toLong() + additionalBytes.toLong()
        require(required <= MAX_ARRAY_SIZE.toLong()) {
            "BinaryWriter capacity overflow: requested $required bytes"
        }
        if (required <= buffer.size) return

        var newCapacity = buffer.size.toLong()
        while (newCapacity < required) {
            newCapacity = (newCapacity * 2L).coerceAtMost(MAX_ARRAY_SIZE.toLong())
        }
        buffer = buffer.copyOf(newCapacity.toInt())
    }

    companion object {
        const val DEFAULT_INITIAL_CAPACITY: Int = 256
        private const val MAX_ARRAY_SIZE: Int = Int.MAX_VALUE - 8
    }
}
