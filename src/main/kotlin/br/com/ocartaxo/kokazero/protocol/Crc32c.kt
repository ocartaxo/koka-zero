package br.com.ocartaxo.kokazero.protocol

import java.util.zip.CRC32C

/**
 * Hardware-accelerated Castagnoli CRC-32C utility used by Kafka `RecordBatch` v2 integrity checks.
 */
object Crc32c {

    fun compute(bytes: ByteArray, offset: Int = 0, length: Int = bytes.size - offset): UInt {
        require(offset >= 0 && length >= 0 && offset <= bytes.size - length) {
            "Invalid CRC32C range: offset=$offset, length=$length, arraySize=${bytes.size}"
        }
        val crc = CRC32C()
        crc.update(bytes, offset, length)
        return crc.value.toUInt()
    }

    fun computeInt(bytes: ByteArray, offset: Int = 0, length: Int = bytes.size - offset): Int =
        compute(bytes, offset, length).toInt()

    fun verify(
        bytes: ByteArray,
        offset: Int = 0,
        length: Int = bytes.size - offset,
        expectedCrc: Int,
    ): Boolean = computeInt(bytes, offset, length) == expectedCrc
}
