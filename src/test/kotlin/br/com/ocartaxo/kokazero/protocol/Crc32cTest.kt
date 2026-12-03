package br.com.ocartaxo.kokazero.protocol

import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class Crc32cTest {

    @Test
    fun `computes standard Castagnoli CRC32C test vectors accurately`() {
        // Official RFC 3720 / iSCSI CRC32C check value for ASCII "123456789" is 0xE3069283
        val asciiDigits = "123456789".encodeToByteArray()
        assertEquals(0xE3069283u, Crc32c.compute(asciiDigits))
        assertEquals(0xE3069283.toInt(), Crc32c.computeInt(asciiDigits))
        assertEquals(0u, Crc32c.compute(ByteArray(0)))
    }

    @Test
    fun `computes and verifies CRC32C on subranges without copying arrays`() {
        val padded = byteArrayOf(0xFF.toByte(), 0xEE.toByte()) +
            "123456789".encodeToByteArray() +
            byteArrayOf(0xAA.toByte())

        val crc = Crc32c.compute(padded, offset = 2, length = 9)
        assertEquals(0xE3069283u, crc)
        assertTrue(Crc32c.verify(padded, offset = 2, length = 9, expectedCrc = 0xE3069283.toInt()))
        assertFalse(Crc32c.verify(padded, offset = 2, length = 9, expectedCrc = 0x12345678))

        assertFailsWith<IllegalArgumentException> {
            Crc32c.compute(padded, offset = -1, length = 4)
        }
        assertFailsWith<IllegalArgumentException> {
            Crc32c.compute(padded, offset = 4, length = 20)
        }
    }
}
