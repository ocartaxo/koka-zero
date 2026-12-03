package br.com.ocartaxo.kokazero.protocol

import org.junit.jupiter.api.Test
import java.util.UUID
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class BinaryCodecTest {

    @Test
    fun `encodes and decodes fixed-width big-endian primitives byte by byte`() {
        val uuid = UUID.fromString("01234567-89ab-cdef-fedc-ba9876543210")

        val bytes = BinaryWriter().apply {
            writeInt8(-0x12)
            writeInt16(0x1234)
            writeInt32(0x12345678)
            writeInt64(0x0102030405060708L)
            writeBoolean(false)
            writeBoolean(true)
            writeUuid(uuid)
        }.toByteArray()

        val expected = byteArrayOf(
            0xEE.toByte(),
            0x12, 0x34,
            0x12, 0x34, 0x56, 0x78,
            0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
            0x00,
            0x01,
            0x01, 0x23, 0x45, 0x67, 0x89.toByte(), 0xAB.toByte(), 0xCD.toByte(), 0xEF.toByte(),
            0xFE.toByte(), 0xDC.toByte(), 0xBA.toByte(), 0x98.toByte(), 0x76, 0x54, 0x32, 0x10,
        )
        assertContentEquals(expected, bytes)

        val reader = BinaryReader(bytes)
        assertEquals((-0x12).toByte(), reader.readInt8())
        assertEquals(0x1234.toShort(), reader.readInt16())
        assertEquals(0x12345678, reader.readInt32())
        assertEquals(0x0102030405060708L, reader.readInt64())
        assertEquals(false, reader.readBoolean())
        assertEquals(true, reader.readBoolean())
        assertEquals(uuid, reader.readUuid())
        assertFalse(reader.hasRemaining())
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `treats any non-zero byte as true when decoding Kafka boolean`() {
        val reader = BinaryReader(byteArrayOf(0x00, 0x01, 0x7F, 0xFF.toByte()))
        assertEquals(false, reader.readBoolean())
        assertEquals(true, reader.readBoolean())
        assertEquals(true, reader.readBoolean())
        assertEquals(true, reader.readBoolean())
    }

    @Test
    fun `encodes and decodes unsigned varints and zig-zag signed varints and varlongs`() {
        val unsignedSamples = listOf(0u, 1u, 127u, 128u, 300u, 16_384u, UInt.MAX_VALUE)
        val signedIntSamples = listOf(0, -1, 1, -2, 2, -64, 64, Int.MIN_VALUE, Int.MAX_VALUE)
        val signedLongSamples = listOf(0L, -1L, 1L, -2L, 2L, -100_000L, 100_000L, Long.MIN_VALUE, Long.MAX_VALUE)

        // Verify canonical wire encodings: 300u -> [0xAC, 0x02], -1 (zig-zag 1) -> [0x01], 1 (zig-zag 2) -> [0x02]
        assertContentEquals(
            byteArrayOf(0xAC.toByte(), 0x02),
            BinaryWriter().apply { writeUnsignedVarint(300u) }.toByteArray(),
        )
        assertContentEquals(
            byteArrayOf(0x01),
            BinaryWriter().apply { writeVarint(-1) }.toByteArray(),
        )
        assertContentEquals(
            byteArrayOf(0x02),
            BinaryWriter().apply { writeVarint(1) }.toByteArray(),
        )

        val writer = BinaryWriter()
        unsignedSamples.forEach(writer::writeUnsignedVarint)
        signedIntSamples.forEach(writer::writeVarint)
        signedLongSamples.forEach(writer::writeVarlong)

        val reader = BinaryReader(writer.toByteArray())
        unsignedSamples.forEach { expected ->
            assertEquals(expected, reader.readUnsignedVarint())
        }
        signedIntSamples.forEach { expected ->
            assertEquals(expected, reader.readVarint())
        }
        signedLongSamples.forEach { expected ->
            assertEquals(expected, reader.readVarlong())
        }
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `encodes and decodes strings nullable strings compact strings compact bytes and compact arrays`() {
        val writer = BinaryWriter(initialCapacity = 8).apply {
            writeString("hello")
            writeNullableString(null)
            writeNullableString("")
            writeNullableString("kafka-cli")
            writeCompactString("")
            writeCompactString(" __cluster_metadata ")
            writeCompactNullableString(null)
            writeCompactNullableString("v2-flexible")
            writeCompactBytes(byteArrayOf())
            writeCompactBytes(byteArrayOf(0xCA.toByte(), 0xFE.toByte()))
            writeCompactNullableBytes(null)
            writeCompactNullableBytes(byteArrayOf(0x01, 0x02, 0x03))
            writeCompactArray(listOf("p0", "p1", "p2")) { item -> writeCompactString(item) }
            writeCompactNullableArray<Int>(null) { value -> writeInt32(value) }
        }

        val reader = BinaryReader(writer.toByteArray())
        assertEquals("hello", reader.readString())
        assertNull(reader.readNullableString())
        assertEquals("", reader.readNullableString())
        assertEquals("kafka-cli", reader.readNullableString())
        assertEquals("", reader.readCompactString())
        assertEquals(" __cluster_metadata ", reader.readCompactString())
        assertNull(reader.readCompactNullableString())
        assertEquals("v2-flexible", reader.readCompactNullableString())
        assertContentEquals(byteArrayOf(), reader.readCompactBytes())
        assertContentEquals(byteArrayOf(0xCA.toByte(), 0xFE.toByte()), reader.readCompactBytes())
        assertNull(reader.readCompactNullableBytes())
        assertContentEquals(byteArrayOf(0x01, 0x02, 0x03), reader.readCompactNullableBytes())
        assertEquals(listOf("p0", "p1", "p2"), reader.readCompactArray { readCompactString() })
        assertNull(reader.readCompactNullableArray { readInt32() })
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `encodes decodes skips and encapsulates TAG_BUFFER immutably`() {
        val rawInput = byteArrayOf(0x10, 0x20)
        val fieldA = TaggedField(tag = 0u, data = rawInput)
        val fieldB = TaggedField(tag = 7u, data = byteArrayOf())

        // Mutating original input or defensive copy must not mutate TaggedField
        rawInput[0] = 0x7F
        fieldA.toByteArray()[1] = 0x7F
        assertContentEquals(byteArrayOf(0x10, 0x20), fieldA.toByteArray())

        val bytes = BinaryWriter().apply {
            writeEmptyTagBuffer()
            writeTagBuffer(listOf(fieldA, fieldB))
            writeTagBuffer(listOf(fieldA))
            writeInt32(42)
        }.toByteArray()

        assertEquals(0x00.toByte(), bytes[0])

        val reader = BinaryReader(bytes)
        assertTrue(reader.readTagBuffer().isEmpty())
        val decodedFields = reader.readTagBuffer()
        assertEquals(listOf(fieldA, fieldB), decodedFields)
        assertEquals(fieldA.hashCode(), decodedFields[0].hashCode())
        reader.skipTagBuffer()
        assertEquals(42, reader.readInt32())
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `supports size-prefixed framing and bounded sub-slices without corrupting surrounding bytes`() {
        val framed = BinaryWriter().apply {
            writeSizePrefixed {
                writeInt16(18)
                writeInt32(99)
            }
            writeInt16(7)
        }.toByteArray()

        val reader = BinaryReader(framed)
        val frameLength = reader.readInt32()
        assertEquals(6, frameLength)

        val frameSlice = reader.slice(frameLength)
        assertEquals(18.toShort(), frameSlice.readInt16())
        assertEquals(99, frameSlice.readInt32())
        assertEquals(0, frameSlice.remaining)

        assertEquals(7.toShort(), reader.readInt16())
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `rejects truncated frames malformed varints invalid lengths and allocation DoS attempts`() {
        // 1. Buffer underflow on fixed primitives
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(byteArrayOf(0x01, 0x02, 0x03)).readInt32()
        }
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(ByteArray(15)).readUuid()
        }

        // 2. Truncated unsigned varint (continuation bit set at EOF)
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(byteArrayOf(0x80.toByte())).readUnsignedVarint()
        }

        // 3. Overlong unsigned varint (> 5 bytes / overflow > 32 bits)
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(
                byteArrayOf(
                    0x80.toByte(),
                    0x80.toByte(),
                    0x80.toByte(),
                    0x80.toByte(),
                    0x80.toByte(),
                    0x01,
                ),
            ).readUnsignedVarint()
        }
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(
                byteArrayOf(
                    0xFF.toByte(),
                    0xFF.toByte(),
                    0xFF.toByte(),
                    0xFF.toByte(),
                    0x10,
                ),
            ).readUnsignedVarint()
        }

        // 4. Overlong varlong (> 10 bytes)
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(ByteArray(11) { 0x80.toByte() }).readVarlong()
        }

        // 5. Invalid STRING / NULLABLE_STRING length (< 0 / < -1 / > remaining)
        assertFailsWith<ProtocolDecodeException> {
            val negativeString = BinaryWriter().apply { writeInt16(-1) }.toByteArray()
            BinaryReader(negativeString).readString()
        }
        assertFailsWith<ProtocolDecodeException> {
            val badNullable = BinaryWriter().apply { writeInt16(-2) }.toByteArray()
            BinaryReader(badNullable).readNullableString()
        }
        assertFailsWith<ProtocolDecodeException> {
            val truncatedNullable = BinaryWriter().apply {
                writeInt16(10)
                writeBytes(byteArrayOf(0x41, 0x42))
            }.toByteArray()
            BinaryReader(truncatedNullable).readNullableString()
        }

        // 6. Non-nullable COMPACT_STRING / COMPACT_BYTES / COMPACT_ARRAY with N = 0 (null marker)
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(byteArrayOf(0x00)).readCompactString()
        }
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(byteArrayOf(0x00)).readCompactBytes()
        }
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(byteArrayOf(0x00)).readCompactArray { readInt8() }
        }

        // 7. DoS / OOM protection: huge COMPACT_STRING, COMPACT_BYTES, COMPACT_ARRAY, or TAG_BUFFER on tiny frame
        val maliciousLengthHeader = BinaryWriter().apply {
            writeUnsignedVarint(Int.MAX_VALUE.toUInt())
        }.toByteArray()

        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(maliciousLengthHeader).readCompactString()
        }
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(maliciousLengthHeader).readCompactBytes()
        }
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(maliciousLengthHeader).readCompactArray { readInt8() }
        }
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(maliciousLengthHeader).readTagBuffer()
        }
        assertFailsWith<ProtocolDecodeException> {
            BinaryReader(maliciousLengthHeader).skipTagBuffer()
        }
    }
}
