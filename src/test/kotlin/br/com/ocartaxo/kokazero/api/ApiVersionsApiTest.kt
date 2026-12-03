package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.ProtocolDecodeException
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class ApiVersionsApiTest {

    private val api = ApiVersionsApi(
        supportedApis = listOf(
            ApiVersionRange(ApiKey.API_VERSIONS, minVersion = 0, maxVersion = 4),
        ),
    )

    @Test
    fun `handles ApiVersions v0 with legacy array and without throttle_time_ms`() = runTest {
        val header = RequestHeader(
            apiKeyCode = ApiKey.API_VERSIONS.code,
            apiVersion = 0,
            correlationId = CorrelationId(101),
            clientId = "test-v0",
        )

        val responseBytes = encodeResponse(api.handle(header, BinaryReader(ByteArray(0))))
        val reader = BinaryReader(responseBytes)

        assertEquals(CorrelationId(101), ResponseHeader.readV0(reader).correlationId)
        assertEquals(ErrorCode.NONE.code, reader.readInt16())

        val entries = reader.readArray(minElementBytes = 6) {
            Triple(readInt16(), readInt16(), readInt16())
        }
        assertEquals(listOf(Triple(ApiKey.API_VERSIONS.code, 0.toShort(), 4.toShort())), entries)
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `handles ApiVersions v1 and v2 with legacy array plus throttle_time_ms`() = runTest {
        for (version in listOf<Short>(1, 2)) {
            val header = RequestHeader(
                apiKeyCode = ApiKey.API_VERSIONS.code,
                apiVersion = version,
                correlationId = CorrelationId(200 + version),
                clientId = "test-legacy",
            )

            val responseBytes = encodeResponse(api.handle(header, BinaryReader(ByteArray(0))))
            val reader = BinaryReader(responseBytes)

            assertEquals(CorrelationId(200 + version), ResponseHeader.readV0(reader).correlationId)
            assertEquals(ErrorCode.NONE.code, reader.readInt16())

            val entries = reader.readArray(minElementBytes = 6) {
                Triple(readInt16(), readInt16(), readInt16())
            }
            assertEquals(listOf(Triple(ApiKey.API_VERSIONS.code, 0.toShort(), 4.toShort())), entries)
            assertEquals(0, reader.readInt32()) // throttle_time_ms
            assertEquals(0, reader.remaining)
        }
    }

    @Test
    fun `handles ApiVersions v3 and v4 flexible request and encodes ResponseHeader v0 with compact array`() = runTest {
        for (version in listOf<Short>(3, 4)) {
            val header = RequestHeader(
                apiKeyCode = ApiKey.API_VERSIONS.code,
                apiVersion = version,
                correlationId = CorrelationId(300 + version),
                clientId = "koka-client",
            )
            val bodyBytes = BinaryWriter().apply {
                writeCompactString("koka-test-client")
                writeCompactString("1.0.0")
                writeEmptyTagBuffer()
            }.toByteArray()

            val responseBytes = encodeResponse(api.handle(header, BinaryReader(bodyBytes)))
            val reader = BinaryReader(responseBytes)

            // ApiVersions ALWAYS uses ResponseHeader v0 (correlation_id only)
            assertEquals(CorrelationId(300 + version), ResponseHeader.readV0(reader).correlationId)
            assertEquals(ErrorCode.NONE.code, reader.readInt16())

            val entries = reader.readCompactArray(minElementBytes = 7) {
                val key = readInt16()
                val min = readInt16()
                val max = readInt16()
                assertTrue(readTagBuffer().isEmpty())
                Triple(key, min, max)
            }
            assertEquals(listOf(Triple(ApiKey.API_VERSIONS.code, 0.toShort(), 4.toShort())), entries)
            assertEquals(0, reader.readInt32()) // throttle_time_ms
            assertTrue(reader.readTagBuffer().isEmpty())
            assertEquals(0, reader.remaining)
        }
    }

    @Test
    fun `returns UNSUPPORTED_VERSION 35 for versions below 0 or above 4 without failing on unknown future body`() = runTest {
        for (invalidVersion in listOf<Short>(-1, 5, 42, 999)) {
            val header = RequestHeader(
                apiKeyCode = ApiKey.API_VERSIONS.code,
                apiVersion = invalidVersion,
                correlationId = CorrelationId(777),
                clientId = "future-client",
            )
            val arbitraryFutureBody = byteArrayOf(0x01, 0x02, 0x03, 0x04)

            val responseBytes = encodeResponse(api.handle(header, BinaryReader(arbitraryFutureBody)))
            val reader = BinaryReader(responseBytes)

            assertEquals(CorrelationId(777), ResponseHeader.readV0(reader).correlationId)
            assertEquals(ErrorCode.UNSUPPORTED_VERSION.code, reader.readInt16())

            val advertised = reader.readArray(minElementBytes = 6) {
                Triple(readInt16(), readInt16(), readInt16())
            }
            assertEquals(listOf(Triple(ApiKey.API_VERSIONS.code, 0.toShort(), 4.toShort())), advertised)
            assertEquals(0, reader.remaining)
        }
    }

    @Test
    fun `rejects malformed flexible v4 body when bytes are present but invalid`() = runTest {
        val header = RequestHeader(
            apiKeyCode = ApiKey.API_VERSIONS.code,
            apiVersion = 4,
            correlationId = CorrelationId(999),
            clientId = "bad-client",
        )
        // 0x00 is invalid for non-nullable COMPACT_STRING client_software_name
        val malformedBody = byteArrayOf(0x00)

        assertFailsWith<ProtocolDecodeException> {
            api.handle(header, BinaryReader(malformedBody))
        }
    }

    private fun encodeResponse(response: ApiResponse): ByteArray =
        BinaryWriter().apply {
            response.header.writeTo(this)
            response.writeBody(this)
        }.toByteArray()
}
