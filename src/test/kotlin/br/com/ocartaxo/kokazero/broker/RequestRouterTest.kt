package br.com.ocartaxo.kokazero.broker

import br.com.ocartaxo.kokazero.api.ApiVersionsApi
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.ProtocolDecodeException
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class RequestRouterTest {

    @Test
    fun `routes ApiVersions v4 frame and prefixes exact message_size`() = runTest {
        val router = RequestRouter.withDefaultApiVersions(emptyList())

        val requestPayload = BinaryWriter().apply {
            RequestHeader(
                apiKeyCode = ApiKey.API_VERSIONS.code,
                apiVersion = 4,
                correlationId = CorrelationId(0x12345678),
                clientId = "router-spec",
            ).writeV2(this)
            writeCompactString("koka-cli")
            writeCompactString("0.1.0")
            writeEmptyTagBuffer()
        }.toByteArray()

        val framedResponse = router.route(requestPayload)
        val reader = BinaryReader(framedResponse)

        val messageSize = reader.readInt32()
        assertEquals(framedResponse.size - 4, messageSize)
        assertEquals(0x12345678, reader.readInt32())
        assertEquals(ErrorCode.NONE.code, reader.readInt16())
    }

    @Test
    fun `returns UNSUPPORTED_VERSION for unknown or unregistered ApiKey`() = runTest {
        val router = RequestRouter(listOf(ApiVersionsApi()))

        val unknownApiPayload = BinaryWriter().apply {
            RequestHeader(
                apiKeyCode = 999,
                apiVersion = 0,
                correlationId = CorrelationId(55),
                clientId = "probe",
            ).writeV1(this)
        }.toByteArray()

        val framedResponse = router.route(unknownApiPayload)
        val reader = BinaryReader(framedResponse)

        val messageSize = reader.readInt32()
        assertEquals(framedResponse.size - 4, messageSize)
        assertEquals(55, reader.readInt32())
        assertEquals(ErrorCode.UNSUPPORTED_VERSION.code, reader.readInt16())
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `throws ProtocolDecodeException on truncated header`() = runTest {
        val router = RequestRouter.withDefaultApiVersions(emptyList())
        assertFailsWith<ProtocolDecodeException> {
            router.route(byteArrayOf(0x00, 0x12, 0x00))
        }
    }
}
