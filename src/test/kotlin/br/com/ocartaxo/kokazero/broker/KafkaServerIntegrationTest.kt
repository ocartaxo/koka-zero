package br.com.ocartaxo.kokazero.broker

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.readInt
import io.ktor.utils.io.writeByte
import io.ktor.utils.io.writeFully
import io.ktor.utils.io.writeInt
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class KafkaServerIntegrationTest {

    @Test
    fun `handles multiple sequential ApiVersions requests and fragmented TCP packets on a single connection`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val config = BrokerConfig(port = 0, logDir = tempDir)
        val router = RequestRouter.withDefaultApiVersions(emptyList())

        KafkaServer(config, router).useServer { server ->
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", server.boundPort).use { socket ->
                    val input = socket.openReadChannel()
                    val output = socket.openWriteChannel(autoFlush = false)

                    // 1. Send ApiVersions v4 fragmented byte-by-byte to prove full-frame TCP reassembly
                    val v4Frame = buildApiVersionsV4Frame(correlationId = 1001)
                    for (byte in v4Frame) {
                        output.writeByte(byte)
                        output.flush()
                    }
                    val resp1 = readResponseFrame(input)
                    assertApiVersionsResponse(resp1, expectedCorrelationId = 1001, expectedError = ErrorCode.NONE, flexible = true)

                    // 2. Send ApiVersions v0 on the SAME connection
                    val v0Frame = buildApiVersionsV0Frame(correlationId = 1002, apiVersion = 0)
                    output.writeFully(v0Frame)
                    output.flush()
                    val resp2 = readResponseFrame(input)
                    assertApiVersionsResponse(resp2, expectedCorrelationId = 1002, expectedError = ErrorCode.NONE, flexible = false)

                    // 3. Send unsupported ApiVersions v99 on the SAME connection
                    val unsupportedFrame = buildApiVersionsV4Frame(correlationId = 1003, apiVersion = 99)
                    output.writeFully(unsupportedFrame)
                    output.flush()
                    val resp3 = readResponseFrame(input)
                    assertApiVersionsResponse(
                        resp3,
                        expectedCorrelationId = 1003,
                        expectedError = ErrorCode.UNSUPPORTED_VERSION,
                        flexible = false,
                    )
                }
            }
        }
    }

    @Test
    fun `serves dozens of concurrent coroutine TCP clients without cross-talk`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val config = BrokerConfig(port = 0, logDir = tempDir)
        val router = RequestRouter.withDefaultApiVersions(emptyList())

        KafkaServer(config, router).useServer { server ->
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                val clients = (1..24).map { clientIndex ->
                    async(Dispatchers.IO) {
                        aSocket(selector).tcp().connect("127.0.0.1", server.boundPort).use { socket ->
                            val input = socket.openReadChannel()
                            val output = socket.openWriteChannel(autoFlush = false)

                            repeat(5) { round ->
                                val correlation = clientIndex * 1_000 + round
                                output.writeFully(buildApiVersionsV4Frame(correlationId = correlation))
                                output.flush()

                                val response = readResponseFrame(input)
                                assertApiVersionsResponse(
                                    response,
                                    expectedCorrelationId = correlation,
                                    expectedError = ErrorCode.NONE,
                                    flexible = true,
                                )
                            }
                        }
                    }
                }
                clients.awaitAll()
            }
        }
    }

    @Test
    fun `isolates oversized or malformed client payloads without affecting healthy clients or accept loop`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val config = BrokerConfig(port = 0, logDir = tempDir, maxRequestBytes = 128)
        val router = RequestRouter.withDefaultApiVersions(emptyList())

        KafkaServer(config, router).useServer { server ->
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                // Client A: malicious oversized message_size (100 MiB > 128 bytes)
                aSocket(selector).tcp().connect("127.0.0.1", server.boundPort).use { badSocket ->
                    val badInput = badSocket.openReadChannel()
                    val badOutput = badSocket.openWriteChannel(autoFlush = true)
                    badOutput.writeInt(100_000_000)

                    assertFailsWith<Throwable> {
                        badInput.readInt()
                    }
                }

                // Client B: negative message_size
                aSocket(selector).tcp().connect("127.0.0.1", server.boundPort).use { negativeSocket ->
                    val negInput = negativeSocket.openReadChannel()
                    val negOutput = negativeSocket.openWriteChannel(autoFlush = true)
                    negOutput.writeInt(-42)
                    assertFailsWith<Throwable> {
                        negInput.readInt()
                    }
                }

                // Client C: malformed protocol payload inside valid 12-byte frame
                // (declares clientId NULLABLE_STRING length = 50 on a 12-byte frame -> ProtocolDecodeException)
                aSocket(selector).tcp().connect("127.0.0.1", server.boundPort).use { corruptSocket ->
                    val corruptInput = corruptSocket.openReadChannel()
                    val corruptOutput = corruptSocket.openWriteChannel(autoFlush = true)
                    val corruptPayload = BinaryWriter().apply {
                        writeInt16(ApiKey.API_VERSIONS.code)
                        writeInt16(4)
                        writeInt32(999)
                        writeInt16(50) // claims 50 UTF-8 bytes, but only 2 bytes follow
                        writeInt16(0)
                    }.toByteArray()
                    corruptOutput.writeInt(corruptPayload.size)
                    corruptOutput.writeFully(corruptPayload)
                    assertFailsWith<Throwable> {
                        corruptInput.readInt()
                    }
                }

                // Client D: healthy client after all three failures must succeed seamlessly
                aSocket(selector).tcp().connect("127.0.0.1", server.boundPort).use { healthySocket ->
                    val input = healthySocket.openReadChannel()
                    val output = healthySocket.openWriteChannel(autoFlush = true)

                    output.writeFully(buildApiVersionsV4Frame(correlationId = 2026))
                    val response = readResponseFrame(input)
                    assertApiVersionsResponse(
                        response,
                        expectedCorrelationId = 2026,
                        expectedError = ErrorCode.NONE,
                        flexible = true,
                    )
                }
            }
        }
    }

    @Test
    fun `integrates lifecycle cleanly with BrokerRuntime start and shutdown`(@TempDir tempDir: Path) = runBlocking {
        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf("--port=0", "--log-dirs=$tempDir"),
            env = emptyMap(),
        )
        runtime.start()
        val boundPort = runtime.boundPort
        assertTrue(boundPort > 0)

        ActorSelectorManager(Dispatchers.IO).use { selector ->
            aSocket(selector).tcp().connect("127.0.0.1", boundPort).use { socket ->
                val input = socket.openReadChannel()
                val output = socket.openWriteChannel(autoFlush = true)
                output.writeFully(buildApiVersionsV4Frame(correlationId = 88))
                val resp = readResponseFrame(input)
                assertApiVersionsResponse(resp, expectedCorrelationId = 88, expectedError = ErrorCode.NONE, flexible = true)
            }
        }

        runtime.shutdown()
        assertFalse(runtime.isActive)
    }

    private fun buildApiVersionsV0Frame(correlationId: Int, apiVersion: Short = 0): ByteArray =
        BinaryWriter().apply {
            writeSizePrefixed {
                RequestHeader(
                    apiKeyCode = ApiKey.API_VERSIONS.code,
                    apiVersion = apiVersion,
                    correlationId = CorrelationId(correlationId),
                    clientId = "it-client",
                ).writeV1(this)
            }
        }.toByteArray()

    private fun buildApiVersionsV4Frame(correlationId: Int, apiVersion: Short = 4): ByteArray =
        BinaryWriter().apply {
            writeSizePrefixed {
                RequestHeader(
                    apiKeyCode = ApiKey.API_VERSIONS.code,
                    apiVersion = apiVersion,
                    correlationId = CorrelationId(correlationId),
                    clientId = "it-client",
                ).writeV2(this)
                writeCompactString("koka-it")
                writeCompactString("1.0")
                writeEmptyTagBuffer()
            }
        }.toByteArray()

    private suspend fun readResponseFrame(input: io.ktor.utils.io.ByteReadChannel): ByteArray {
        val messageSize = input.readInt()
        assertTrue(messageSize > 0, "Expected positive response message_size, got $messageSize")
        val payload = ByteArray(messageSize)
        input.readFully(payload, 0, messageSize)
        return payload
    }

    private fun assertApiVersionsResponse(
        payload: ByteArray,
        expectedCorrelationId: Int,
        expectedError: ErrorCode,
        flexible: Boolean,
    ) {
        val reader = BinaryReader(payload)
        assertEquals(expectedCorrelationId, reader.readInt32())
        assertEquals(expectedError.code, reader.readInt16())

        if (flexible) {
            val keys = reader.readCompactArray(minElementBytes = 7) {
                val key = readInt16()
                val min = readInt16()
                val max = readInt16()
                readTagBuffer()
                Triple(key, min, max)
            }
            assertTrue(keys.any { it.first == ApiKey.API_VERSIONS.code && it.second == 0.toShort() && it.third == 4.toShort() })
            assertEquals(0, reader.readInt32())
            assertTrue(reader.readTagBuffer().isEmpty())
        } else {
            val keys = reader.readArray(minElementBytes = 6) {
                Triple(readInt16(), readInt16(), readInt16())
            }
            assertTrue(keys.any { it.first == ApiKey.API_VERSIONS.code && it.second == 0.toShort() && it.third == 4.toShort() })
        }
        assertEquals(0, reader.remaining)
    }

    private suspend inline fun KafkaServer.useServer(block: (KafkaServer) -> Unit) {
        start()
        try {
            block(this)
        } finally {
            stop()
        }
    }
}
