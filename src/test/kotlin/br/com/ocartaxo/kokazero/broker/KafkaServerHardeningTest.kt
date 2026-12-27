package br.com.ocartaxo.kokazero.broker

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.DataInputStream
import java.io.DataOutputStream
import java.net.Socket
import java.nio.ByteBuffer
import java.nio.file.Path
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class KafkaServerHardeningTest {

    @Test
    fun `closes partial header and drip-feed Slowloris attackers immediately via requestFrameTimeoutMs`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val metrics = BrokerMetrics()
        val config = BrokerConfig(
            port = 0,
            logDir = tempDir,
            requestFrameTimeoutMs = 150L,
            connectionsMaxIdleMs = 5_000L,
        )
        val router = RequestRouter.withDefaultApiVersions(emptyList(), metrics = metrics)
        val server = KafkaServer(config, router, metrics = metrics)
        server.start()

        try {
            // 1. Partial 4-byte length prefix then stall
            Socket("127.0.0.1", server.boundPort).use { sock ->
                sock.soTimeout = 2_000
                val out = sock.getOutputStream()
                val inp = sock.getInputStream()
                val t0 = System.nanoTime()
                out.write(byteArrayOf(0x00, 0x00))
                out.flush()

                val eof = inp.read()
                val elapsedMs = (System.nanoTime() - t0) / 1_000_000L
                assertEquals(-1, eof, "Expected immediate EOF on Slowloris partial header")
                assertTrue(elapsedMs < 1_000L, "Expected closure near 150ms, took ${elapsedMs}ms")
            }

            // 2. Drip-feed attack: valid 4-byte length (1024 B) then 1 byte every 50 ms (must NOT reset frame timer)
            Socket("127.0.0.1", server.boundPort).use { sock ->
                sock.soTimeout = 2_000
                val out = sock.getOutputStream()
                val inp = sock.getInputStream()
                val lenPrefix = ByteBuffer.allocate(4).putInt(1024).array()
                val t0 = System.nanoTime()
                out.write(lenPrefix)
                out.flush()

                val dripJob = async(Dispatchers.IO) {
                    repeat(40) {
                        val sent = runCatching {
                            out.write(0x41)
                            out.flush()
                        }.isSuccess
                        if (!sent) return@async
                        delay(50)
                    }
                }
                val eof = runCatching { inp.read() }.getOrDefault(-1)
                val elapsedMs = (System.nanoTime() - t0) / 1_000_000L
                dripJob.cancel()
                assertEquals(-1, eof, "Expected server to close drip-feed Slowloris connection")
                assertTrue(elapsedMs < 1_000L, "Drip-feed Slowloris stayed open too long: ${elapsedMs}ms")
            }

            var waitMs = 0
            while (server.inFlightRequestBytes() > 0L && waitMs < 500) {
                delay(10)
                waitMs += 10
            }

            assertEquals(2L, metrics.slowlorisTimeoutsCount())
            assertEquals(0L, metrics.idleConnectionClosuresCount())
            assertEquals(0L, server.inFlightRequestBytes())
            println(
                "[T2.3-SLOWLORIS] slowlorisTimeouts=${metrics.slowlorisTimeoutsCount()} " +
                    "idleClosures=${metrics.idleConnectionClosuresCount()} inFlightBytes=${server.inFlightRequestBytes()}",
            )
        } finally {
            server.stop()
        }
    }

    @Test
    fun `closes idle connections after connectionsMaxIdleMs without inflating slowlorisTimeouts`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val metrics = BrokerMetrics()
        val config = BrokerConfig(
            port = 0,
            logDir = tempDir,
            connectionsMaxIdleMs = 150L,
            requestFrameTimeoutMs = 5_000L,
        )
        val router = RequestRouter.withDefaultApiVersions(emptyList(), metrics = metrics)
        val server = KafkaServer(config, router, metrics = metrics)
        server.start()

        try {
            Socket("127.0.0.1", server.boundPort).use { sock ->
                sock.soTimeout = 2_000
                val t0 = System.nanoTime()
                val eof = sock.getInputStream().read()
                val elapsedMs = (System.nanoTime() - t0) / 1_000_000L
                assertEquals(-1, eof, "Expected EOF after idle timeout")
                assertTrue(elapsedMs < 1_000L, "Expected idle close near 150ms, took ${elapsedMs}ms")
            }

            assertEquals(1L, metrics.idleConnectionClosuresCount())
            assertEquals(0L, metrics.slowlorisTimeoutsCount())
            println(
                "[T2.3-IDLE] idleClosures=${metrics.idleConnectionClosuresCount()} " +
                    "slowlorisTimeouts=${metrics.slowlorisTimeoutsCount()}",
            )
        } finally {
            server.stop()
        }
    }

    @Test
    fun `enforces maxConnections limit and frees slots cleanly on disconnect`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val metrics = BrokerMetrics()
        val config = BrokerConfig(
            port = 0,
            logDir = tempDir,
            maxConnections = 2,
            connectionsMaxIdleMs = 10_000L,
        )
        val router = RequestRouter.withDefaultApiVersions(emptyList(), metrics = metrics)
        val server = KafkaServer(config, router, metrics = metrics)
        server.start()

        try {
            val s1 = Socket("127.0.0.1", server.boundPort)
            val s2 = Socket("127.0.0.1", server.boundPort)
            try {
                // Establish s1 and s2 via ApiVersions so both permits are actively held
                assertValidApiVersionsRoundTrip(s1, correlationId = 1)
                assertValidApiVersionsRoundTrip(s2, correlationId = 2)
                assertEquals(2L, metrics.snapshot().use.activeConnections)

                // 3rd connection must be rejected immediately
                Socket("127.0.0.1", server.boundPort).use { rejected ->
                    rejected.soTimeout = 1_500
                    val res = runCatching {
                        rejected.getOutputStream().write(buildApiVersionsV4Frame(3))
                        rejected.getOutputStream().flush()
                        rejected.getInputStream().read()
                    }.getOrDefault(-1)
                    assertEquals(-1, res, "Expected excess connection beyond maxConnections=2 to close immediately")
                }

                var waitedMs = 0
                while (metrics.rejectedConnectionsCount() == 0L && waitedMs < 500) {
                    delay(10)
                    waitedMs += 10
                }
                assertTrue(metrics.rejectedConnectionsCount() >= 1L)
                assertTrue(metrics.snapshot().use.activeConnections <= 2L)

                // Free one slot and verify a new client succeeds
                s1.close()
                delay(40)
                Socket("127.0.0.1", server.boundPort).use { replacement ->
                    assertValidApiVersionsRoundTrip(replacement, correlationId = 4)
                }
            } finally {
                runCatching { s1.close() }
                runCatching { s2.close() }
            }
        } finally {
            server.stop()
        }
    }

    @Test
    fun `enforces queuedMaxRequestBytes global budget and recovers once stalled frame times out`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val metrics = BrokerMetrics()
        val config = BrokerConfig(
            port = 0,
            logDir = tempDir,
            maxRequestBytes = 2_048,
            queuedMaxRequestBytes = 2_048L,
            requestFrameTimeoutMs = 200L,
            connectionsMaxIdleMs = 5_000L,
        )
        val router = RequestRouter.withDefaultApiVersions(emptyList(), metrics = metrics)
        val server = KafkaServer(config, router, metrics = metrics)
        server.start()

        try {
            // Attacker claims full 2048-byte budget and stalls
            val attacker = Socket("127.0.0.1", server.boundPort)
            try {
                attacker.getOutputStream().write(ByteBuffer.allocate(4).putInt(2048).array())
                attacker.getOutputStream().flush()

                var waitedMs = 0
                while (server.inFlightRequestBytes() < 2048L && waitedMs < 500) {
                    delay(10)
                    waitedMs += 10
                }
                assertEquals(2048L, server.inFlightRequestBytes())

                // Healthy client queues behind full budget and succeeds as soon as attacker times out at ~200ms
                val healthyDeferred = async(Dispatchers.IO) {
                    Socket("127.0.0.1", server.boundPort).use { healthy ->
                        healthy.soTimeout = 3_000
                        assertValidApiVersionsRoundTrip(healthy, correlationId = 99)
                    }
                }
                healthyDeferred.await()

                assertEquals(1L, metrics.slowlorisTimeoutsCount())
                assertEquals(0L, server.inFlightRequestBytes())
            } finally {
                runCatching { attacker.close() }
            }
        } finally {
            server.stop()
        }
    }

    private fun assertValidApiVersionsRoundTrip(socket: Socket, correlationId: Int) {
        val out = DataOutputStream(socket.getOutputStream())
        val inp = DataInputStream(socket.getInputStream())
        out.write(buildApiVersionsV4Frame(correlationId))
        out.flush()
        val respLen = inp.readInt()
        assertTrue(respLen > 0)
        val payload = ByteArray(respLen)
        inp.readFully(payload)
        val reader = BinaryReader(payload)
        assertEquals(correlationId, reader.readInt32())
        assertEquals(ErrorCode.NONE.code, reader.readInt16())
    }

    private fun buildApiVersionsV4Frame(correlationId: Int): ByteArray =
        BinaryWriter().apply {
            writeSizePrefixed {
                RequestHeader(
                    apiKeyCode = ApiKey.API_VERSIONS.code,
                    apiVersion = 4,
                    correlationId = CorrelationId(correlationId),
                    clientId = "hardening-test",
                ).writeV2(this)
                writeCompactString("koka-hardening")
                writeCompactString("1.0")
                writeEmptyTagBuffer()
            }
        }.toByteArray()
}
