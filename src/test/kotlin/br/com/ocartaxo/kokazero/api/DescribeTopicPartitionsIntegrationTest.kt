package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.readInt
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class DescribeTopicPartitionsIntegrationTest {

    @Test
    fun `advertises DescribeTopicPartitions v0 in ApiVersions and serves metadata persisted across restart over TCP`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val eventsId = UUID.fromString("12345678-1234-1234-1234-123456789abc")

        // First broker boot: register topic in __cluster_metadata and shut down
        val firstRuntime = BrokerRuntime.bootstrap(
            args = arrayOf("--port=0", "--log-dirs=$tempDir", "--flush-on-produce=true"),
            env = emptyMap(),
        )
        firstRuntime.start()
        firstRuntime.metadata.registerTopic(
            name = TopicName("events"),
            topicId = eventsId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), eventsId, leaderId = 0, leaderEpoch = 0, replicas = listOf(0), isr = listOf(0)),
                PartitionMetadata(PartitionId(1), eventsId, leaderId = 0, leaderEpoch = 0, replicas = listOf(0), isr = listOf(0)),
            ),
        )
        firstRuntime.shutdown()

        // Second broker boot: replays __cluster_metadata-0 automatically on start()
        val restartedRuntime = BrokerRuntime.bootstrap(
            args = arrayOf("--port=0", "--log-dirs=$tempDir"),
            env = emptyMap(),
        )
        restartedRuntime.start()
        try {
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", restartedRuntime.boundPort).use { socket ->
                    val input = socket.openReadChannel()
                    val output = socket.openWriteChannel(autoFlush = true)

                    // 1. Verify ApiVersions v4 advertises DESCRIBE_TOPIC_PARTITIONS (75, 0..0)
                    val apiVersionsFrame = BinaryWriter().apply {
                        writeSizePrefixed {
                            RequestHeader(
                                apiKeyCode = ApiKey.API_VERSIONS.code,
                                apiVersion = 4,
                                correlationId = CorrelationId(1),
                                clientId = "tcp-client",
                            ).writeV2(this)
                            writeCompactString("koka-tcp")
                            writeCompactString("1.0")
                            writeEmptyTagBuffer()
                        }
                    }.toByteArray()
                    output.writeFully(apiVersionsFrame)

                    val apiVerResp = readFrame(input)
                    val apiVerReader = BinaryReader(apiVerResp)
                    assertEquals(CorrelationId(1), ResponseHeader.readV0(apiVerReader).correlationId)
                    assertEquals(ErrorCode.NONE.code, apiVerReader.readInt16())
                    val advertised = apiVerReader.readCompactArray {
                        val k = readInt16()
                        val min = readInt16()
                        val max = readInt16()
                        skipTagBuffer()
                        Triple(k, min, max)
                    }
                    assertTrue(
                        advertised.contains(Triple(ApiKey.DESCRIBE_TOPIC_PARTITIONS.code, 0.toShort(), 0.toShort())),
                    )

                    // 2. Describe ["unknown", "events"] over TCP -> returned sorted ["events", "unknown"]
                    val describeFrame = BinaryWriter().apply {
                        writeSizePrefixed {
                            RequestHeader(
                                apiKeyCode = ApiKey.DESCRIBE_TOPIC_PARTITIONS.code,
                                apiVersion = 0,
                                correlationId = CorrelationId(2),
                                clientId = "tcp-client",
                            ).writeV2(this)
                            writeBytes(
                                DescribeTopicPartitionsApiTest.buildDescribeRequestBody(
                                    topicNames = listOf("unknown", "events"),
                                ),
                            )
                        }
                    }.toByteArray()
                    output.writeFully(describeFrame)

                    val descResp = readFrame(input)
                    val descReader = BinaryReader(descResp)
                    assertEquals(CorrelationId(2), ResponseHeader.readV1(descReader).correlationId)
                    assertEquals(0, descReader.readInt32()) // throttle_time_ms

                    val topics = descReader.readCompactArray {
                        DescribeTopicPartitionsApiTest.DecodedDescribedTopic.readFrom(this)
                    }
                    assertEquals(listOf("events", "unknown"), topics.map { it.name })
                    assertEquals(ErrorCode.NONE.code, topics[0].errorCode)
                    assertEquals(eventsId, topics[0].topicId)
                    assertEquals(listOf(0, 1), topics[0].partitions.map { it.partitionIndex })

                    assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code, topics[1].errorCode)
                    assertEquals(UUID(0L, 0L), topics[1].topicId)
                    assertEquals((-1).toByte(), descReader.readInt8())
                }
            }
        } finally {
            restartedRuntime.shutdown()
        }
    }

    private suspend fun readFrame(input: io.ktor.utils.io.ByteReadChannel): ByteArray {
        val len = input.readInt()
        val buf = ByteArray(len)
        input.readFully(buf, 0, len)
        return buf
    }
}
