package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.readInt
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

class TopicManagementIntegrationTest {

    @Test
    fun `handles concurrent CreateTopics races persists across broker restart and serves Metadata and DescribeTopicPartitions`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val createdPaymentsId: UUID

        // Phase 1: Boot broker, verify ApiVersions, run concurrent CreateTopics race, then shut down
        val firstRuntime = BrokerRuntime.bootstrap(
            args = arrayOf("--broker-id=2", "--port=0", "--log-dirs=$tempDir", "--flush-on-produce=true"),
            env = emptyMap(),
        )
        firstRuntime.start()
        try {
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                // Verify ApiVersions advertises METADATA(3), CREATE_TOPICS(19), and DESCRIBE_TOPIC_PARTITIONS(75)
                aSocket(selector).tcp().connect("127.0.0.1", firstRuntime.boundPort).use { socket ->
                    val input = socket.openReadChannel()
                    val output = socket.openWriteChannel(autoFlush = true)
                    output.writeFully(
                        BinaryWriter().apply {
                            writeSizePrefixed {
                                RequestHeader(ApiKey.API_VERSIONS.code, 4, CorrelationId(1), "e2e").writeV2(this)
                                writeCompactString("koka-e2e")
                                writeCompactString("1.0")
                                writeEmptyTagBuffer()
                            }
                        }.toByteArray(),
                    )
                    val reader = BinaryReader(readFrame(input))
                    ResponseHeader.readV0(reader)
                    assertEquals(ErrorCode.NONE.code, reader.readInt16())
                    val keys = reader.readCompactArray {
                        val k = readInt16()
                        val min = readInt16()
                        val max = readInt16()
                        skipTagBuffer()
                        k to (min..max)
                    }.toMap()

                    assertEquals(9.toShort()..12.toShort(), keys[ApiKey.METADATA.code])
                    assertEquals(5.toShort()..7.toShort(), keys[ApiKey.CREATE_TOPICS.code])
                    assertEquals(0.toShort()..0.toShort(), keys[ApiKey.DESCRIBE_TOPIC_PARTITIONS.code])
                }

                // 16 concurrent coroutines race to create shared topic "payments" (3 partitions) + unique "worker-N"
                val raceResults = (1..16).map { worker ->
                    async(Dispatchers.IO) {
                        aSocket(selector).tcp().connect("127.0.0.1", firstRuntime.boundPort).use { socket ->
                            val input = socket.openReadChannel()
                            val output = socket.openWriteChannel(autoFlush = true)

                            val correlation = 100 + worker
                            val frame = BinaryWriter().apply {
                                writeSizePrefixed {
                                    RequestHeader(
                                        apiKeyCode = ApiKey.CREATE_TOPICS.code,
                                        apiVersion = 7,
                                        correlationId = CorrelationId(correlation),
                                        clientId = "worker-$worker",
                                    ).writeV2(this)
                                    writeBytes(
                                        CreateTopicsApiTest.buildCreateTopicsRequestBody(
                                            topics = listOf(
                                                CreateTopicsApiTest.Companion.TopicSpec("payments", numPartitions = 3),
                                                CreateTopicsApiTest.Companion.TopicSpec("worker-$worker", numPartitions = 1),
                                            ),
                                        ),
                                    )
                                }
                            }.toByteArray()

                            output.writeFully(frame)
                            CreateTopicsApiTest.decodeCreateTopicsPayload(
                                version = 7,
                                expectedCorrelationId = correlation,
                                payload = readFrame(input),
                            )
                        }
                    }
                }.awaitAll()

                val paymentsOutcomes = raceResults.map { list -> list.first { it.name == "payments" } }
                val winners = paymentsOutcomes.filter { it.errorCode == ErrorCode.NONE.code }
                val duplicates = paymentsOutcomes.filter { it.errorCode == ErrorCode.TOPIC_ALREADY_EXISTS.code }

                assertEquals(1, winners.size, "Exactly one racer must create 'payments'")
                assertEquals(15, duplicates.size, "All other 15 racers must receive TOPIC_ALREADY_EXISTS")
                createdPaymentsId = winners.single().topicId
                assertNotEquals(UUID(0L, 0L), createdPaymentsId)

                // Every unique worker topic must succeed
                val workerOutcomes = raceResults.map { list -> list.first { it.name.startsWith("worker-") } }
                assertTrue(workerOutcomes.all { it.errorCode == ErrorCode.NONE.code })
            }
        } finally {
            firstRuntime.shutdown()
        }

        // Phase 2: Restart broker over same logDir and query via both Metadata v12 and DescribeTopicPartitions v0
        val secondRuntime = BrokerRuntime.bootstrap(
            args = arrayOf("--broker-id=2", "--port=0", "--log-dirs=$tempDir"),
            env = emptyMap(),
        )
        secondRuntime.start()
        try {
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", secondRuntime.boundPort).use { socket ->
                    val input = socket.openReadChannel()
                    val output = socket.openWriteChannel(autoFlush = true)

                    // 1. Metadata v12 for all topics (topics = null)
                    output.writeFully(
                        BinaryWriter().apply {
                            writeSizePrefixed {
                                RequestHeader(ApiKey.METADATA.code, 12, CorrelationId(500), "e2e").writeV2(this)
                                writeBytes(MetadataApiTest.buildMetadataRequestBody(version = 12, topics = null))
                            }
                        }.toByteArray(),
                    )
                    val metaResp = MetadataApiTest.decodeMetadataPayload(
                        version = 12,
                        expectedCorrelationId = 500,
                        payload = readFrame(input),
                    )

                    assertEquals(listOf(Triple(2, "127.0.0.1", secondRuntime.boundPort)), metaResp.brokers)
                    assertEquals(2, metaResp.controllerId)
                    // 1 "payments" + 16 "worker-N" = 17 topics persisted across restart
                    assertEquals(17, metaResp.topics.size)
                    val paymentsMeta = metaResp.topics.first { it.name == "payments" }
                    assertEquals(createdPaymentsId, paymentsMeta.topicId)
                    assertEquals(listOf(0, 1, 2), paymentsMeta.partitionIndices)

                    // 2. DescribeTopicPartitions v0 for "payments"
                    output.writeFully(
                        BinaryWriter().apply {
                            writeSizePrefixed {
                                RequestHeader(
                                    ApiKey.DESCRIBE_TOPIC_PARTITIONS.code,
                                    0,
                                    CorrelationId(501),
                                    "e2e",
                                ).writeV2(this)
                                writeBytes(DescribeTopicPartitionsApiTest.buildDescribeRequestBody(listOf("payments")))
                            }
                        }.toByteArray(),
                    )
                    val descReader = BinaryReader(readFrame(input))
                    assertEquals(CorrelationId(501), ResponseHeader.readV1(descReader).correlationId)
                    descReader.readInt32() // throttle_time_ms
                    val described = descReader.readCompactArray {
                        DescribeTopicPartitionsApiTest.DecodedDescribedTopic.readFrom(this)
                    }
                    assertEquals(1, described.size)
                    assertEquals(createdPaymentsId, described[0].topicId)
                    assertEquals(listOf(0, 1, 2), described[0].partitions.map { it.partitionIndex })
                }
            }
        } finally {
            secondRuntime.shutdown()
        }
    }

    private suspend fun readFrame(input: io.ktor.utils.io.ByteReadChannel): ByteArray {
        val len = input.readInt()
        val buf = ByteArray(len)
        input.readFully(buf, 0, len)
        return buf
    }
}
