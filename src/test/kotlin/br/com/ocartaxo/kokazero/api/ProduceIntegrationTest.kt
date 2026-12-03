package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.TestLogFixtures
import br.com.ocartaxo.kokazero.storage.TopicName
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
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class ProduceIntegrationTest {

    @Test
    fun `advertises Produce v11 in ApiVersions and handles concurrent multi-topic multi-partition producers over TCP`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf("--port=0", "--log-dirs=$tempDir", "--flush-on-produce=false"),
            env = emptyMap(),
        )
        runtime.start()
        try {
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                // 1. Verify ApiVersions advertises PRODUCE (API Key 0) with max_version >= 11, then create topics
                aSocket(selector).tcp().connect("127.0.0.1", runtime.boundPort).use { setupSocket ->
                    val input = setupSocket.openReadChannel()
                    val output = setupSocket.openWriteChannel(autoFlush = true)

                    output.writeFully(
                        BinaryWriter().apply {
                            writeSizePrefixed {
                                RequestHeader(ApiKey.API_VERSIONS.code, 4, CorrelationId(1), "setup").writeV2(this)
                                writeCompactString("koka-producer")
                                writeCompactString("1.0")
                                writeEmptyTagBuffer()
                            }
                        }.toByteArray(),
                    )
                    val verReader = BinaryReader(readFrame(input))
                    ResponseHeader.readV0(verReader)
                    assertEquals(ErrorCode.NONE.code, verReader.readInt16())
                    val apiRanges = verReader.readCompactArray {
                        val key = readInt16()
                        val min = readInt16()
                        val max = readInt16()
                        skipTagBuffer()
                        key to (min to max)
                    }.toMap()

                    val produceRange = assertNotNull(apiRanges[ApiKey.PRODUCE.code])
                    assertTrue(produceRange.second >= 11, "Expected Produce max_version >= 11, got ${produceRange.second}")

                    // Create "orders" (2 partitions) and "metrics" (2 partitions)
                    output.writeFully(
                        BinaryWriter().apply {
                            writeSizePrefixed {
                                RequestHeader(ApiKey.CREATE_TOPICS.code, 7, CorrelationId(2), "setup").writeV2(this)
                                writeBytes(
                                    CreateTopicsApiTest.buildCreateTopicsRequestBody(
                                        topics = listOf(
                                            CreateTopicsApiTest.Companion.TopicSpec("orders", numPartitions = 2),
                                            CreateTopicsApiTest.Companion.TopicSpec("metrics", numPartitions = 2),
                                        ),
                                    ),
                                )
                            }
                        }.toByteArray(),
                    )
                    val created = CreateTopicsApiTest.decodeCreateTopicsPayload(7, 2, readFrame(input))
                    assertTrue(created.all { it.errorCode == ErrorCode.NONE.code })
                }

                // 2. Launch 16 concurrent TCP producer coroutines sending multi-topic, multi-partition, multi-record batches
                val producerCount = 16
                val produceResponses = (1..producerCount).map { worker ->
                    async(Dispatchers.IO) {
                        aSocket(selector).tcp().connect("127.0.0.1", runtime.boundPort).use { socket ->
                            val input = socket.openReadChannel()
                            val output = socket.openWriteChannel(autoFlush = true)
                            val correlation = 1_000 + worker

                            val produceFrame = BinaryWriter().apply {
                                writeSizePrefixed {
                                    RequestHeader(
                                        apiKeyCode = ApiKey.PRODUCE.code,
                                        apiVersion = 11,
                                        correlationId = CorrelationId(correlation),
                                        clientId = "producer-$worker",
                                    ).writeV2(this)
                                    writeBytes(
                                        ProduceApiTest.buildProduceRequestBody(
                                            topics = listOf(
                                                ProduceApiTest.Companion.TopicProduceSpec(
                                                    name = "orders",
                                                    partitions = listOf(
                                                        ProduceApiTest.Companion.PartitionProduceSpec(
                                                            partitionIndex = 0,
                                                            recordsBytes = TestLogFixtures.multiRecordBatch(
                                                                listOf("k-$worker-a" to "v-$worker-a", "k-$worker-b" to "v-$worker-b"),
                                                            ),
                                                        ),
                                                        ProduceApiTest.Companion.PartitionProduceSpec(
                                                            partitionIndex = 1,
                                                            recordsBytes = TestLogFixtures.singleRecordBatch(
                                                                key = "k-$worker",
                                                                value = "v-$worker",
                                                            ),
                                                        ),
                                                    ),
                                                ),
                                                ProduceApiTest.Companion.TopicProduceSpec(
                                                    name = "metrics",
                                                    partitions = listOf(
                                                        ProduceApiTest.Companion.PartitionProduceSpec(
                                                            partitionIndex = worker % 2,
                                                            recordsBytes = TestLogFixtures.singleRecordBatch(value = "m-$worker"),
                                                        ),
                                                    ),
                                                ),
                                            ),
                                        ),
                                    )
                                }
                            }.toByteArray()

                            output.writeFully(produceFrame)
                            ProduceApiTest.decodeProducePayload(
                                expectedCorrelationId = correlation,
                                payload = readFrame(input),
                            )
                        }
                    }
                }.awaitAll()

                // Verify orders-0 received 16 batches of 2 records -> baseOffsets [0, 2, 4, ..., 30]
                val ordersP0Offsets = produceResponses.map { topics ->
                    val p0 = topics.first { it.name == "orders" }.partitions.first { it.partitionIndex == 0 }
                    assertEquals(ErrorCode.NONE.code, p0.errorCode)
                    assertEquals(-1L, p0.logAppendTimeMs)
                    assertEquals(0L, p0.logStartOffset)
                    p0.baseOffset
                }.sorted()
                assertEquals((0 until producerCount).map { it * 2L }, ordersP0Offsets)

                // Verify orders-1 received 16 batches of 1 record -> baseOffsets [0, 1, 2, ..., 15]
                val ordersP1Offsets = produceResponses.map { topics ->
                    val p1 = topics.first { it.name == "orders" }.partitions.first { it.partitionIndex == 1 }
                    assertEquals(ErrorCode.NONE.code, p1.errorCode)
                    p1.baseOffset
                }.sorted()
                assertEquals((0 until producerCount).map { it.toLong() }, ordersP1Offsets)

                // Verify on-disk segments match exact record count
                val storedOrdersP0 = runtime.logStore.read(TopicName("orders"), PartitionId(0), LogOffset(0L), 10_000_000)
                val allOrdersP0Records = RecordBatchCodec.decodeAllBatches(storedOrdersP0.recordsBytes).flatMap { it.records }
                assertEquals(producerCount * 2, allOrdersP0Records.size)
            }
        } finally {
            runtime.shutdown()
        }
    }

    private suspend fun readFrame(input: io.ktor.utils.io.ByteReadChannel): ByteArray {
        val len = input.readInt()
        val buf = ByteArray(len)
        input.readFully(buf, 0, len)
        return buf
    }
}
