package br.com.ocartaxo.kokazero

import br.com.ocartaxo.kokazero.api.CreateTopicsApiTest
import br.com.ocartaxo.kokazero.api.DescribeTopicPartitionsApiTest
import br.com.ocartaxo.kokazero.api.FetchApiTest
import br.com.ocartaxo.kokazero.api.MetadataApiTest
import br.com.ocartaxo.kokazero.api.ProduceApiTest
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.TestLogFixtures
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.readInt
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class BrokerEndToEndIntegrationTest {

    @Test
    fun `executes full lifecycle ApiVersions CreateTopics Metadata DescribeTopicPartitions concurrent Produce Fetch and Broker Restart`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        var ordersTopicId: UUID? = null

        // ==================== PHASE 1: Boot Broker #1, Create Topics, Produce & Fetch ====================
        val runtime1 = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--broker-id=0",
                "--port=0",
                "--log-dirs=$tempDir",
                "--flush-on-produce=true",
                "--metrics-interval-ms=200",
            ),
            env = emptyMap(),
        )
        runtime1.start()

        try {
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", runtime1.boundPort).use { adminSocket ->
                    val input = adminSocket.openReadChannel()
                    val output = adminSocket.openWriteChannel(autoFlush = true)

                    // 1. ApiVersions (v4) -> verify all 6 supported APIs
                    sendFrame(output) {
                        RequestHeader(ApiKey.API_VERSIONS.code, 4, CorrelationId(1), "e2e-admin").writeV2(this)
                        writeCompactString("koka-e2e-suite")
                        writeCompactString("1.0.0")
                        writeEmptyTagBuffer()
                    }
                    val verReader = BinaryReader(readFrame(input))
                    ResponseHeader.readV0(verReader)
                    assertEquals(ErrorCode.NONE.code, verReader.readInt16())
                    val advertised = verReader.readCompactArray {
                        val key = readInt16()
                        val min = readInt16()
                        val max = readInt16()
                        skipTagBuffer()
                        key to (min to max)
                    }.toMap()
                    assertTrue(advertised.getValue(ApiKey.PRODUCE.code).second >= 11)
                    assertTrue(advertised.getValue(ApiKey.FETCH.code).second >= 16)
                    assertTrue(advertised.getValue(ApiKey.METADATA.code).second >= 12)
                    assertTrue(advertised.getValue(ApiKey.API_VERSIONS.code).second >= 4)
                    assertTrue(advertised.getValue(ApiKey.CREATE_TOPICS.code).second >= 7)
                    assertEquals(0.toShort() to 0.toShort(), advertised.getValue(ApiKey.DESCRIBE_TOPIC_PARTITIONS.code))

                    // 2. CreateTopics (v7) -> create "orders" (2 partitions) and "audit" (1 partition)
                    sendFrame(output) {
                        RequestHeader(ApiKey.CREATE_TOPICS.code, 7, CorrelationId(2), "e2e-admin").writeV2(this)
                        writeBytes(
                            CreateTopicsApiTest.buildCreateTopicsRequestBody(
                                topics = listOf(
                                    CreateTopicsApiTest.Companion.TopicSpec("orders", numPartitions = 2),
                                    CreateTopicsApiTest.Companion.TopicSpec("audit", numPartitions = 1),
                                ),
                            ),
                        )
                    }
                    val created = CreateTopicsApiTest.decodeCreateTopicsPayload(7, 2, readFrame(input))
                    assertEquals(2, created.size)
                    assertTrue(created.all { it.errorCode == ErrorCode.NONE.code })
                    val resolvedOrdersId = created.first { it.name == "orders" }.topicId
                    ordersTopicId = resolvedOrdersId

                    // 3. Metadata (v12) & DescribeTopicPartitions (v0)
                    sendFrame(output) {
                        RequestHeader(ApiKey.METADATA.code, 12, CorrelationId(3), "e2e-admin").writeV2(this)
                        writeBytes(MetadataApiTest.buildMetadataRequestBody(version = 12, topics = null))
                    }
                    val meta = MetadataApiTest.decodeMetadataPayload(12, 3, readFrame(input))
                    assertEquals(runtime1.boundPort, meta.brokers.single().third)
                    assertEquals(listOf("audit", "orders"), meta.topics.map { it.name })

                    sendFrame(output) {
                        RequestHeader(
                            ApiKey.DESCRIBE_TOPIC_PARTITIONS.code,
                            0,
                            CorrelationId(4),
                            "e2e-admin",
                        ).writeV2(this)
                        writeBytes(
                            DescribeTopicPartitionsApiTest.buildDescribeRequestBody(
                                topicNames = listOf("orders", "audit"),
                            ),
                        )
                    }
                    val described = decodeDescribePayload(expectedCorrelationId = 4, payload = readFrame(input))
                    assertEquals(listOf("audit", "orders"), described.map { it.name })
                    assertEquals(resolvedOrdersId, described.first { it.name == "orders" }.topicId)
                }

                // 4. Concurrent Produce (v11) across 8 TCP connections into orders-0 and orders-1
                val resolvedOrdersId = assertNotNull(ordersTopicId)
                val producerWorkers = 8
                (1..producerWorkers).map { worker ->
                    async(Dispatchers.IO) {
                        aSocket(selector).tcp().connect("127.0.0.1", runtime1.boundPort).use { prodSocket ->
                            val input = prodSocket.openReadChannel()
                            val output = prodSocket.openWriteChannel(autoFlush = true)
                            val corr = 100 + worker

                            sendFrame(output) {
                                RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(corr), "prod-$worker").writeV2(this)
                                writeBytes(
                                    ProduceApiTest.buildProduceRequestBody(
                                        topics = listOf(
                                            ProduceApiTest.Companion.TopicProduceSpec(
                                                name = "orders",
                                                partitions = listOf(
                                                    ProduceApiTest.Companion.PartitionProduceSpec(
                                                        partitionIndex = 0,
                                                        recordsBytes = TestLogFixtures.multiRecordBatch(
                                                            listOf("k-$worker-1" to "p0-$worker-1", "k-$worker-2" to "p0-$worker-2"),
                                                        ),
                                                    ),
                                                    ProduceApiTest.Companion.PartitionProduceSpec(
                                                        partitionIndex = 1,
                                                        recordsBytes = TestLogFixtures.singleRecordBatch(
                                                            key = "k-$worker",
                                                            value = "p1-$worker",
                                                        ),
                                                    ),
                                                ),
                                            ),
                                        ),
                                    ),
                                )
                            }
                            val prodResp = ProduceApiTest.decodeProducePayload(corr, readFrame(input))
                            assertTrue(prodResp.single().partitions.all { it.errorCode == ErrorCode.NONE.code })
                        }
                    }
                }.awaitAll()

                // 5. Fetch (v16) from offset 0 and intermediate offset 6 before restart
                aSocket(selector).tcp().connect("127.0.0.1", runtime1.boundPort).use { consSocket ->
                    val input = consSocket.openReadChannel()
                    val output = consSocket.openWriteChannel(autoFlush = true)

                    sendFrame(output) {
                        RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(200), "e2e-consumer").writeV2(this)
                        writeBytes(
                            FetchApiTest.buildFetchRequestBody(
                                apiVersion = 16,
                                topics = listOf(
                                    FetchApiTest.Companion.TopicFetchSpec(
                                        topicId = resolvedOrdersId,
                                        partitions = listOf(
                                            FetchApiTest.Companion.PartitionFetchSpec(0, fetchOffset = 0L),
                                            FetchApiTest.Companion.PartitionFetchSpec(0, fetchOffset = 6L),
                                            FetchApiTest.Companion.PartitionFetchSpec(1, fetchOffset = 0L),
                                        ),
                                    ),
                                ),
                            ),
                        )
                    }
                    val fetchResp = FetchApiTest.decodeFetchPayload(200, readFrame(input))
                    val parts = fetchResp.responses.single().partitions
                    assertEquals(16L, parts[0].highWatermark)
                    val p0All = RecordBatchCodec.decodeAllBatches(assertNotNull(parts[0].recordsBytes))
                        .flatMap { it.records }
                    assertEquals(16, p0All.size)

                    val p0FromOffset6 = RecordBatchCodec.decodeAllBatches(assertNotNull(parts[1].recordsBytes))
                        .flatMap { it.records }
                    assertEquals(10, p0FromOffset6.size)

                    val p1All = RecordBatchCodec.decodeAllBatches(assertNotNull(parts[2].recordsBytes))
                        .flatMap { it.records }
                    assertEquals(8, p1All.size)
                }

                // Wait briefly for socket close cleanups and verify RED & USE metrics on Broker #1
                awaitZeroActiveConnections(runtime1)
                val snap1 = runtime1.metrics.snapshot()
                assertEquals(0L, snap1.use.activeConnections)
                assertTrue(snap1.use.totalConnectionsAccepted >= 10L)
                assertTrue(snap1.use.bytesRead > 0L)
                assertTrue(snap1.use.bytesWritten > 0L)
                assertTrue(snap1.use.storageBytesAppended > 0L)
                assertTrue(snap1.use.storageBytesRead > 0L)
                assertEquals(8L, snap1.redByApi.getValue(ApiKey.PRODUCE).requests)
                assertEquals(0L, snap1.redByApi.getValue(ApiKey.PRODUCE).errors)
                assertEquals(1L, snap1.redByApi.getValue(ApiKey.FETCH).requests)
            }
        } finally {
            runtime1.shutdown()
        }

        // ==================== PHASE 2: Restart Broker #2 on Same Disk Directory ====================
        val runtime2 = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--broker-id=0",
                "--port=0",
                "--log-dirs=$tempDir",
                "--flush-on-produce=true",
            ),
            env = emptyMap(),
        )
        runtime2.start()

        try {
            val persistedOrdersId = assertNotNull(ordersTopicId)
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", runtime2.boundPort).use { socket ->
                    val input = socket.openReadChannel()
                    val output = socket.openWriteChannel(autoFlush = true)

                    // 1. DescribeTopicPartitions (v0) after restart -> metadata replayed from __cluster_metadata-0!
                    sendFrame(output) {
                        RequestHeader(
                            ApiKey.DESCRIBE_TOPIC_PARTITIONS.code,
                            0,
                            CorrelationId(301),
                            "post-restart",
                        ).writeV2(this)
                        writeBytes(
                            DescribeTopicPartitionsApiTest.buildDescribeRequestBody(
                                topicNames = listOf("orders", "audit"),
                            ),
                        )
                    }
                    val replayedTopics = decodeDescribePayload(expectedCorrelationId = 301, payload = readFrame(input))
                    val ordersAfterRestart = replayedTopics.first { it.name == "orders" }
                    assertEquals(ErrorCode.NONE.code, ordersAfterRestart.errorCode)
                    assertEquals(persistedOrdersId, ordersAfterRestart.topicId)
                    assertEquals(2, ordersAfterRestart.partitions.size)

                    // 2. Fetch (v16) after restart -> all 16 records in orders-0 and 8 records in orders-1 intact!
                    sendFrame(output) {
                        RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(302), "post-restart").writeV2(this)
                        writeBytes(
                            FetchApiTest.buildFetchRequestBody(
                                apiVersion = 16,
                                topics = listOf(
                                    FetchApiTest.Companion.TopicFetchSpec(
                                        topicId = persistedOrdersId,
                                        partitions = listOf(
                                            FetchApiTest.Companion.PartitionFetchSpec(0, fetchOffset = 0L),
                                            FetchApiTest.Companion.PartitionFetchSpec(1, fetchOffset = 0L),
                                        ),
                                    ),
                                ),
                            ),
                        )
                    }
                    val postRestartFetch = FetchApiTest.decodeFetchPayload(302, readFrame(input))
                    val p0After = postRestartFetch.responses.single().partitions.first { it.partitionIndex == 0 }
                    val p1After = postRestartFetch.responses.single().partitions.first { it.partitionIndex == 1 }
                    assertEquals(16L, p0After.highWatermark)
                    assertEquals(8L, p1After.highWatermark)
                    assertEquals(
                        16,
                        RecordBatchCodec.decodeAllBatches(assertNotNull(p0After.recordsBytes)).flatMap { it.records }.size,
                    )

                    // 3. Produce after restart -> offset recovery continues seamlessly at baseOffset = 16!
                    sendFrame(output) {
                        RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(303), "post-restart").writeV2(this)
                        writeBytes(
                            ProduceApiTest.buildProduceRequestBody(
                                topics = listOf(
                                    ProduceApiTest.Companion.TopicProduceSpec(
                                        name = "orders",
                                        partitions = listOf(
                                            ProduceApiTest.Companion.PartitionProduceSpec(
                                                partitionIndex = 0,
                                                recordsBytes = TestLogFixtures.singleRecordBatch(value = "after-restart"),
                                            ),
                                        ),
                                    ),
                                ),
                            ),
                        )
                    }
                    val prodAfter = ProduceApiTest.decodeProducePayload(303, readFrame(input)).single().partitions.single()
                    assertEquals(ErrorCode.NONE.code, prodAfter.errorCode)
                    assertEquals(16L, prodAfter.baseOffset)
                }
            }
        } finally {
            runtime2.shutdown()
        }
    }

    private fun decodeDescribePayload(
        expectedCorrelationId: Int,
        payload: ByteArray,
    ): List<DescribeTopicPartitionsApiTest.DecodedDescribedTopic> {
        val reader = BinaryReader(payload)
        assertEquals(CorrelationId(expectedCorrelationId), ResponseHeader.readV1(reader).correlationId)
        assertEquals(0, reader.readInt32()) // throttle_time_ms
        val topics = reader.readCompactArray {
            DescribeTopicPartitionsApiTest.DecodedDescribedTopic.readFrom(this)
        }
        assertEquals((-1).toByte(), reader.readInt8()) // next_cursor
        assertTrue(reader.readTagBuffer().isEmpty())
        assertEquals(0, reader.remaining)
        return topics
    }

    private suspend fun sendFrame(output: ByteWriteChannel, block: BinaryWriter.() -> Unit) {
        val bytes = BinaryWriter().apply { writeSizePrefixed(block) }.toByteArray()
        output.writeFully(bytes)
    }

    private suspend fun readFrame(input: ByteReadChannel): ByteArray {
        val len = input.readInt()
        val buf = ByteArray(len)
        input.readFully(buf, 0, len)
        return buf
    }

    private suspend fun awaitZeroActiveConnections(runtime: BrokerRuntime) {
        repeat(50) {
            if (runtime.metrics.snapshot().use.activeConnections == 0L) return
            delay(10)
        }
    }
}
