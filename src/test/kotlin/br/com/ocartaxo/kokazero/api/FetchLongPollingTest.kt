package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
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
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.UUID
import kotlin.system.measureTimeMillis
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

@OptIn(ExperimentalCoroutinesApi::class)
class FetchLongPollingTest {

    @Test
    fun `responds immediately with zero virtual delay when available bytes already satisfy min_bytes`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir, ioDispatcher = StandardTestDispatcher(testScheduler))
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val topicId = UUID.randomUUID()
        val topic = TopicName("ready-events")
        metadata.registerTopic(
            name = topic,
            topicId = topicId,
            partitions = listOf(PartitionMetadata(PartitionId(0), topicId, 0, 0, 0, listOf(0), listOf(0))),
        )

        val batch = TestLogFixtures.singleRecordBatch(key = "k1", value = "immediate-payload")
        logStore.append(topic, PartitionId(0), batch)

        val fetchApi = FetchApi(clusterMetadata = metadata, logStore = logStore)
        val startVirtualTime = currentTime

        val resp = fetchApi.handle(
            RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(1), "fast-consumer"),
            BinaryReader(
                FetchApiTest.buildFetchRequestBody(
                    apiVersion = 16,
                    topics = listOf(
                        FetchApiTest.Companion.TopicFetchSpec(
                            topicId = topicId,
                            partitions = listOf(FetchApiTest.Companion.PartitionFetchSpec(0, fetchOffset = 0L)),
                        ),
                    ),
                    maxWaitMs = 10_000,
                    minBytes = batch.size,
                ),
            ),
        )

        // Must complete at virtual time 0 without entering long-poll timeout
        assertEquals(0L, currentTime - startVirtualTime)
        val part = FetchApiTest.decodeFetchResponse(1, resp).responses.single().partitions.single()
        assertEquals(ErrorCode.NONE.code, part.errorCode)
        assertEquals(batch.size, assertNotNull(part.recordsBytes).size)
    }

    @Test
    fun `wakes suspended Fetch consumer immediately upon concurrent Produce well before max_wait_ms`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir, ioDispatcher = StandardTestDispatcher(testScheduler))
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val topicId = UUID.randomUUID()
        val topic = TopicName("realtime-orders")
        metadata.registerTopic(
            name = topic,
            topicId = topicId,
            partitions = listOf(PartitionMetadata(PartitionId(0), topicId, 0, 0, 0, listOf(0), listOf(0))),
        )

        val fetchApi = FetchApi(clusterMetadata = metadata, logStore = logStore)
        val produceApi = ProduceApi(clusterMetadata = metadata, logStore = logStore)

        val deferredFetch = async {
            fetchApi.handle(
                RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(10), "long-poll-consumer"),
                BinaryReader(
                    FetchApiTest.buildFetchRequestBody(
                        apiVersion = 16,
                        topics = listOf(
                            FetchApiTest.Companion.TopicFetchSpec(
                                topicId = topicId,
                                partitions = listOf(FetchApiTest.Companion.PartitionFetchSpec(0, fetchOffset = 0L)),
                            ),
                        ),
                        maxWaitMs = 30_000,
                        minBytes = 1,
                    ),
                ),
            )
        }

        // Advance 40ms in virtual time -> consumer must still be suspended waiting on SharedFlow
        delay(40)
        assertFalse(deferredFetch.isCompleted)
        assertEquals(1, logStore.activeFetchSubscriberCount(topic, PartitionId(0)))

        // Concurrent Produce arrives at t = 40ms
        val batch = TestLogFixtures.singleRecordBatch(key = "order-99", value = "approved")
        val prodResp = produceApi.handle(
            RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(11), "producer"),
            BinaryReader(
                ProduceApiTest.buildProduceRequestBody(
                    topics = listOf(
                        ProduceApiTest.Companion.TopicProduceSpec(
                            name = topic.value,
                            partitions = listOf(ProduceApiTest.Companion.PartitionProduceSpec(0, batch)),
                        ),
                    ),
                ),
            ),
        )
        assertFalse(prodResp.hasError)

        val fetchResp = deferredFetch.await()
        // Woke up immediately at t = 40ms instead of waiting 30_000ms!
        assertEquals(40L, currentTime)
        assertEquals(0, logStore.activeFetchSubscriberCount(topic, PartitionId(0)))

        val part = FetchApiTest.decodeFetchResponse(10, fetchResp).responses.single().partitions.single()
        assertEquals(ErrorCode.NONE.code, part.errorCode)
        assertEquals(1L, part.highWatermark)
        val decoded = RecordBatchCodec.decodeAllBatches(assertNotNull(part.recordsBytes))
        assertEquals(listOf("approved"), decoded.single().records.map { it.value?.decodeToString() })
    }

    @Test
    fun `returns empty records cleanly when max_wait_ms expires without new messages`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir, ioDispatcher = StandardTestDispatcher(testScheduler))
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val topicId = UUID.randomUUID()
        val topic = TopicName("quiet-topic")
        metadata.registerTopic(
            name = topic,
            topicId = topicId,
            partitions = listOf(PartitionMetadata(PartitionId(0), topicId, 0, 0, 0, listOf(0), listOf(0))),
        )

        val fetchApi = FetchApi(clusterMetadata = metadata, logStore = logStore)
        val startVirtual = currentTime

        val resp = fetchApi.handle(
            RequestHeader(ApiKey.FETCH.code, 15, CorrelationId(20), "timeout-consumer"),
            BinaryReader(
                FetchApiTest.buildFetchRequestBody(
                    apiVersion = 15,
                    topics = listOf(
                        FetchApiTest.Companion.TopicFetchSpec(
                            topicId = topicId,
                            partitions = listOf(FetchApiTest.Companion.PartitionFetchSpec(0, fetchOffset = 0L)),
                        ),
                    ),
                    maxWaitMs = 350,
                    minBytes = 64,
                ),
            ),
        )

        assertEquals(350L, currentTime - startVirtual)
        assertEquals(0, logStore.activeFetchSubscriberCount(topic, PartitionId(0)))

        val part = FetchApiTest.decodeFetchResponse(20, resp).responses.single().partitions.single()
        assertEquals(ErrorCode.NONE.code, part.errorCode)
        assertEquals(0L, part.highWatermark)
        assertEquals(0, assertNotNull(part.recordsBytes).size)
    }

    @Test
    fun `accumulates multiple Produce batches across partitions until min_bytes threshold is reached or timeout expires`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir, ioDispatcher = StandardTestDispatcher(testScheduler))
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val topicId = UUID.randomUUID()
        val topic = TopicName("batched-telemetry")
        metadata.registerTopic(
            name = topic,
            topicId = topicId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), topicId, 0, 0, 0, listOf(0), listOf(0)),
                PartitionMetadata(PartitionId(1), topicId, 0, 0, 0, listOf(0), listOf(0)),
            ),
        )

        val fetchApi = FetchApi(clusterMetadata = metadata, logStore = logStore)
        val unitBatch = TestLogFixtures.singleRecordBatch(key = "s-1", value = "metric-01")
        val targetMinBytes = unitBatch.size * 3

        val deferredFetch = async {
            fetchApi.handle(
                RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(30), "accumulating-consumer"),
                BinaryReader(
                    FetchApiTest.buildFetchRequestBody(
                        apiVersion = 16,
                        topics = listOf(
                            FetchApiTest.Companion.TopicFetchSpec(
                                topicId = topicId,
                                partitions = listOf(
                                    FetchApiTest.Companion.PartitionFetchSpec(0, fetchOffset = 0L),
                                    FetchApiTest.Companion.PartitionFetchSpec(1, fetchOffset = 0L),
                                ),
                            ),
                        ),
                        maxWaitMs = 5_000,
                        minBytes = targetMinBytes,
                    ),
                ),
            )
        }

        delay(20)
        // Batch 1 on partition 0 (1 * B < 3 * B -> still waiting)
        logStore.append(topic, PartitionId(0), TestLogFixtures.singleRecordBatch(key = "s-1", value = "metric-01"))
        delay(20)
        assertFalse(deferredFetch.isCompleted)

        // Batch 2 on partition 1 (2 * B < 3 * B -> still waiting)
        logStore.append(topic, PartitionId(1), TestLogFixtures.singleRecordBatch(key = "s-2", value = "metric-02"))
        delay(20)
        assertFalse(deferredFetch.isCompleted)

        // Batch 3 on partition 0 (3 * B >= targetMinBytes -> wakes and completes immediately at t = 60ms!)
        logStore.append(topic, PartitionId(0), TestLogFixtures.singleRecordBatch(key = "s-3", value = "metric-03"))

        val fetchResp = deferredFetch.await()
        assertEquals(60L, currentTime)

        val parts = FetchApiTest.decodeFetchResponse(30, fetchResp).responses.single().partitions
        val totalReturnedBytes = parts.sumOf { assertNotNull(it.recordsBytes).size }
        assertTrue(totalReturnedBytes >= targetMinBytes)
        assertEquals(2L, parts.first { it.partitionIndex == 0 }.highWatermark)
        assertEquals(1L, parts.first { it.partitionIndex == 1 }.highWatermark)

        // Also verify partial accumulation is returned if max_wait_ms expires before min_bytes is met
        val partialDeferred = async {
            fetchApi.handle(
                RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(31), "partial-consumer"),
                BinaryReader(
                    FetchApiTest.buildFetchRequestBody(
                        apiVersion = 16,
                        topics = listOf(
                            FetchApiTest.Companion.TopicFetchSpec(
                                topicId = topicId,
                                partitions = listOf(FetchApiTest.Companion.PartitionFetchSpec(0, fetchOffset = 2L)),
                            ),
                        ),
                        maxWaitMs = 200,
                        minBytes = unitBatch.size * 5,
                    ),
                ),
            )
        }
        delay(50)
        logStore.append(topic, PartitionId(0), TestLogFixtures.singleRecordBatch(key = "s-4", value = "metric-04"))
        val partialResp = partialDeferred.await()
        val partialBytes = assertNotNull(
            FetchApiTest.decodeFetchResponse(31, partialResp).responses.single().partitions.single().recordsBytes,
        )
        assertEquals(unitBatch.size, partialBytes.size)
    }

    @Test
    fun `cancels cleanly without leaking SharedFlow subscribers on coroutine cancellation and broker TCP shutdown`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        // Part 1: Direct coroutine cancellation of 12 suspended Fetch consumers -> 0 leaked subscribers
        val logStore = PartitionLogStore(logDir = tempDir.resolve("unit"))
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val topicId = UUID.randomUUID()
        val topic = TopicName("cancel-check")
        metadata.registerTopic(
            name = topic,
            topicId = topicId,
            partitions = listOf(PartitionMetadata(PartitionId(0), topicId, 0, 0, 0, listOf(0), listOf(0))),
        )
        val fetchApi = FetchApi(clusterMetadata = metadata, logStore = logStore)

        val jobs = (1..12).map { idx ->
            async(Dispatchers.Default, start = CoroutineStart.DEFAULT) {
                fetchApi.handle(
                    RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(idx), "c-$idx"),
                    BinaryReader(
                        FetchApiTest.buildFetchRequestBody(
                            apiVersion = 16,
                            topics = listOf(
                                FetchApiTest.Companion.TopicFetchSpec(
                                    topicId = topicId,
                                    partitions = listOf(FetchApiTest.Companion.PartitionFetchSpec(0, fetchOffset = 0L)),
                                ),
                            ),
                            maxWaitMs = 60_000,
                            minBytes = 1024,
                        ),
                    ),
                )
            }
        }

        // Wait until all 12 consumers are actively subscribed
        withTimeout(3_000L) {
            while (logStore.activeFetchSubscriberCount(topic, PartitionId(0)) < 12) {
                delay(5)
            }
        }
        assertEquals(12, logStore.activeFetchSubscriberCount(topic, PartitionId(0)))

        jobs.forEach { it.cancelAndJoin() }
        assertEquals(0, logStore.activeFetchSubscriberCount(topic, PartitionId(0)))

        // Part 2: End-to-end TCP Long Polling wakeup + clean broker shutdown while another TCP Fetch is suspended
        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf("--port=0", "--log-dirs=${tempDir.resolve("tcp")}", "--metrics-interval-ms=0"),
        )
        runtime.start()
        try {
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                val tcpTopicId = aSocket(selector).tcp().connect("127.0.0.1", runtime.boundPort).use { admin ->
                    val input = admin.openReadChannel()
                    val output = admin.openWriteChannel(autoFlush = true)
                    output.writeFully(
                        BinaryWriter().apply {
                            writeSizePrefixed {
                                RequestHeader(ApiKey.CREATE_TOPICS.code, 7, CorrelationId(1), "admin").writeV2(this)
                                writeBytes(
                                    CreateTopicsApiTest.buildCreateTopicsRequestBody(
                                        listOf(CreateTopicsApiTest.Companion.TopicSpec("tcp-live", numPartitions = 1)),
                                    ),
                                )
                            }
                        }.toByteArray(),
                    )
                    val len = input.readInt()
                    val payload = ByteArray(len).also { input.readFully(it, 0, len) }
                    CreateTopicsApiTest.decodeCreateTopicsPayload(7, 1, payload).single().topicId
                }

                // Consumer over TCP starts a 10s long-poll Fetch; Producer over TCP writes after 40ms
                val elapsedMs = measureTimeMillis {
                    val consumerDef = async(Dispatchers.IO) {
                        aSocket(selector).tcp().connect("127.0.0.1", runtime.boundPort).use { sock ->
                            val input = sock.openReadChannel()
                            val output = sock.openWriteChannel(autoFlush = true)
                            output.writeFully(
                                BinaryWriter().apply {
                                    writeSizePrefixed {
                                        RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(50), "tcp-cons").writeV2(this)
                                        writeBytes(
                                            FetchApiTest.buildFetchRequestBody(
                                                apiVersion = 16,
                                                topics = listOf(
                                                    FetchApiTest.Companion.TopicFetchSpec(
                                                        topicId = tcpTopicId,
                                                        partitions = listOf(FetchApiTest.Companion.PartitionFetchSpec(0, 0L)),
                                                    ),
                                                ),
                                                maxWaitMs = 10_000,
                                                minBytes = 1,
                                            ),
                                        )
                                    }
                                }.toByteArray(),
                            )
                            val len = input.readInt()
                            val respBytes = ByteArray(len).also { input.readFully(it, 0, len) }
                            FetchApiTest.decodeFetchPayload(50, respBytes)
                        }
                    }

                    delay(40)
                    aSocket(selector).tcp().connect("127.0.0.1", runtime.boundPort).use { prod ->
                        val input = prod.openReadChannel()
                        val output = prod.openWriteChannel(autoFlush = true)
                        output.writeFully(
                            BinaryWriter().apply {
                                writeSizePrefixed {
                                    RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(51), "tcp-prod").writeV2(this)
                                    writeBytes(
                                        ProduceApiTest.buildProduceRequestBody(
                                            listOf(
                                                ProduceApiTest.Companion.TopicProduceSpec(
                                                    name = "tcp-live",
                                                    partitions = listOf(
                                                        ProduceApiTest.Companion.PartitionProduceSpec(
                                                            0,
                                                            TestLogFixtures.singleRecordBatch(key = "k", value = "live-msg"),
                                                        ),
                                                    ),
                                                ),
                                            ),
                                        ),
                                    )
                                }
                            }.toByteArray(),
                        )
                        val len = input.readInt()
                        ByteArray(len).also { input.readFully(it, 0, len) }
                    }

                    val fetched = consumerDef.await()
                    val recBytes = assertNotNull(fetched.responses.single().partitions.single().recordsBytes)
                    assertTrue(recBytes.isNotEmpty())
                }
                assertTrue(elapsedMs < 3_000L, "Expected TCP long-poll wakeup well under 3s, took ${elapsedMs}ms")

                // Open a hanging TCP Fetch (maxWaitMs = 60_000) and trigger runtime.shutdown() -> must cancel cleanly
                aSocket(selector).tcp().connect("127.0.0.1", runtime.boundPort).use { hangingSock ->
                    val output = hangingSock.openWriteChannel(autoFlush = true)
                    output.writeFully(
                        BinaryWriter().apply {
                            writeSizePrefixed {
                                RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(60), "hanging-cons").writeV2(this)
                                writeBytes(
                                    FetchApiTest.buildFetchRequestBody(
                                        apiVersion = 16,
                                        topics = listOf(
                                            FetchApiTest.Companion.TopicFetchSpec(
                                                topicId = tcpTopicId,
                                                partitions = listOf(FetchApiTest.Companion.PartitionFetchSpec(0, 1L)),
                                            ),
                                        ),
                                        maxWaitMs = 60_000,
                                        minBytes = 1024,
                                    ),
                                )
                            }
                        }.toByteArray(),
                    )
                    withTimeout(3_000L) {
                        while (runtime.logStore.activeFetchSubscriberCount(TopicName("tcp-live"), PartitionId(0)) == 0) {
                            delay(5)
                        }
                    }

                    val shutdownElapsed = measureTimeMillis {
                        runtime.shutdown()
                    }
                    assertTrue(shutdownElapsed < 3_000L, "Shutdown hung on long-poll Fetch (${shutdownElapsed}ms)")
                    assertEquals(0, runtime.logStore.activeFetchSubscriberCount(TopicName("tcp-live"), PartitionId(0)))
                }
            }
        } finally {
            runtime.shutdown()
        }
    }
}
