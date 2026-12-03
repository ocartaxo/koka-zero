package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.TestLogFixtures
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.readInt
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class FetchIntegrationTest {

    @Test
    fun `advertises Fetch v16 in ApiVersions and serves end-to-end Produce v11 to Fetch v16 over TCP`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf("--port=0", "--log-dirs=$tempDir", "--flush-on-produce=true"),
            env = emptyMap(),
        )
        runtime.start()
        try {
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", runtime.boundPort).use { socket ->
                    val input = socket.openReadChannel()
                    val output = socket.openWriteChannel(autoFlush = true)

                    // 1. ApiVersions v4 must advertise FETCH (1) with max_version >= 16
                    output.writeFully(
                        BinaryWriter().apply {
                            writeSizePrefixed {
                                RequestHeader(ApiKey.API_VERSIONS.code, 4, CorrelationId(1), "fetch-it").writeV2(this)
                                writeCompactString("koka-consumer")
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
                    val fetchRange = assertNotNull(apiRanges[ApiKey.FETCH.code])
                    assertTrue(fetchRange.second >= 16, "Expected Fetch max_version >= 16, got ${fetchRange.second}")

                    // 2. Create topic "transactions" with 2 partitions (partition 0 gets data, partition 1 stays empty)
                    output.writeFully(
                        BinaryWriter().apply {
                            writeSizePrefixed {
                                RequestHeader(ApiKey.CREATE_TOPICS.code, 7, CorrelationId(2), "fetch-it").writeV2(this)
                                writeBytes(
                                    CreateTopicsApiTest.buildCreateTopicsRequestBody(
                                        topics = listOf(
                                            CreateTopicsApiTest.Companion.TopicSpec("transactions", numPartitions = 2),
                                        ),
                                    ),
                                )
                            }
                        }.toByteArray(),
                    )
                    val created = CreateTopicsApiTest.decodeCreateTopicsPayload(7, 2, readFrame(input)).single()
                    assertEquals(ErrorCode.NONE.code, created.errorCode)
                    val transactionsTopicId = created.topicId

                    // 3. Produce 2 batches into transactions-0 (batch 1: 2 records [0, 1]; batch 2: 1 record [2])
                    for ((idx, batch) in listOf(
                        TestLogFixtures.multiRecordBatch(listOf("tx-1" to "100.00", "tx-2" to "250.50")),
                        TestLogFixtures.singleRecordBatch(key = "tx-3", value = "999.99"),
                    ).withIndex()) {
                        val corr = 10 + idx
                        output.writeFully(
                            BinaryWriter().apply {
                                writeSizePrefixed {
                                    RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(corr), "fetch-it").writeV2(this)
                                    writeBytes(
                                        ProduceApiTest.buildProduceRequestBody(
                                            topics = listOf(
                                                ProduceApiTest.Companion.TopicProduceSpec(
                                                    name = "transactions",
                                                    partitions = listOf(
                                                        ProduceApiTest.Companion.PartitionProduceSpec(0, batch),
                                                    ),
                                                ),
                                            ),
                                        ),
                                    )
                                }
                            }.toByteArray(),
                        )
                        val prodResp = ProduceApiTest.decodeProducePayload(corr, readFrame(input))
                        assertEquals(ErrorCode.NONE.code, prodResp.single().partitions.single().errorCode)
                    }

                    // 4. Fetch v16 across: transactions-0 (offset 0), transactions-1 (empty), and unknown UUID
                    val unknownTopicId = UUID.randomUUID()
                    output.writeFully(
                        BinaryWriter().apply {
                            writeSizePrefixed {
                                RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(20), "fetch-it").writeV2(this)
                                writeBytes(
                                    FetchApiTest.buildFetchRequestBody(
                                        apiVersion = 16,
                                        topics = listOf(
                                            FetchApiTest.Companion.TopicFetchSpec(
                                                topicId = transactionsTopicId,
                                                partitions = listOf(
                                                    FetchApiTest.Companion.PartitionFetchSpec(0, fetchOffset = 0L),
                                                    FetchApiTest.Companion.PartitionFetchSpec(1, fetchOffset = 0L),
                                                ),
                                            ),
                                            FetchApiTest.Companion.TopicFetchSpec(
                                                topicId = unknownTopicId,
                                                partitions = listOf(
                                                    FetchApiTest.Companion.PartitionFetchSpec(0, fetchOffset = 0L),
                                                ),
                                            ),
                                        ),
                                    ),
                                )
                            }
                        }.toByteArray(),
                    )

                    val fetchDecoded = FetchApiTest.decodeFetchPayload(20, readFrame(input))
                    assertEquals(ErrorCode.NONE.code, fetchDecoded.errorCode)

                    val txTopicResp = fetchDecoded.responses.first { it.topicId == transactionsTopicId }
                    val p0 = txTopicResp.partitions.first { it.partitionIndex == 0 }
                    assertEquals(ErrorCode.NONE.code, p0.errorCode)
                    assertEquals(3L, p0.highWatermark)
                    val p0Bytes = assertNotNull(p0.recordsBytes)
                    val onDiskBytes = Files.readAllBytes(
                        tempDir.resolve("transactions-0").resolve(PartitionLogStore.ACTIVE_SEGMENT_FILE_NAME),
                    )
                    assertContentEquals(onDiskBytes, p0Bytes)
                    val decodedValues = RecordBatchCodec.decodeAllBatches(p0Bytes)
                        .flatMap { b -> b.records.map { it.value?.decodeToString() } }
                    assertEquals(listOf("100.00", "250.50", "999.99"), decodedValues)

                    val p1 = txTopicResp.partitions.first { it.partitionIndex == 1 }
                    assertEquals(ErrorCode.NONE.code, p1.errorCode)
                    assertEquals(0L, p1.highWatermark)
                    assertEquals(0, assertNotNull(p1.recordsBytes).size)

                    val unknownResp = fetchDecoded.responses.first { it.topicId == unknownTopicId }.partitions.single()
                    assertEquals(ErrorCode.UNKNOWN_TOPIC_ID.code, unknownResp.errorCode)
                }
            }
        } finally {
            runtime.shutdown()
        }
    }

    private suspend fun readFrame(input: ByteReadChannel): ByteArray {
        val len = input.readInt()
        val buf = ByteArray(len)
        input.readFully(buf, 0, len)
        return buf
    }
}
