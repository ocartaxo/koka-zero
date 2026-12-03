package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.TestLogFixtures
import br.com.ocartaxo.kokazero.storage.TopicName
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ProduceApiTest {

    @Test
    fun `persists single-record and multi-record batches across multiple topics and partitions in Produce v11`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir, flushOnProduce = true)
        val metadata = ClusterMetadata(logStore).also { it.initialize() }

        val ordersId = UUID.randomUUID()
        val auditId = UUID.randomUUID()
        metadata.registerTopic(
            name = TopicName("orders"),
            topicId = ordersId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), ordersId, 0, 0, 0, listOf(0), listOf(0)),
                PartitionMetadata(PartitionId(1), ordersId, 0, 0, 0, listOf(0), listOf(0)),
            ),
        )
        metadata.registerTopic(
            name = TopicName("audit"),
            topicId = auditId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), auditId, 0, 0, 0, listOf(0), listOf(0)),
            ),
        )

        val api = ProduceApi(clusterMetadata = metadata, logStore = logStore)

        // First Produce v11: multi-topic + multi-partition + single & multi-record batches
        val req1 = buildProduceRequestBody(
            topics = listOf(
                TopicProduceSpec(
                    name = "orders",
                    partitions = listOf(
                        PartitionProduceSpec(
                            partitionIndex = 0,
                            recordsBytes = TestLogFixtures.singleRecordBatch(key = "o-1", value = "created"),
                        ),
                        PartitionProduceSpec(
                            partitionIndex = 1,
                            recordsBytes = TestLogFixtures.multiRecordBatch(
                                listOf("o-2" to "paid", "o-3" to "shipped", "o-4" to "delivered"),
                            ),
                        ),
                    ),
                ),
                TopicProduceSpec(
                    name = "audit",
                    partitions = listOf(
                        PartitionProduceSpec(
                            partitionIndex = 0,
                            recordsBytes = TestLogFixtures.singleRecordBatch(value = "audit-entry-1"),
                        ),
                    ),
                ),
            ),
        )

        val resp1 = decodeProduceResponse(
            expectedCorrelationId = 701,
            response = api.handle(
                RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(701), "producer-1"),
                BinaryReader(req1),
            ),
        )

        val ordersResp1 = resp1.first { it.name == "orders" }
        val p0Resp1 = ordersResp1.partitions.first { it.partitionIndex == 0 }
        assertEquals(ErrorCode.NONE.code, p0Resp1.errorCode)
        assertEquals(0L, p0Resp1.baseOffset)
        assertEquals(-1L, p0Resp1.logAppendTimeMs)
        assertEquals(0L, p0Resp1.logStartOffset)

        val p1Resp1 = ordersResp1.partitions.first { it.partitionIndex == 1 }
        assertEquals(ErrorCode.NONE.code, p1Resp1.errorCode)
        assertEquals(0L, p1Resp1.baseOffset)
        assertEquals(-1L, p1Resp1.logAppendTimeMs)
        assertEquals(0L, p1Resp1.logStartOffset)

        // Second Produce v11 to orders-1 must receive baseOffset = 3 (after the 3-record batch)
        val req2 = buildProduceRequestBody(
            topics = listOf(
                TopicProduceSpec(
                    name = "orders",
                    partitions = listOf(
                        PartitionProduceSpec(
                            partitionIndex = 1,
                            recordsBytes = TestLogFixtures.singleRecordBatch(key = "o-5", value = "archived"),
                        ),
                    ),
                ),
            ),
        )
        val resp2 = decodeProduceResponse(
            expectedCorrelationId = 702,
            response = api.handle(
                RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(702), "producer-1"),
                BinaryReader(req2),
            ),
        )
        val p1Resp2 = resp2.single().partitions.single()
        assertEquals(ErrorCode.NONE.code, p1Resp2.errorCode)
        assertEquals(3L, p1Resp2.baseOffset)
        assertEquals(-1L, p1Resp2.logAppendTimeMs)
        assertEquals(0L, p1Resp2.logStartOffset)

        // Verify persisted records in PartitionLogStore
        val storedOrders1 = logStore.read(TopicName("orders"), PartitionId(1), LogOffset(0L), 1_048_576)
        val decodedValues = RecordBatchCodec.decodeAllBatches(storedOrders1.recordsBytes)
            .flatMap { batch -> batch.records.map { it.value?.decodeToString() } }
        assertEquals(listOf("paid", "shipped", "delivered", "archived"), decodedValues)
    }

    @Test
    fun `performs two-stage validation returning UNKNOWN_TOPIC_OR_PARTITION 3 and -1 offsets without writing to disk`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir)
        val metadata = ClusterMetadata(logStore).also { it.initialize() }

        val knownId = UUID.randomUUID()
        metadata.registerTopic(
            name = TopicName("known-topic"),
            topicId = knownId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), knownId, 0, 0, 0, listOf(0), listOf(0)),
            ),
        )

        val api = ProduceApi(clusterMetadata = metadata, logStore = logStore)

        val req = buildProduceRequestBody(
            topics = listOf(
                // Stage 1 failure: unknown topic
                TopicProduceSpec(
                    name = "missing-topic",
                    partitions = listOf(
                        PartitionProduceSpec(0, TestLogFixtures.singleRecordBatch(value = "dropped")),
                    ),
                ),
                // Stage 2 partial failure: known topic, partition 0 valid, partition 99 invalid
                TopicProduceSpec(
                    name = "known-topic",
                    partitions = listOf(
                        PartitionProduceSpec(0, TestLogFixtures.singleRecordBatch(value = "accepted")),
                        PartitionProduceSpec(99, TestLogFixtures.singleRecordBatch(value = "no-such-partition")),
                    ),
                ),
                // Internal metadata topic protection
                TopicProduceSpec(
                    name = "__cluster_metadata",
                    partitions = listOf(
                        PartitionProduceSpec(0, TestLogFixtures.singleRecordBatch(value = "forged")),
                    ),
                ),
            ),
        )

        val responses = decodeProduceResponse(
            expectedCorrelationId = 800,
            response = api.handle(
                RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(800), "validator-spec"),
                BinaryReader(req),
            ),
        )

        // 1. Unknown topic -> error 3, offsets -1, no directory created on disk
        val missingTopicResp = responses.first { it.name == "missing-topic" }.partitions.single()
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code, missingTopicResp.errorCode)
        assertEquals(-1L, missingTopicResp.baseOffset)
        assertEquals(-1L, missingTopicResp.logAppendTimeMs)
        assertEquals(-1L, missingTopicResp.logStartOffset)
        assertFalse(Files.exists(tempDir.resolve("missing-topic-0")))

        // 2. Known topic -> partition 0 succeeds (offset 0), partition 99 fails with error 3 and offsets -1
        val knownTopicParts = responses.first { it.name == "known-topic" }.partitions
        val validPart = knownTopicParts.first { it.partitionIndex == 0 }
        assertEquals(ErrorCode.NONE.code, validPart.errorCode)
        assertEquals(0L, validPart.baseOffset)
        assertEquals(-1L, validPart.logAppendTimeMs)
        assertEquals(0L, validPart.logStartOffset)

        val invalidPart = knownTopicParts.first { it.partitionIndex == 99 }
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code, invalidPart.errorCode)
        assertEquals(-1L, invalidPart.baseOffset)
        assertEquals(-1L, invalidPart.logAppendTimeMs)
        assertEquals(-1L, invalidPart.logStartOffset)
        assertFalse(Files.exists(tempDir.resolve("known-topic-99")))

        // 3. Reserved internal topic -> INVALID_TOPIC_EXCEPTION (17)
        val internalResp = responses.first { it.name == "__cluster_metadata" }.partitions.single()
        assertEquals(ErrorCode.INVALID_TOPIC_EXCEPTION.code, internalResp.errorCode)
        assertEquals(-1L, internalResp.baseOffset)
    }

    @Test
    fun `returns CORRUPT_MESSAGE 2 when partition records payload is null empty or malformed`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir)
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val topicId = UUID.randomUUID()
        metadata.registerTopic(
            name = TopicName("events"),
            topicId = topicId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), topicId, 0, 0, 0, listOf(0), listOf(0)),
                PartitionMetadata(PartitionId(1), topicId, 0, 0, 0, listOf(0), listOf(0)),
                PartitionMetadata(PartitionId(2), topicId, 0, 0, 0, listOf(0), listOf(0)),
            ),
        )

        val api = ProduceApi(clusterMetadata = metadata, logStore = logStore)
        val req = buildProduceRequestBody(
            topics = listOf(
                TopicProduceSpec(
                    name = "events",
                    partitions = listOf(
                        PartitionProduceSpec(0, null),
                        PartitionProduceSpec(1, ByteArray(0)),
                        PartitionProduceSpec(2, TestLogFixtures.batchWithInvalidMagic()),
                    ),
                ),
            ),
        )
        val resp = decodeProduceResponse(
            expectedCorrelationId = 801,
            response = api.handle(
                RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(801), "bad-batch"),
                BinaryReader(req),
            ),
        )
        val partitions = resp.single().partitions
        assertEquals(3, partitions.size)
        for (part in partitions) {
            assertEquals(ErrorCode.CORRUPT_MESSAGE.code, part.errorCode)
            assertEquals(-1L, part.baseOffset)
            assertEquals(-1L, part.logAppendTimeMs)
            assertEquals(-1L, part.logStartOffset)
        }
    }

    companion object {
        class PartitionProduceSpec(
            val partitionIndex: Int,
            val recordsBytes: ByteArray?,
        )

        data class TopicProduceSpec(
            val name: String,
            val partitions: List<PartitionProduceSpec>,
        )

        data class DecodedPartitionProduceResponse(
            val partitionIndex: Int,
            val errorCode: Short,
            val baseOffset: Long,
            val logAppendTimeMs: Long,
            val logStartOffset: Long,
            val errorMessage: String?,
        )

        data class DecodedTopicProduceResponse(
            val name: String,
            val partitions: List<DecodedPartitionProduceResponse>,
        )

        fun buildProduceRequestBody(
            topics: List<TopicProduceSpec>,
            transactionalId: String? = null,
            acks: Short = -1,
            timeoutMs: Int = 5_000,
        ): ByteArray = BinaryWriter().apply {
            writeCompactNullableString(transactionalId)
            writeInt16(acks)
            writeInt32(timeoutMs)
            writeCompactArray(topics) { topic ->
                writeCompactString(topic.name)
                writeCompactArray(topic.partitions) { part ->
                    writeInt32(part.partitionIndex)
                    writeCompactNullableBytes(part.recordsBytes)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writeEmptyTagBuffer()
        }.toByteArray()

        fun decodeProduceResponse(
            expectedCorrelationId: Int,
            response: ApiResponse,
        ): List<DecodedTopicProduceResponse> {
            val payload = BinaryWriter().apply {
                response.header.writeTo(this)
                response.writeBody(this)
            }.toByteArray()
            return decodeProducePayload(expectedCorrelationId, payload)
        }

        fun decodeProducePayload(
            expectedCorrelationId: Int,
            payload: ByteArray,
        ): List<DecodedTopicProduceResponse> {
            val reader = BinaryReader(payload)
            assertEquals(CorrelationId(expectedCorrelationId), ResponseHeader.readV1(reader).correlationId)

            val topics = reader.readCompactArray {
                val name = readCompactString()
                val partitions = readCompactArray {
                    val index = readInt32()
                    val errorCode = readInt16()
                    val baseOffset = readInt64()
                    val logAppendTimeMs = readInt64()
                    val logStartOffset = readInt64()
                    // record_errors
                    readCompactArray {
                        readInt32()
                        readCompactNullableString()
                        skipTagBuffer()
                    }
                    val errorMsg = readCompactNullableString()
                    skipTagBuffer()
                    DecodedPartitionProduceResponse(
                        partitionIndex = index,
                        errorCode = errorCode,
                        baseOffset = baseOffset,
                        logAppendTimeMs = logAppendTimeMs,
                        logStartOffset = logStartOffset,
                        errorMessage = errorMsg,
                    )
                }
                skipTagBuffer()
                DecodedTopicProduceResponse(name, partitions)
            }

            assertEquals(0, reader.readInt32()) // throttle_time_ms comes AFTER responses in ProduceResponse!
            assertTrue(reader.readTagBuffer().isEmpty())
            assertEquals(0, reader.remaining)
            return topics
        }
    }
}
