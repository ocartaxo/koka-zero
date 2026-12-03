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
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class FetchApiTest {

    @Test
    fun `returns empty responses with error_code 0 when Fetch v16 request has empty topics list`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir)
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val api = FetchApi(clusterMetadata = metadata, logStore = logStore)

        val requestBytes = buildFetchRequestBody(
            apiVersion = 16,
            topics = emptyList(),
        )
        val decoded = decodeFetchResponse(
            expectedCorrelationId = 900,
            response = api.handle(
                RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(900), "consumer-empty"),
                BinaryReader(requestBytes),
            ),
        )

        assertEquals(ErrorCode.NONE.code, decoded.errorCode)
        assertEquals(0, decoded.sessionId)
        assertTrue(decoded.responses.isEmpty())
    }

    @Test
    fun `returns UNKNOWN_TOPIC_ID 100 for unknown UUID and UNKNOWN_TOPIC_OR_PARTITION 3 for missing partition`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir)
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val knownId = UUID.randomUUID()
        metadata.registerTopic(
            name = TopicName("payments"),
            topicId = knownId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), knownId, 0, 0, 0, listOf(0), listOf(0)),
            ),
        )

        val api = FetchApi(clusterMetadata = metadata, logStore = logStore)
        val unknownId = UUID.randomUUID()

        val requestBytes = buildFetchRequestBody(
            apiVersion = 16,
            topics = listOf(
                TopicFetchSpec(
                    topicId = unknownId,
                    partitions = listOf(PartitionFetchSpec(partitionIndex = 0, fetchOffset = 0L)),
                ),
                TopicFetchSpec(
                    topicId = knownId,
                    partitions = listOf(PartitionFetchSpec(partitionIndex = 7, fetchOffset = 0L)),
                ),
            ),
        )

        val decoded = decodeFetchResponse(
            expectedCorrelationId = 901,
            response = api.handle(
                RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(901), "consumer-errors"),
                BinaryReader(requestBytes),
            ),
        )

        assertEquals(ErrorCode.NONE.code, decoded.errorCode)
        assertEquals(2, decoded.responses.size)

        val unknownTopicPart = decoded.responses.first { it.topicId == unknownId }.partitions.single()
        assertEquals(0, unknownTopicPart.partitionIndex)
        assertEquals(ErrorCode.UNKNOWN_TOPIC_ID.code, unknownTopicPart.errorCode)
        assertEquals(-1L, unknownTopicPart.highWatermark)
        assertEquals(-1L, unknownTopicPart.lastStableOffset)
        assertEquals(-1L, unknownTopicPart.logStartOffset)
        assertNull(unknownTopicPart.recordsBytes)

        val missingPart = decoded.responses.first { it.topicId == knownId }.partitions.single()
        assertEquals(7, missingPart.partitionIndex)
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code, missingPart.errorCode)
        assertEquals(-1L, missingPart.highWatermark)
        assertNull(missingPart.recordsBytes)
    }

    @Test
    fun `returns error_code 0 and empty records when known topic has zero messages`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir)
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val topicId = UUID.randomUUID()
        metadata.registerTopic(
            name = TopicName("empty-stream"),
            topicId = topicId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), topicId, 0, 0, 0, listOf(0), listOf(0)),
            ),
        )

        val api = FetchApi(clusterMetadata = metadata, logStore = logStore)
        val requestBytes = buildFetchRequestBody(
            apiVersion = 16,
            topics = listOf(
                TopicFetchSpec(
                    topicId = topicId,
                    partitions = listOf(PartitionFetchSpec(partitionIndex = 0, fetchOffset = 0L)),
                ),
            ),
        )

        val decoded = decodeFetchResponse(
            expectedCorrelationId = 902,
            response = api.handle(
                RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(902), "consumer-idle"),
                BinaryReader(requestBytes),
            ),
        )

        val part = decoded.responses.single().partitions.single()
        assertEquals(ErrorCode.NONE.code, part.errorCode)
        assertEquals(0L, part.highWatermark)
        assertEquals(0L, part.lastStableOffset)
        assertEquals(0L, part.logStartOffset)
        val records = assertNotNull(part.recordsBytes)
        assertEquals(0, records.size)
    }

    @Test
    fun `reads single and multiple RecordBatches from disk preserving byte-for-byte segment integrity and offset bounds`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir, flushOnProduce = true)
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val topicId = UUID.randomUUID()
        metadata.registerTopic(
            name = TopicName("events"),
            topicId = topicId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), topicId, 0, 0, 0, listOf(0), listOf(0)),
            ),
        )

        // Append 3 batches: offsets [0..1], [2], [3..4] -> highWatermark = 5
        logStore.append(
            TopicName("events"),
            PartitionId(0),
            TestLogFixtures.multiRecordBatch(listOf("k0" to "v0", "k1" to "v1")),
        )
        logStore.append(
            TopicName("events"),
            PartitionId(0),
            TestLogFixtures.singleRecordBatch(key = "k2", value = "v2"),
        )
        logStore.append(
            TopicName("events"),
            PartitionId(0),
            TestLogFixtures.multiRecordBatch(listOf("k3" to "v3", "k4" to "v4")),
        )

        val rawSegmentOnDisk = Files.readAllBytes(
            tempDir.resolve("events-0").resolve(PartitionLogStore.ACTIVE_SEGMENT_FILE_NAME),
        )

        val api = FetchApi(clusterMetadata = metadata, logStore = logStore)

        // 1. Fetch from offset 0 -> must match raw .log file byte-for-byte!
        val fullFetch = decodeFetchResponse(
            expectedCorrelationId = 903,
            response = api.handle(
                RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(903), "consumer-full"),
                BinaryReader(
                    buildFetchRequestBody(
                        apiVersion = 16,
                        topics = listOf(TopicFetchSpec(topicId, listOf(PartitionFetchSpec(0, fetchOffset = 0L)))),
                    ),
                ),
            ),
        ).responses.single().partitions.single()

        assertEquals(ErrorCode.NONE.code, fullFetch.errorCode)
        assertEquals(5L, fullFetch.highWatermark)
        assertContentEquals(rawSegmentOnDisk, assertNotNull(fullFetch.recordsBytes))

        // 2. Fetch from intermediate offset 2 -> skips batch [0..1], returns batches [2] and [3..4]
        val midFetch = decodeFetchResponse(
            expectedCorrelationId = 904,
            response = api.handle(
                RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(904), "consumer-mid"),
                BinaryReader(
                    buildFetchRequestBody(
                        apiVersion = 16,
                        topics = listOf(TopicFetchSpec(topicId, listOf(PartitionFetchSpec(0, fetchOffset = 2L)))),
                    ),
                ),
            ),
        ).responses.single().partitions.single()

        assertEquals(ErrorCode.NONE.code, midFetch.errorCode)
        assertEquals(5L, midFetch.highWatermark)
        val midBatches = RecordBatchCodec.decodeAllBatches(assertNotNull(midFetch.recordsBytes))
        assertEquals(listOf(2L, 3L), midBatches.map { it.baseOffset })
        assertEquals(
            listOf("v2", "v3", "v4"),
            midBatches.flatMap { b -> b.records.map { it.value?.decodeToString() } },
        )

        // 3. Also verify v13 compatibility (inline replica_id) and negative fetchOffset -> OFFSET_OUT_OF_RANGE (1)
        val v13OutOfRange = decodeFetchResponse(
            expectedCorrelationId = 905,
            response = api.handle(
                RequestHeader(ApiKey.FETCH.code, 13, CorrelationId(905), "consumer-v13"),
                BinaryReader(
                    buildFetchRequestBody(
                        apiVersion = 13,
                        topics = listOf(TopicFetchSpec(topicId, listOf(PartitionFetchSpec(0, fetchOffset = -5L)))),
                    ),
                ),
            ),
        ).responses.single().partitions.single()

        assertEquals(ErrorCode.OFFSET_OUT_OF_RANGE.code, v13OutOfRange.errorCode)
        assertEquals(-1L, v13OutOfRange.highWatermark)
    }

    companion object {
        data class PartitionFetchSpec(
            val partitionIndex: Int,
            val fetchOffset: Long,
            val currentLeaderEpoch: Int = -1,
            val lastFetchedEpoch: Int = -1,
            val logStartOffset: Long = -1L,
            val partitionMaxBytes: Int = 1_048_576,
        )

        data class TopicFetchSpec(
            val topicId: UUID,
            val partitions: List<PartitionFetchSpec>,
        )

        class DecodedPartitionFetchResponse(
            val partitionIndex: Int,
            val errorCode: Short,
            val highWatermark: Long,
            val lastStableOffset: Long,
            val logStartOffset: Long,
            val preferredReadReplica: Int,
            val recordsBytes: ByteArray?,
        )

        data class DecodedTopicFetchResponse(
            val topicId: UUID,
            val partitions: List<DecodedPartitionFetchResponse>,
        )

        data class DecodedFetchResponse(
            val throttleTimeMs: Int,
            val errorCode: Short,
            val sessionId: Int,
            val responses: List<DecodedTopicFetchResponse>,
        )

        fun buildFetchRequestBody(
            apiVersion: Short = 16,
            topics: List<TopicFetchSpec>,
            maxWaitMs: Int = 500,
            minBytes: Int = 1,
            maxBytes: Int = 10_485_760,
            isolationLevel: Byte = 0,
            sessionId: Int = 0,
            sessionEpoch: Int = -1,
            rackId: String = "",
        ): ByteArray = BinaryWriter().apply {
            if (apiVersion <= 14) {
                writeInt32(-1) // replica_id (moved to tagged field ReplicaState in v15+)
            }
            writeInt32(maxWaitMs)
            writeInt32(minBytes)
            writeInt32(maxBytes)
            writeInt8(isolationLevel)
            writeInt32(sessionId)
            writeInt32(sessionEpoch)
            writeCompactArray(topics) { topic ->
                writeUuid(topic.topicId)
                writeCompactArray(topic.partitions) { part ->
                    writeInt32(part.partitionIndex)
                    writeInt32(part.currentLeaderEpoch)
                    writeInt64(part.fetchOffset)
                    writeInt32(part.lastFetchedEpoch)
                    writeInt64(part.logStartOffset)
                    writeInt32(part.partitionMaxBytes)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writeCompactArray(emptyList<Unit>()) {} // forgotten_topics_data
            writeCompactString(rackId)
            writeEmptyTagBuffer()
        }.toByteArray()

        fun decodeFetchResponse(
            expectedCorrelationId: Int,
            response: ApiResponse,
        ): DecodedFetchResponse {
            val payload = BinaryWriter().apply {
                response.header.writeTo(this)
                response.writeBody(this)
            }.toByteArray()
            return decodeFetchPayload(expectedCorrelationId, payload)
        }

        fun decodeFetchPayload(
            expectedCorrelationId: Int,
            payload: ByteArray,
        ): DecodedFetchResponse {
            val reader = BinaryReader(payload)
            assertEquals(CorrelationId(expectedCorrelationId), ResponseHeader.readV1(reader).correlationId)

            val throttleTimeMs = reader.readInt32()
            val topErrorCode = reader.readInt16()
            val sessionId = reader.readInt32()
            val responses = reader.readCompactArray {
                val topicId = readUuid()
                val partitions = readCompactArray {
                    val partitionIndex = readInt32()
                    val errorCode = readInt16()
                    val highWatermark = readInt64()
                    val lastStableOffset = readInt64()
                    val logStartOffset = readInt64()
                    readCompactNullableArray {
                        readInt64() // producer_id
                        readInt64() // first_offset
                        skipTagBuffer()
                    }
                    val preferredReadReplica = readInt32()
                    val recordsBytes = readCompactNullableBytes()
                    skipTagBuffer()
                    DecodedPartitionFetchResponse(
                        partitionIndex = partitionIndex,
                        errorCode = errorCode,
                        highWatermark = highWatermark,
                        lastStableOffset = lastStableOffset,
                        logStartOffset = logStartOffset,
                        preferredReadReplica = preferredReadReplica,
                        recordsBytes = recordsBytes,
                    )
                }
                skipTagBuffer()
                DecodedTopicFetchResponse(topicId, partitions)
            }
            assertTrue(reader.readTagBuffer().isEmpty())
            assertEquals(0, reader.remaining)

            return DecodedFetchResponse(
                throttleTimeMs = throttleTimeMs,
                errorCode = topErrorCode,
                sessionId = sessionId,
                responses = responses,
            )
        }
    }
}
