package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.TopicName
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class CreateTopicsApiTest {

    @Test
    fun `creates topics with N partitions in v7 and v5 and persists in ClusterMetadata`(
        @TempDir tempDir: Path,
    ) = runTest {
        val metadata = ClusterMetadata(PartitionLogStore(tempDir)).also { it.initialize() }
        val api = CreateTopicsApi(clusterMetadata = metadata, brokerId = 0)

        // 1. v7 request: explicit 3 partitions + default (-1 -> 1 partition)
        val v7Request = buildCreateTopicsRequestBody(
            topics = listOf(
                TopicSpec(name = "orders", numPartitions = 3),
                TopicSpec(name = "default-part", numPartitions = -1),
            ),
        )
        val v7Header = RequestHeader(
            apiKeyCode = ApiKey.CREATE_TOPICS.code,
            apiVersion = 7,
            correlationId = CorrelationId(10),
            clientId = "admin-client",
        )

        val v7Results = decodeCreateTopicsResponse(
            version = 7,
            expectedCorrelationId = 10,
            response = api.handle(v7Header, BinaryReader(v7Request)),
        )
        assertEquals(2, v7Results.size)

        val ordersRes = v7Results.first { it.name == "orders" }
        assertEquals(ErrorCode.NONE.code, ordersRes.errorCode)
        assertNotEquals(UUID(0L, 0L), ordersRes.topicId)
        assertEquals(3, ordersRes.numPartitions)
        assertEquals(1.toShort(), ordersRes.replicationFactor)

        val defaultRes = v7Results.first { it.name == "default-part" }
        assertEquals(ErrorCode.NONE.code, defaultRes.errorCode)
        assertEquals(1, defaultRes.numPartitions)

        val storedOrders = assertNotNull(metadata.getTopic(TopicName("orders")))
        assertEquals(ordersRes.topicId, storedOrders.topicId)
        assertEquals(3, storedOrders.partitions.size)

        // 2. v5 request (wire format without topic_id UUID)
        val v5Request = buildCreateTopicsRequestBody(
            topics = listOf(TopicSpec(name = "legacy-v5", numPartitions = 2)),
        )
        val v5Header = RequestHeader(
            apiKeyCode = ApiKey.CREATE_TOPICS.code,
            apiVersion = 5,
            correlationId = CorrelationId(11),
            clientId = "admin-v5",
        )
        val v5Results = decodeCreateTopicsResponse(
            version = 5,
            expectedCorrelationId = 11,
            response = api.handle(v5Header, BinaryReader(v5Request)),
        )
        assertEquals(1, v5Results.size)
        assertEquals(ErrorCode.NONE.code, v5Results[0].errorCode)
        assertEquals(2, v5Results[0].numPartitions)
        assertNotNull(metadata.getTopic(TopicName("legacy-v5")))
    }

    @Test
    fun `rejects duplicate topics invalid names invalid partition counts and honors validate_only`(
        @TempDir tempDir: Path,
    ) = runTest {
        val metadata = ClusterMetadata(PartitionLogStore(tempDir)).also { it.initialize() }
        val api = CreateTopicsApi(clusterMetadata = metadata, brokerId = 0)

        // First validate_only = true must NOT persist the topic
        val dryRunReq = buildCreateTopicsRequestBody(
            topics = listOf(TopicSpec(name = "dry-run", numPartitions = 2)),
            validateOnly = true,
        )
        val dryRunHeader = RequestHeader(ApiKey.CREATE_TOPICS.code, 7, CorrelationId(1), "admin")
        val dryRunRes = decodeCreateTopicsResponse(7, 1, api.handle(dryRunHeader, BinaryReader(dryRunReq)))
        assertEquals(ErrorCode.NONE.code, dryRunRes[0].errorCode)
        assertNull(metadata.getTopic(TopicName("dry-run")))

        // Mixed batch with valid, duplicate-in-batch, invalid name, reserved internal name, and invalid partitions
        val mixedReq = buildCreateTopicsRequestBody(
            topics = listOf(
                TopicSpec(name = "valid-topic", numPartitions = 2),
                TopicSpec(name = "valid-topic", numPartitions = 2), // duplicate in same request
                TopicSpec(name = "../traversal", numPartitions = 1),
                TopicSpec(name = "__cluster_metadata", numPartitions = 1),
                TopicSpec(name = "zero-partitions", numPartitions = 0),
            ),
        )
        val header = RequestHeader(ApiKey.CREATE_TOPICS.code, 7, CorrelationId(2), "admin")
        val results = decodeCreateTopicsResponse(7, 2, api.handle(header, BinaryReader(mixedReq)))

        assertEquals(ErrorCode.NONE.code, results[0].errorCode)
        assertEquals(ErrorCode.TOPIC_ALREADY_EXISTS.code, results[1].errorCode)
        assertEquals(ErrorCode.INVALID_TOPIC_EXCEPTION.code, results[2].errorCode)
        assertEquals(ErrorCode.INVALID_TOPIC_EXCEPTION.code, results[3].errorCode)
        assertEquals(ErrorCode.INVALID_PARTITIONS.code, results[4].errorCode)

        // Calling again for already persisted "valid-topic" returns TOPIC_ALREADY_EXISTS (36)
        val dupReq = buildCreateTopicsRequestBody(listOf(TopicSpec(name = "valid-topic", numPartitions = 1)))
        val dupRes = decodeCreateTopicsResponse(7, 3, api.handle(header.copy(correlationId = CorrelationId(3)), BinaryReader(dupReq)))
        assertEquals(ErrorCode.TOPIC_ALREADY_EXISTS.code, dupRes[0].errorCode)
        assertEquals(UUID(0L, 0L), dupRes[0].topicId)
    }

    companion object {
        data class TopicSpec(
            val name: String,
            val numPartitions: Int,
            val replicationFactor: Short = 1,
        )

        data class DecodedCreatedTopic(
            val name: String,
            val topicId: UUID,
            val errorCode: Short,
            val errorMessage: String?,
            val numPartitions: Int,
            val replicationFactor: Short,
        )

        fun buildCreateTopicsRequestBody(
            topics: List<TopicSpec>,
            timeoutMs: Int = 5_000,
            validateOnly: Boolean = false,
        ): ByteArray = BinaryWriter().apply {
            writeCompactArray(topics) { spec ->
                writeCompactString(spec.name)
                writeInt32(spec.numPartitions)
                writeInt16(spec.replicationFactor)
                writeCompactArray(emptyList<Unit>()) {} // assignments
                writeCompactArray(emptyList<Unit>()) {} // configs
                writeEmptyTagBuffer()
            }
            writeInt32(timeoutMs)
            writeBoolean(validateOnly)
            writeEmptyTagBuffer()
        }.toByteArray()

        fun decodeCreateTopicsResponse(
            version: Short,
            expectedCorrelationId: Int,
            response: ApiResponse,
        ): List<DecodedCreatedTopic> {
            val bytes = BinaryWriter().apply {
                response.header.writeTo(this)
                response.writeBody(this)
            }.toByteArray()
            return decodeCreateTopicsPayload(version, expectedCorrelationId, bytes)
        }

        fun decodeCreateTopicsPayload(
            version: Short,
            expectedCorrelationId: Int,
            payload: ByteArray,
        ): List<DecodedCreatedTopic> {
            val reader = BinaryReader(payload)
            assertEquals(CorrelationId(expectedCorrelationId), ResponseHeader.readV1(reader).correlationId)
            assertEquals(0, reader.readInt32()) // throttle_time_ms
            val results = reader.readCompactArray {
                val name = readCompactString()
                val topicId = if (version >= 7) readUuid() else UUID(0L, 0L)
                val errCode = readInt16()
                val errMsg = readCompactNullableString()
                val numParts = readInt32()
                val repFactor = readInt16()
                readCompactNullableArray {
                    readCompactString()
                    readCompactNullableString()
                    readBoolean()
                    readInt8()
                    readBoolean()
                    skipTagBuffer()
                }
                skipTagBuffer()
                DecodedCreatedTopic(name, topicId, errCode, errMsg, numParts, repFactor)
            }
            assertTrue(reader.readTagBuffer().isEmpty())
            assertEquals(0, reader.remaining)
            return results
        }
    }
}
