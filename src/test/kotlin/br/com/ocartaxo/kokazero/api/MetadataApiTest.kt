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
import br.com.ocartaxo.kokazero.storage.TopicName
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class MetadataApiTest {

    @Test
    fun `returns broker descriptor and all user topics when topics array is null in v12 and v9`(
        @TempDir tempDir: Path,
    ) = runTest {
        val metadata = ClusterMetadata(PartitionLogStore(tempDir)).also { it.initialize() }
        val invoicesId = UUID.fromString("11111111-1111-1111-1111-111111111111")
        metadata.registerTopic(
            name = TopicName("invoices"),
            topicId = invoicesId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), invoicesId, leaderId = 7, leaderEpoch = 0, replicas = listOf(7), isr = listOf(7)),
                PartitionMetadata(PartitionId(1), invoicesId, leaderId = 7, leaderEpoch = 0, replicas = listOf(7), isr = listOf(7)),
            ),
        )

        val api = MetadataApi(
            clusterMetadata = metadata,
            brokerId = 7,
            advertisedHost = "127.0.0.1",
            portProvider = { 19092 },
        )

        // 1. Metadata v12 with topics = null (discover all topics)
        val v12Body = buildMetadataRequestBody(version = 12, topics = null)
        val v12Resp = decodeMetadataResponse(
            version = 12,
            expectedCorrelationId = 50,
            response = api.handle(
                RequestHeader(ApiKey.METADATA.code, 12, CorrelationId(50), "kafka-client"),
                BinaryReader(v12Body),
            ),
        )

        assertEquals(listOf(Triple(7, "127.0.0.1", 19092)), v12Resp.brokers)
        assertEquals(7, v12Resp.controllerId)
        assertEquals(1, v12Resp.topics.size)
        assertEquals("invoices", v12Resp.topics[0].name)
        assertEquals(invoicesId, v12Resp.topics[0].topicId)
        assertEquals(listOf(0, 1), v12Resp.topics[0].partitionIndices)

        // 2. Metadata v9 with empty topics list [] (brokers only)
        val v9EmptyBody = buildMetadataRequestBody(version = 9, topics = emptyList())
        val v9Resp = decodeMetadataResponse(
            version = 9,
            expectedCorrelationId = 51,
            response = api.handle(
                RequestHeader(ApiKey.METADATA.code, 9, CorrelationId(51), "legacy-flexible"),
                BinaryReader(v9EmptyBody),
            ),
        )
        assertEquals(listOf(Triple(7, "127.0.0.1", 19092)), v9Resp.brokers)
        assertTrue(v9Resp.topics.isEmpty())
    }

    @Test
    fun `queries specific topics by name or UUID and reports UNKNOWN_TOPIC_OR_PARTITION or UNKNOWN_TOPIC_ID`(
        @TempDir tempDir: Path,
    ) = runTest {
        val metadata = ClusterMetadata(PartitionLogStore(tempDir)).also { it.initialize() }
        val knownId = UUID.fromString("22222222-2222-2222-2222-222222222222")
        val unknownId = UUID.fromString("99999999-9999-9999-9999-999999999999")
        metadata.registerTopic(
            name = TopicName("analytics"),
            topicId = knownId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), knownId, leaderId = 0, leaderEpoch = 0, replicas = listOf(0), isr = listOf(0)),
            ),
        )

        val api = MetadataApi(
            clusterMetadata = metadata,
            brokerId = 0,
            advertisedHost = "localhost",
            portProvider = { 9092 },
        )

        val reqBody = buildMetadataRequestBody(
            version = 12,
            topics = listOf(
                RequestedTopic(topicId = knownId, name = null),
                RequestedTopic(topicId = unknownId, name = null),
                RequestedTopic(topicId = UUID(0L, 0L), name = "missing-by-name"),
            ),
        )
        val decoded = decodeMetadataResponse(
            version = 12,
            expectedCorrelationId = 60,
            response = api.handle(
                RequestHeader(ApiKey.METADATA.code, 12, CorrelationId(60), "uuid-client"),
                BinaryReader(reqBody),
            ),
        )

        assertEquals(3, decoded.topics.size)
        assertEquals(ErrorCode.NONE.code, decoded.topics[0].errorCode)
        assertEquals("analytics", decoded.topics[0].name)
        assertEquals(knownId, decoded.topics[0].topicId)

        assertEquals(ErrorCode.UNKNOWN_TOPIC_ID.code, decoded.topics[1].errorCode)
        assertEquals(unknownId, decoded.topics[1].topicId)

        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code, decoded.topics[2].errorCode)
        assertEquals("missing-by-name", decoded.topics[2].name)
    }

    companion object {
        data class RequestedTopic(
            val topicId: UUID = UUID(0L, 0L),
            val name: String?,
        )

        data class DecodedMetadataTopic(
            val errorCode: Short,
            val name: String?,
            val topicId: UUID,
            val isInternal: Boolean,
            val partitionIndices: List<Int>,
        )

        data class DecodedMetadataResponse(
            val brokers: List<Triple<Int, String, Int>>,
            val clusterId: String?,
            val controllerId: Int,
            val topics: List<DecodedMetadataTopic>,
        )

        fun buildMetadataRequestBody(
            version: Short,
            topics: List<RequestedTopic>?,
            allowAutoTopicCreation: Boolean = false,
        ): ByteArray = BinaryWriter().apply {
            writeCompactNullableArray(topics) { item ->
                if (version >= 10) {
                    writeUuid(item.topicId)
                }
                writeCompactNullableString(item.name)
                writeEmptyTagBuffer()
            }
            writeBoolean(allowAutoTopicCreation)
            if (version in 9..10) {
                writeBoolean(false) // include_cluster_authorized_operations
            }
            writeBoolean(false) // include_topic_authorized_operations
            writeEmptyTagBuffer()
        }.toByteArray()

        fun decodeMetadataResponse(
            version: Short,
            expectedCorrelationId: Int,
            response: ApiResponse,
        ): DecodedMetadataResponse {
            val bytes = BinaryWriter().apply {
                response.header.writeTo(this)
                response.writeBody(this)
            }.toByteArray()
            return decodeMetadataPayload(version, expectedCorrelationId, bytes)
        }

        fun decodeMetadataPayload(
            version: Short,
            expectedCorrelationId: Int,
            payload: ByteArray,
        ): DecodedMetadataResponse {
            val reader = BinaryReader(payload)
            assertEquals(CorrelationId(expectedCorrelationId), ResponseHeader.readV1(reader).correlationId)
            assertEquals(0, reader.readInt32()) // throttle_time_ms

            val brokers = reader.readCompactArray {
                val nodeId = readInt32()
                val host = readCompactString()
                val port = readInt32()
                readCompactNullableString() // rack
                skipTagBuffer()
                Triple(nodeId, host, port)
            }
            val clusterId = reader.readCompactNullableString()
            val controllerId = reader.readInt32()

            val topics = reader.readCompactArray {
                val err = readInt16()
                val name = readCompactNullableString()
                val topicId = if (version >= 10) readUuid() else UUID(0L, 0L)
                val isInternal = readBoolean()
                val partIndices = readCompactArray {
                    readInt16() // partition error_code
                    val pIndex = readInt32()
                    readInt32() // leader_id
                    readInt32() // leader_epoch
                    readCompactArray { readInt32() } // replicas
                    readCompactArray { readInt32() } // isr
                    readCompactArray { readInt32() } // offline_replicas
                    skipTagBuffer()
                    pIndex
                }
                readInt32() // topic_authorized_operations
                skipTagBuffer()
                DecodedMetadataTopic(err, name, topicId, isInternal, partIndices)
            }

            if (version in 9..10) {
                reader.readInt32() // cluster_authorized_operations
            }
            assertTrue(reader.readTagBuffer().isEmpty())
            assertEquals(0, reader.remaining)

            return DecodedMetadataResponse(brokers, clusterId, controllerId, topics)
        }
    }
}
