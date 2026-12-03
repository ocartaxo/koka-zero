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
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class DescribeTopicPartitionsApiTest {

    @Test
    fun `returns UNKNOWN_TOPIC_OR_PARTITION 3 zero UUID and next_cursor -1 for unknown topic`(
        @TempDir tempDir: Path,
    ) = runTest {
        val metadata = ClusterMetadata(PartitionLogStore(tempDir)).also { it.initialize() }
        val api = DescribeTopicPartitionsApi(metadata)

        val requestBody = buildDescribeRequestBody(topicNames = listOf("ghost-topic"))
        val header = RequestHeader(
            apiKeyCode = ApiKey.DESCRIBE_TOPIC_PARTITIONS.code,
            apiVersion = 0,
            correlationId = CorrelationId(404),
            clientId = "unit-spec",
        )

        val response = api.handle(header, BinaryReader(requestBody))
        val encoded = BinaryWriter().apply {
            response.header.writeTo(this)
            response.writeBody(this)
        }.toByteArray()

        val reader = BinaryReader(encoded)
        assertEquals(CorrelationId(404), ResponseHeader.readV1(reader).correlationId)
        assertEquals(0, reader.readInt32()) // throttle_time_ms

        val topics = reader.readCompactArray {
            DecodedDescribedTopic.readFrom(this)
        }
        assertEquals(1, topics.size)
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code, topics[0].errorCode)
        assertEquals("ghost-topic", topics[0].name)
        assertEquals(UUID(0L, 0L), topics[0].topicId)
        assertFalse(topics[0].isInternal)
        assertTrue(topics[0].partitions.isEmpty())

        assertEquals((-1).toByte(), reader.readInt8()) // next_cursor = -1 (null)
        assertTrue(reader.readTagBuffer().isEmpty())
        assertEquals(0, reader.remaining)
    }

    @Test
    fun `returns multiple topics sorted alphabetically with single and multiple partitions`(
        @TempDir tempDir: Path,
    ) = runTest {
        val metadata = ClusterMetadata(PartitionLogStore(tempDir)).also { it.initialize() }
        val zetaId = UUID.fromString("00000000-0000-0000-0000-000000000099")
        val alphaId = UUID.fromString("00000000-0000-0000-0000-000000000001")

        metadata.registerTopic(
            name = TopicName("zeta"),
            topicId = zetaId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), zetaId, leaderId = 0, leaderEpoch = 1, replicas = listOf(0), isr = listOf(0)),
            ),
        )
        metadata.registerTopic(
            name = TopicName("alpha"),
            topicId = alphaId,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), alphaId, leaderId = 0, leaderEpoch = 0, replicas = listOf(0), isr = listOf(0)),
                PartitionMetadata(PartitionId(1), alphaId, leaderId = 0, leaderEpoch = 0, replicas = listOf(0), isr = listOf(0)),
                PartitionMetadata(PartitionId(2), alphaId, leaderId = 0, leaderEpoch = 0, replicas = listOf(0), isr = listOf(0)),
            ),
        )

        val api = DescribeTopicPartitionsApi(metadata)
        // Request intentionally unsorted: ["zeta", "missing", "alpha"]
        val requestBody = buildDescribeRequestBody(topicNames = listOf("zeta", "missing", "alpha"))
        val header = RequestHeader(
            apiKeyCode = ApiKey.DESCRIBE_TOPIC_PARTITIONS.code,
            apiVersion = 0,
            correlationId = CorrelationId(200),
            clientId = "unit-spec",
        )

        val response = api.handle(header, BinaryReader(requestBody))
        val encoded = BinaryWriter().apply {
            response.header.writeTo(this)
            response.writeBody(this)
        }.toByteArray()

        val reader = BinaryReader(encoded)
        assertEquals(CorrelationId(200), ResponseHeader.readV1(reader).correlationId)
        assertEquals(0, reader.readInt32()) // throttle_time_ms

        val topics = reader.readCompactArray { DecodedDescribedTopic.readFrom(this) }
        assertEquals(listOf("alpha", "missing", "zeta"), topics.map { it.name })

        // alpha -> 3 partitions
        assertEquals(ErrorCode.NONE.code, topics[0].errorCode)
        assertEquals(alphaId, topics[0].topicId)
        assertEquals(listOf(0, 1, 2), topics[0].partitions.map { it.partitionIndex })

        // missing -> UNKNOWN_TOPIC_OR_PARTITION
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION.code, topics[1].errorCode)
        assertEquals(UUID(0L, 0L), topics[1].topicId)
        assertTrue(topics[1].partitions.isEmpty())

        // zeta -> 1 partition
        assertEquals(ErrorCode.NONE.code, topics[2].errorCode)
        assertEquals(zetaId, topics[2].topicId)
        assertEquals(listOf(0), topics[2].partitions.map { it.partitionIndex })
        assertEquals(1, topics[2].partitions[0].leaderEpoch)

        assertEquals((-1).toByte(), reader.readInt8()) // next_cursor = -1
        assertTrue(reader.readTagBuffer().isEmpty())
        assertEquals(0, reader.remaining)
    }

    companion object {
        fun buildDescribeRequestBody(
            topicNames: List<String>,
            responsePartitionLimit: Int = 2000,
        ): ByteArray = BinaryWriter().apply {
            writeCompactArray(topicNames) { name ->
                writeCompactString(name)
                writeEmptyTagBuffer()
            }
            writeInt32(responsePartitionLimit)
            writeInt8(-1) // null cursor
            writeEmptyTagBuffer()
        }.toByteArray()
    }

    data class DecodedDescribedPartition(
        val errorCode: Short,
        val partitionIndex: Int,
        val leaderId: Int,
        val leaderEpoch: Int,
        val replicas: List<Int>,
        val isr: List<Int>,
    )

    data class DecodedDescribedTopic(
        val errorCode: Short,
        val name: String?,
        val topicId: UUID,
        val isInternal: Boolean,
        val partitions: List<DecodedDescribedPartition>,
        val topicAuthorizedOperations: Int,
    ) {
        companion object {
            fun readFrom(reader: BinaryReader): DecodedDescribedTopic {
                val errorCode = reader.readInt16()
                val name = reader.readCompactNullableString()
                val topicId = reader.readUuid()
                val isInternal = reader.readBoolean()
                val partitions = reader.readCompactArray {
                    val pErr = readInt16()
                    val pIdx = readInt32()
                    val leader = readInt32()
                    val epoch = readInt32()
                    val replicas = readCompactArray { readInt32() }
                    val isr = readCompactArray { readInt32() }
                    readCompactNullableArray { readInt32() } // eligible_leader_replicas
                    readCompactNullableArray { readInt32() } // last_known_elr
                    readCompactArray { readInt32() } // offline_replicas
                    skipTagBuffer()
                    DecodedDescribedPartition(pErr, pIdx, leader, epoch, replicas, isr)
                }
                val ops = reader.readInt32()
                reader.skipTagBuffer()
                return DecodedDescribedTopic(errorCode, name, topicId, isInternal, partitions, ops)
            }
        }
    }
}
