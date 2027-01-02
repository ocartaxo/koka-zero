package br.com.ocartaxo.kokazero.protocol

import org.junit.jupiter.api.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class HeadersAndEnumsTest {

    @Test
    fun `maps ApiKey and ErrorCode wire values accurately`() {
        assertEquals(ApiKey.PRODUCE, ApiKey.fromCode(0))
        assertEquals(ApiKey.FETCH, ApiKey.fromCode(1))
        assertEquals(ApiKey.METADATA, ApiKey.fromCode(3))
        assertEquals(ApiKey.OFFSET_COMMIT, ApiKey.fromCode(8))
        assertEquals(ApiKey.OFFSET_FETCH, ApiKey.fromCode(9))
        assertEquals(ApiKey.FIND_COORDINATOR, ApiKey.fromCode(10))
        assertEquals(ApiKey.JOIN_GROUP, ApiKey.fromCode(11))
        assertEquals(ApiKey.HEARTBEAT, ApiKey.fromCode(12))
        assertEquals(ApiKey.LEAVE_GROUP, ApiKey.fromCode(13))
        assertEquals(ApiKey.SYNC_GROUP, ApiKey.fromCode(14))
        assertEquals(ApiKey.API_VERSIONS, ApiKey.fromCode(18))
        assertEquals(ApiKey.CREATE_TOPICS, ApiKey.fromCode(19))
        assertEquals(ApiKey.INIT_PRODUCER_ID, ApiKey.fromCode(22))
        assertEquals(ApiKey.ADD_PARTITIONS_TO_TXN, ApiKey.fromCode(24))
        assertEquals(ApiKey.ADD_OFFSETS_TO_TXN, ApiKey.fromCode(25))
        assertEquals(ApiKey.END_TXN, ApiKey.fromCode(26))
        assertEquals(ApiKey.WRITE_TXN_MARKERS, ApiKey.fromCode(27))
        assertEquals(ApiKey.TXN_OFFSET_COMMIT, ApiKey.fromCode(28))
        assertEquals(ApiKey.VOTE, ApiKey.fromCode(52))
        assertEquals(ApiKey.RAFT_APPEND, ApiKey.fromCode(53))
        assertEquals(ApiKey.ALTER_PARTITION, ApiKey.fromCode(56))
        assertEquals(ApiKey.FETCH_SNAPSHOT, ApiKey.fromCode(59))
        assertEquals(ApiKey.SASL_HANDSHAKE, ApiKey.fromCode(17))
        assertEquals(ApiKey.SASL_AUTHENTICATE, ApiKey.fromCode(36))
        assertEquals(ApiKey.BROKER_HEARTBEAT, ApiKey.fromCode(63))
        assertEquals(ApiKey.DESCRIBE_TOPIC_PARTITIONS, ApiKey.fromCode(75))
        assertEquals(26, ApiKey.entries.size)
        assertNull(ApiKey.fromCode(9999))

        assertEquals(ErrorCode.NONE, ErrorCode.fromCode(0))
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, ErrorCode.fromCode(3))
        assertEquals(ErrorCode.NOT_LEADER_OR_FOLLOWER, ErrorCode.fromCode(6))
        assertEquals(ErrorCode.REQUEST_TIMED_OUT, ErrorCode.fromCode(7))
        assertEquals(ErrorCode.COORDINATOR_LOAD_IN_PROGRESS, ErrorCode.fromCode(14))
        assertEquals(ErrorCode.INVALID_TOPIC_EXCEPTION, ErrorCode.fromCode(17))
        assertEquals(ErrorCode.ILLEGAL_GENERATION, ErrorCode.fromCode(22))
        assertEquals(ErrorCode.INCONSISTENT_GROUP_PROTOCOL, ErrorCode.fromCode(23))
        assertEquals(ErrorCode.INVALID_GROUP_ID, ErrorCode.fromCode(24))
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, ErrorCode.fromCode(25))
        assertEquals(ErrorCode.INVALID_SESSION_TIMEOUT, ErrorCode.fromCode(26))
        assertEquals(ErrorCode.REBALANCE_IN_PROGRESS, ErrorCode.fromCode(27))
        assertEquals(ErrorCode.UNSUPPORTED_VERSION, ErrorCode.fromCode(35))
        assertEquals(ErrorCode.TOPIC_ALREADY_EXISTS, ErrorCode.fromCode(36))
        assertEquals(ErrorCode.INVALID_REPLICATION_FACTOR, ErrorCode.fromCode(38))
        assertEquals(ErrorCode.NOT_CONTROLLER, ErrorCode.fromCode(41))
        assertEquals(ErrorCode.TRANSACTION_COORDINATOR_FENCED, ErrorCode.fromCode(52))
        assertEquals(ErrorCode.FENCED_LEADER_EPOCH, ErrorCode.fromCode(74))
        assertEquals(ErrorCode.MEMBER_ID_REQUIRED, ErrorCode.fromCode(79))
        assertEquals(ErrorCode.FENCED_INSTANCE_ID, ErrorCode.fromCode(82))
        assertEquals(ErrorCode.UNSTABLE_OFFSET_COMMIT, ErrorCode.fromCode(88))
        assertEquals(ErrorCode.UNKNOWN_TOPIC_ID, ErrorCode.fromCode(100))
        assertNull(ErrorCode.fromCode(12345))
    }

    @Test
    fun `encodes and decodes RequestHeader v2 with legacy nullable client_id and tag buffer`() {
        val original = RequestHeader(
            apiKeyCode = ApiKey.API_VERSIONS.code,
            apiVersion = 4,
            correlationId = CorrelationId(0x01020304),
            clientId = "kafka-cli",
            taggedFields = emptyList(),
        )

        val encoded = BinaryWriter().apply { original.writeV2(this) }.toByteArray()

        // Wire layout: apiKey(0x0012) + apiVersion(0x0004) + correlationId(0x01020304) +
        // clientId length INT16(0x0009) + "kafka-cli" + TAG_BUFFER(0x00)
        val expected = byteArrayOf(
            0x00, 0x12,
            0x00, 0x04,
            0x01, 0x02, 0x03, 0x04,
            0x00, 0x09,
            'k'.code.toByte(), 'a'.code.toByte(), 'f'.code.toByte(), 'k'.code.toByte(), 'a'.code.toByte(),
            '-'.code.toByte(), 'c'.code.toByte(), 'l'.code.toByte(), 'i'.code.toByte(),
            0x00,
        )
        assertContentEquals(expected, encoded)

        val decoded = RequestHeader.readV2(BinaryReader(encoded))
        assertEquals(original, decoded)
        assertEquals(ApiKey.API_VERSIONS, decoded.apiKey)
    }

    @Test
    fun `encodes and decodes RequestHeader v2 with null client_id and RequestHeader v1 without tag buffer`() {
        val headerV2NullClient = RequestHeader(
            apiKeyCode = ApiKey.DESCRIBE_TOPIC_PARTITIONS.code,
            apiVersion = 0,
            correlationId = CorrelationId(7),
            clientId = null,
            taggedFields = listOf(TaggedField(1u, byteArrayOf(0x2A))),
        )
        val bytesV2 = BinaryWriter().apply { headerV2NullClient.writeV2(this) }.toByteArray()
        assertEquals(headerV2NullClient, RequestHeader.readV2(BinaryReader(bytesV2)))

        val headerV1 = RequestHeader(
            apiKeyCode = ApiKey.API_VERSIONS.code,
            apiVersion = 2,
            correlationId = CorrelationId(42),
            clientId = "legacy-client",
        )
        val bytesV1 = BinaryWriter().apply { headerV1.writeV1(this) }.toByteArray()
        val decodedV1 = RequestHeader.readV1(BinaryReader(bytesV1))
        assertEquals(headerV1, decodedV1)
        assertTrue(decodedV1.taggedFields.isEmpty())
    }

    @Test
    fun `encodes and decodes ResponseHeader v0 and v1 exact byte layouts`() {
        val v0: ResponseHeader = ResponseHeader.V0(CorrelationId(0x0A0B0C0D))
        val v0Bytes = BinaryWriter().apply { v0.writeTo(this) }.toByteArray()
        assertContentEquals(byteArrayOf(0x0A, 0x0B, 0x0C, 0x0D), v0Bytes)
        assertEquals(v0, ResponseHeader.readV0(BinaryReader(v0Bytes)))

        val v1: ResponseHeader = ResponseHeader.V1(CorrelationId(0x0A0B0C0D))
        val v1Bytes = BinaryWriter().apply { v1.writeTo(this) }.toByteArray()
        assertContentEquals(byteArrayOf(0x0A, 0x0B, 0x0C, 0x0D, 0x00), v1Bytes)
        assertEquals(v1, ResponseHeader.readV1(BinaryReader(v1Bytes)))
    }
}
