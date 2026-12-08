package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.coordinator.GroupState
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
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
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class ConsumerGroupApisIntegrationTest {

    @Test
    fun `executes full wire protocol lifecycle across TCP FindCoordinator JoinGroup SyncGroup Heartbeat OffsetCommit broker restart OffsetFetch LeaveGroup and heartbeat timeout`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val clock = MutableClock(10_000_000L)
        val groupName = "e2e-billing-group"
        val topicName = "billing-events"

        // ==================== PHASE 1: Boot Broker #1, 2 TCP Consumers Join, Sync, Heartbeat, Commit, Leave & Expire ====================
        val runtime1 = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--broker-id=0",
                "--port=0",
                "--log-dirs=$tempDir",
                "--flush-on-produce=true",
                "--offsets-topic-num-partitions=4",
                "--group-min-session-timeout-ms=500",
                "--group-max-session-timeout-ms=30000",
                "--group-initial-rebalance-delay-ms=80",
                "--metrics-interval-ms=0",
            ),
            env = emptyMap(),
            clock = clock,
        )
        runtime1.start()

        try {
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                // 1. Verify ApiVersions (v4) advertises all 7 new coordination APIs (8..14)
                aSocket(selector).tcp().connect("127.0.0.1", runtime1.boundPort).use { adminSock ->
                    val input = adminSock.openReadChannel()
                    val output = adminSock.openWriteChannel(autoFlush = true)

                    sendFrame(output) {
                        RequestHeader(ApiKey.API_VERSIONS.code, 4, CorrelationId(1), "cg-admin").writeV2(this)
                        writeCompactString("koka-cg-test")
                        writeCompactString("1.0")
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
                        key to (min..max)
                    }.toMap()

                    assertTrue(8 in advertised.getValue(ApiKey.OFFSET_COMMIT.code))
                    assertTrue(9 in advertised.getValue(ApiKey.OFFSET_FETCH.code))
                    assertTrue(6 in advertised.getValue(ApiKey.FIND_COORDINATOR.code))
                    assertTrue(9 in advertised.getValue(ApiKey.JOIN_GROUP.code))
                    assertTrue(4 in advertised.getValue(ApiKey.HEARTBEAT.code))
                    assertTrue(5 in advertised.getValue(ApiKey.LEAVE_GROUP.code))
                    assertTrue(5 in advertised.getValue(ApiKey.SYNC_GROUP.code))

                    // 2. FindCoordinator (v3 single-key & v4 batched) -> points to boundPort on broker 0
                    sendFrame(output) {
                        RequestHeader(ApiKey.FIND_COORDINATOR.code, 3, CorrelationId(2), "cg-admin").writeV2(this)
                        writeCompactString(groupName)
                        writeInt8(FindCoordinatorApi.KEY_TYPE_GROUP)
                        writeEmptyTagBuffer()
                    }
                    val fcV3 = BinaryReader(readFrame(input))
                    ResponseHeader.readV1(fcV3)
                    assertEquals(0, fcV3.readInt32()) // throttle_time_ms
                    assertEquals(ErrorCode.NONE.code, fcV3.readInt16())
                    fcV3.readCompactNullableString()
                    assertEquals(0, fcV3.readInt32())
                    assertEquals("127.0.0.1", fcV3.readCompactString())
                    assertEquals(runtime1.boundPort, fcV3.readInt32())
                    fcV3.skipTagBuffer()

                    sendFrame(output) {
                        RequestHeader(ApiKey.FIND_COORDINATOR.code, 4, CorrelationId(3), "cg-admin").writeV2(this)
                        writeInt8(FindCoordinatorApi.KEY_TYPE_GROUP)
                        writeCompactArray(listOf(groupName)) { writeCompactString(it) }
                        writeEmptyTagBuffer()
                    }
                    val fcV4 = BinaryReader(readFrame(input))
                    ResponseHeader.readV1(fcV4)
                    fcV4.readInt32()
                    val fcEntries = fcV4.readCompactArray {
                        val key = readCompactString()
                        val nodeId = readInt32()
                        val host = readCompactString()
                        val port = readInt32()
                        val err = readInt16()
                        readCompactNullableString()
                        skipTagBuffer()
                        Triple(key, nodeId to port, err)
                    }
                    fcV4.skipTagBuffer()
                    assertEquals(Triple(groupName, 0 to runtime1.boundPort, ErrorCode.NONE.code), fcEntries.single())

                    // 3. CreateTopics (v7) -> create "billing-events" with 2 partitions
                    sendFrame(output) {
                        RequestHeader(ApiKey.CREATE_TOPICS.code, 7, CorrelationId(4), "cg-admin").writeV2(this)
                        writeBytes(
                            CreateTopicsApiTest.buildCreateTopicsRequestBody(
                                topics = listOf(CreateTopicsApiTest.Companion.TopicSpec(topicName, numPartitions = 2)),
                            ),
                        )
                    }
                    val created = CreateTopicsApiTest.decodeCreateTopicsPayload(7, 4, readFrame(input))
                    assertEquals(ErrorCode.NONE.code, created.single().errorCode)
                }

                // 4. Two concurrent TCP consumers join the same group (JoinGroup v9)
                val joinC1Def = async(Dispatchers.IO) {
                    aSocket(selector).tcp().connect("127.0.0.1", runtime1.boundPort).use { s ->
                        sendJoinGroupV9(
                            output = s.openWriteChannel(autoFlush = true),
                            correlationId = 101,
                            clientId = "tcp-c1",
                            groupId = groupName,
                            memberId = "",
                            sessionTimeoutMs = 2_000,
                            protocolName = "range",
                            metadata = byteArrayOf(0x01, 0x0A),
                        )
                        readJoinGroupV9(101, readFrame(s.openReadChannel()))
                    }
                }
                val joinC2Def = async(Dispatchers.IO) {
                    delay(15)
                    aSocket(selector).tcp().connect("127.0.0.1", runtime1.boundPort).use { s ->
                        sendJoinGroupV9(
                            output = s.openWriteChannel(autoFlush = true),
                            correlationId = 102,
                            clientId = "tcp-c2",
                            groupId = groupName,
                            memberId = "",
                            sessionTimeoutMs = 2_000,
                            protocolName = "range",
                            metadata = byteArrayOf(0x02, 0x0B),
                        )
                        readJoinGroupV9(102, readFrame(s.openReadChannel()))
                    }
                }

                val join1 = joinC1Def.await()
                val join2 = joinC2Def.await()
                assertEquals(ErrorCode.NONE.code, join1.errorCode)
                assertEquals(ErrorCode.NONE.code, join2.errorCode)
                assertEquals(1, join1.generationId)
                assertEquals(1, join2.generationId)
                assertEquals("range", join1.protocolName)

                val (leader, follower) = if (join1.memberId == join1.leaderId) join1 to join2 else join2 to join1
                assertEquals(2, leader.memberCount)
                assertEquals(0, follower.memberCount)

                // 5. SyncGroup (v5) over two concurrent TCP sockets
                val leaderAssign = "billing-events:0".encodeToByteArray()
                val followerAssign = "billing-events:1".encodeToByteArray()

                val followerSyncDef = async(Dispatchers.IO) {
                    aSocket(selector).tcp().connect("127.0.0.1", runtime1.boundPort).use { s ->
                        sendSyncGroupV5(
                            output = s.openWriteChannel(autoFlush = true),
                            correlationId = 202,
                            clientId = "tcp-follower",
                            groupId = groupName,
                            generationId = 1,
                            memberId = follower.memberId,
                            assignments = emptyList(),
                        )
                        readSyncGroupV5(202, readFrame(s.openReadChannel()))
                    }
                }
                val leaderSync = aSocket(selector).tcp().connect("127.0.0.1", runtime1.boundPort).use { s ->
                    delay(15)
                    sendSyncGroupV5(
                        output = s.openWriteChannel(autoFlush = true),
                        correlationId = 201,
                        clientId = "tcp-leader",
                        groupId = groupName,
                        generationId = 1,
                        memberId = leader.memberId,
                        assignments = listOf(
                            leader.memberId to leaderAssign,
                            follower.memberId to followerAssign,
                        ),
                    )
                    readSyncGroupV5(201, readFrame(s.openReadChannel()))
                }
                val followerSync = followerSyncDef.await()
                assertContentEquals(leaderAssign, leaderSync)
                assertContentEquals(followerAssign, followerSync)

                // 6. Heartbeat (v4) + OffsetCommit (v9) by active members
                aSocket(selector).tcp().connect("127.0.0.1", runtime1.boundPort).use { s ->
                    val input = s.openReadChannel()
                    val output = s.openWriteChannel(autoFlush = true)

                    sendFrame(output) {
                        RequestHeader(ApiKey.HEARTBEAT.code, 4, CorrelationId(301), "tcp-leader").writeV2(this)
                        writeCompactString(groupName)
                        writeInt32(1)
                        writeCompactString(leader.memberId)
                        writeCompactNullableString(null)
                        writeEmptyTagBuffer()
                    }
                    val hbReader = BinaryReader(readFrame(input))
                    ResponseHeader.readV1(hbReader)
                    hbReader.readInt32()
                    assertEquals(ErrorCode.NONE.code, hbReader.readInt16())
                    hbReader.skipTagBuffer()

                    // OffsetCommit v9: commit partition 0 = 42, partition 1 = 99
                    sendFrame(output) {
                        RequestHeader(ApiKey.OFFSET_COMMIT.code, 9, CorrelationId(302), "tcp-leader").writeV2(this)
                        writeCompactString(groupName)
                        writeInt32(1) // generation_id_or_member_epoch
                        writeCompactString(leader.memberId)
                        writeCompactNullableString(null) // group_instance_id
                        writeCompactArray(listOf(topicName)) { t ->
                            writeCompactString(t)
                            writeCompactArray(listOf(0 to 42L, 1 to 99L)) { (partIdx, off) ->
                                writeInt32(partIdx)
                                writeInt64(off)
                                writeInt32(0) // committed_leader_epoch
                                writeCompactNullableString("meta-p$partIdx")
                                writeEmptyTagBuffer()
                            }
                            writeEmptyTagBuffer()
                        }
                        writeEmptyTagBuffer()
                    }
                    val ocReader = BinaryReader(readFrame(input))
                    ResponseHeader.readV1(ocReader)
                    ocReader.readInt32()
                    val ocPartErrors = ocReader.readCompactArray {
                        readCompactString()
                        val errs = readCompactArray {
                            val p = readInt32()
                            val e = readInt16()
                            skipTagBuffer()
                            p to e
                        }
                        skipTagBuffer()
                        errs
                    }.flatten()
                    ocReader.skipTagBuffer()
                    assertEquals(listOf(0 to ErrorCode.NONE.code, 1 to ErrorCode.NONE.code), ocPartErrors)

                    // 7. Follower leaves explicitly via LeaveGroup (v5) -> leader Heartbeat immediately gets REBALANCE_IN_PROGRESS!
                    sendFrame(output) {
                        RequestHeader(ApiKey.LEAVE_GROUP.code, 5, CorrelationId(303), "tcp-follower").writeV2(this)
                        writeCompactString(groupName)
                        writeCompactArray(listOf(follower.memberId)) { mid ->
                            writeCompactString(mid)
                            writeCompactNullableString(null) // group_instance_id
                            writeCompactNullableString("graceful-shutdown") // reason (v5)
                            writeEmptyTagBuffer()
                        }
                        writeEmptyTagBuffer()
                    }
                    val lgReader = BinaryReader(readFrame(input))
                    ResponseHeader.readV1(lgReader)
                    lgReader.readInt32()
                    assertEquals(ErrorCode.NONE.code, lgReader.readInt16())
                    val memberLeaveErr = lgReader.readCompactArray {
                        readCompactString()
                        readCompactNullableString()
                        val e = readInt16()
                        skipTagBuffer()
                        e
                    }
                    lgReader.skipTagBuffer()
                    assertEquals(listOf(ErrorCode.NONE.code), memberLeaveErr)

                    sendFrame(output) {
                        RequestHeader(ApiKey.HEARTBEAT.code, 4, CorrelationId(304), "tcp-leader").writeV2(this)
                        writeCompactString(groupName)
                        writeInt32(1)
                        writeCompactString(leader.memberId)
                        writeCompactNullableString(null)
                        writeEmptyTagBuffer()
                    }
                    val hbRebalance = BinaryReader(readFrame(input))
                    ResponseHeader.readV1(hbRebalance)
                    hbRebalance.readInt32()
                    assertEquals(ErrorCode.REBALANCE_IN_PROGRESS.code, hbRebalance.readInt16())
                    hbRebalance.skipTagBuffer()

                    // Leader rejoins alone in Generation 2 & stabilizes, then expires when clock advances past sessionTimeoutMs
                    sendJoinGroupV9(
                        output = output,
                        correlationId = 305,
                        clientId = "tcp-leader",
                        groupId = groupName,
                        memberId = leader.memberId,
                        sessionTimeoutMs = 1_000,
                        protocolName = "range",
                        metadata = byteArrayOf(0x01),
                    )
                    val gen2Leader = readJoinGroupV9(305, readFrame(input))
                    assertEquals(2, gen2Leader.generationId)
                    assertEquals(1, gen2Leader.memberCount)

                    sendSyncGroupV5(
                        output = output,
                        correlationId = 306,
                        clientId = "tcp-leader",
                        groupId = groupName,
                        generationId = 2,
                        memberId = leader.memberId,
                        assignments = listOf(leader.memberId to "billing-events:0,1".encodeToByteArray()),
                    )
                    readSyncGroupV5(306, readFrame(input))
                }

                // Advance clock past 1_000ms session timeout and trigger deterministic eviction
                clock.advanceBy(1_500L)
                val evicted = runtime1.groupCoordinator.evictExpiredMembers(clock.millis())
                assertEquals(1, evicted)
                assertEquals(
                    GroupState.EMPTY,
                    assertNotNull(runtime1.groupCoordinator.snapshotGroup(GroupId(groupName))).state,
                )
            }
        } finally {
            runtime1.shutdown()
        }

        // ==================== PHASE 2: Restart Broker #2 on Same Log Directory & OffsetFetch (v7 & v9) ====================
        val runtime2 = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--broker-id=0",
                "--port=0",
                "--log-dirs=$tempDir",
                "--flush-on-produce=true",
                "--offsets-topic-num-partitions=4",
                "--metrics-interval-ms=0",
            ),
            env = emptyMap(),
            clock = clock,
        )
        runtime2.start()

        try {
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", runtime2.boundPort).use { sock ->
                    val input = sock.openReadChannel()
                    val output = sock.openWriteChannel(autoFlush = true)

                    // OffsetFetch v7 (single-group, explicit partitions including an uncommitted partition 2)
                    sendFrame(output) {
                        RequestHeader(ApiKey.OFFSET_FETCH.code, 7, CorrelationId(401), "post-restart").writeV2(this)
                        writeCompactString(groupName)
                        writeCompactNullableArray(listOf(topicName to listOf(0, 1, 2))) { (t, parts) ->
                            writeCompactString(t)
                            writeCompactArray(parts) { writeInt32(it) }
                            writeEmptyTagBuffer()
                        }
                        writeBoolean(false) // require_stable
                        writeEmptyTagBuffer()
                    }
                    val ofV7 = BinaryReader(readFrame(input))
                    ResponseHeader.readV1(ofV7)
                    ofV7.readInt32()
                    val v7Parts = ofV7.readCompactArray {
                        readCompactString()
                        val ps = readCompactArray {
                            val idx = readInt32()
                            val off = readInt64()
                            readInt32() // leader_epoch
                            val meta = readCompactNullableString()
                            val err = readInt16()
                            skipTagBuffer()
                            Triple(idx, off, meta to err)
                        }
                        skipTagBuffer()
                        ps
                    }.flatten()
                    assertEquals(ErrorCode.NONE.code, ofV7.readInt16())
                    ofV7.skipTagBuffer()

                    assertEquals(Triple(0, 42L, "meta-p0" to ErrorCode.NONE.code), v7Parts[0])
                    assertEquals(Triple(1, 99L, "meta-p1" to ErrorCode.NONE.code), v7Parts[1])
                    assertEquals(Triple(2, -1L, null to ErrorCode.NONE.code), v7Parts[2])

                    // OffsetFetch v9 (batched multi-group with null wildcard topics -> returns all committed offsets!)
                    sendFrame(output) {
                        RequestHeader(ApiKey.OFFSET_FETCH.code, 9, CorrelationId(402), "post-restart").writeV2(this)
                        writeCompactArray(listOf(groupName)) { g ->
                            writeCompactString(g)
                            writeCompactNullableString(null) // member_id
                            writeInt32(-1) // member_epoch
                            writeCompactNullableArray<Unit>(null) {} // wildcard null topics
                            writeEmptyTagBuffer()
                        }
                        writeBoolean(false) // require_stable
                        writeEmptyTagBuffer()
                    }
                    val ofV9 = BinaryReader(readFrame(input))
                    ResponseHeader.readV1(ofV9)
                    ofV9.readInt32()
                    val v9Groups = ofV9.readCompactArray {
                        val g = readCompactString()
                        val topics = readCompactArray {
                            val t = readCompactString()
                            val ps = readCompactArray {
                                val idx = readInt32()
                                val off = readInt64()
                                readInt32()
                                readCompactNullableString()
                                readInt16()
                                skipTagBuffer()
                                idx to off
                            }
                            skipTagBuffer()
                            t to ps
                        }
                        val err = readInt16()
                        skipTagBuffer()
                        Triple(g, err, topics)
                    }
                    ofV9.skipTagBuffer()

                    val singleGroup = v9Groups.single()
                    assertEquals(groupName, singleGroup.first)
                    assertEquals(ErrorCode.NONE.code, singleGroup.second)
                    assertEquals(listOf(topicName to listOf(0 to 42L, 1 to 99L)), singleGroup.third)
                }
            }
        } finally {
            runtime2.shutdown()
        }
    }

    private data class DecodedJoinV9(
        val errorCode: Short,
        val generationId: Int,
        val protocolName: String?,
        val leaderId: String,
        val memberId: String,
        val memberCount: Int,
    )

    private suspend fun sendJoinGroupV9(
        output: ByteWriteChannel,
        correlationId: Int,
        clientId: String,
        groupId: String,
        memberId: String,
        sessionTimeoutMs: Int,
        protocolName: String,
        metadata: ByteArray,
    ) {
        sendFrame(output) {
            RequestHeader(ApiKey.JOIN_GROUP.code, 9, CorrelationId(correlationId), clientId).writeV2(this)
            writeCompactString(groupId)
            writeInt32(sessionTimeoutMs)
            writeInt32(sessionTimeoutMs) // rebalance_timeout_ms
            writeCompactString(memberId)
            writeCompactNullableString(null) // group_instance_id
            writeCompactString("consumer") // protocol_type
            writeCompactArray(listOf(protocolName to metadata)) { (name, meta) ->
                writeCompactString(name)
                writeCompactBytes(meta)
                writeEmptyTagBuffer()
            }
            writeCompactNullableString(null) // reason
            writeEmptyTagBuffer()
        }
    }

    private fun readJoinGroupV9(expectedCorrelationId: Int, payload: ByteArray): DecodedJoinV9 {
        val reader = BinaryReader(payload)
        assertEquals(CorrelationId(expectedCorrelationId), ResponseHeader.readV1(reader).correlationId)
        reader.readInt32() // throttle_time_ms
        val errorCode = reader.readInt16()
        val generationId = reader.readInt32()
        reader.readCompactNullableString() // protocol_type
        val protocolName = reader.readCompactNullableString()
        val leaderId = reader.readCompactString()
        reader.readBoolean() // skip_assignment (v9)
        val memberId = reader.readCompactString()
        val members = reader.readCompactArray {
            val mid = readCompactString()
            readCompactNullableString()
            readCompactBytes()
            skipTagBuffer()
            mid
        }
        reader.skipTagBuffer()
        assertEquals(0, reader.remaining)
        return DecodedJoinV9(
            errorCode = errorCode,
            generationId = generationId,
            protocolName = protocolName,
            leaderId = leaderId,
            memberId = memberId,
            memberCount = members.size,
        )
    }

    private suspend fun sendSyncGroupV5(
        output: ByteWriteChannel,
        correlationId: Int,
        clientId: String,
        groupId: String,
        generationId: Int,
        memberId: String,
        assignments: List<Pair<String, ByteArray>>,
    ) {
        sendFrame(output) {
            RequestHeader(ApiKey.SYNC_GROUP.code, 5, CorrelationId(correlationId), clientId).writeV2(this)
            writeCompactString(groupId)
            writeInt32(generationId)
            writeCompactString(memberId)
            writeCompactNullableString(null) // group_instance_id
            writeCompactNullableString("consumer") // protocol_type
            writeCompactNullableString("range") // protocol_name
            writeCompactArray(assignments) { (targetId, bytes) ->
                writeCompactString(targetId)
                writeCompactBytes(bytes)
                writeEmptyTagBuffer()
            }
            writeEmptyTagBuffer()
        }
    }

    private fun readSyncGroupV5(expectedCorrelationId: Int, payload: ByteArray): ByteArray {
        val reader = BinaryReader(payload)
        assertEquals(CorrelationId(expectedCorrelationId), ResponseHeader.readV1(reader).correlationId)
        reader.readInt32() // throttle_time_ms
        assertEquals(ErrorCode.NONE.code, reader.readInt16())
        reader.readCompactNullableString() // protocol_type
        reader.readCompactNullableString() // protocol_name
        val assignment = reader.readCompactBytes()
        reader.skipTagBuffer()
        assertEquals(0, reader.remaining)
        return assignment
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

    private class MutableClock(initialMillis: Long) : Clock() {
        private val millisRef = AtomicLong(initialMillis)

        fun advanceBy(deltaMs: Long) {
            millisRef.addAndGet(deltaMs)
        }

        override fun getZone(): ZoneOffset = ZoneOffset.UTC
        override fun withZone(zone: java.time.ZoneId?): Clock = this
        override fun instant(): Instant = Instant.ofEpochMilli(millisRef.get())
        override fun millis(): Long = millisRef.get()
    }
}
