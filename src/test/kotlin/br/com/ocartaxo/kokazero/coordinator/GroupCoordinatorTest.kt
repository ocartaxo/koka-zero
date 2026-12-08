package br.com.ocartaxo.kokazero.coordinator

import br.com.ocartaxo.kokazero.config.CleanupPolicy
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.storage.LogCleaner
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RecordEntry
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

@OptIn(ExperimentalCoroutinesApi::class)
class GroupCoordinatorTest {

    @Test
    fun `coordinates 2 consumers joining electing leader distributing SyncGroup assignments and rebalancing`(
        @TempDir tempDir: Path,
    ) = runTest {
        val clock = MutableClock(1_000_000L)
        val logStore = PartitionLogStore(
            logDir = tempDir,
            ioDispatcher = StandardTestDispatcher(testScheduler),
            clock = clock,
        )
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val coordinator = GroupCoordinator(
            clusterMetadata = metadata,
            logStore = logStore,
            offsetsTopicNumPartitions = 4,
            minSessionTimeoutMs = 500,
            maxSessionTimeoutMs = 60_000,
            initialRebalanceDelayMs = 100,
            expirationCheckIntervalMs = 0L, // manual clock control in this test
            clock = clock,
        )
        coordinator.initialize()
        coordinator.start(backgroundScope)

        val groupId = GroupId("payments-workers")
        val subMeta1 = "sub-c1".encodeToByteArray()
        val subMeta2 = "sub-c2".encodeToByteArray()

        // Consumer 1 joins at t=0; initialRebalanceDelayMs=100 holds PREPARING_REBALANCE open for Consumer 2
        val join1Deferred = async {
            coordinator.joinGroup(
                groupId = groupId,
                memberId = "",
                groupInstanceId = null,
                clientId = "consumer-1",
                sessionTimeoutMs = 5_000,
                rebalanceTimeoutMs = 5_000,
                protocolType = "consumer",
                protocols = listOf(
                    GroupProtocolMetadata("cooperative-sticky", subMeta1),
                    GroupProtocolMetadata("range", subMeta1),
                ),
                requireKnownMemberId = false,
            )
        }

        delay(30)
        assertFalse(join1Deferred.isCompleted)

        // Consumer 2 joins within initial rebalance window supporting "range" -> majority/common protocol = "range"
        val join2Deferred = async {
            coordinator.joinGroup(
                groupId = groupId,
                memberId = "",
                groupInstanceId = null,
                clientId = "consumer-2",
                sessionTimeoutMs = 5_000,
                rebalanceTimeoutMs = 5_000,
                protocolType = "consumer",
                protocols = listOf(
                    GroupProtocolMetadata("range", subMeta2),
                ),
                requireKnownMemberId = false,
            )
        }

        // Advance past initialRebalanceDelayMs (100ms) -> JoinGroup completes for both consumers in Generation 1!
        delay(80)
        val join1 = join1Deferred.await()
        val join2 = join2Deferred.await()

        assertEquals(ErrorCode.NONE, join1.errorCode)
        assertEquals(ErrorCode.NONE, join2.errorCode)
        assertEquals(1, join1.generationId)
        assertEquals(1, join2.generationId)
        assertEquals("range", join1.protocolName)
        assertEquals("range", join2.protocolName)
        assertEquals(join1.leaderId, join2.leaderId)

        val (leaderJoin, followerJoin) = if (join1.memberId == join1.leaderId) {
            join1 to join2
        } else {
            join2 to join1
        }
        // Only the elected leader receives the full member metadata list; follower gets empty list
        assertEquals(2, leaderJoin.members.size)
        assertTrue(followerJoin.members.isEmpty())

        val assignLeader = "partitions:[0]".encodeToByteArray()
        val assignFollower = "partitions:[1]".encodeToByteArray()

        // Follower sends SyncGroup first (empty assignments) and suspends waiting for leader
        val followerSyncDef = async {
            coordinator.syncGroup(
                groupId = groupId,
                generationId = 1,
                memberId = followerJoin.memberId,
                groupInstanceId = null,
                protocolType = "consumer",
                protocolName = "range",
                assignments = emptyList(),
            )
        }
        delay(10)
        assertFalse(followerSyncDef.isCompleted)

        // Leader sends SyncGroup with assignments for both members -> transitions to STABLE!
        val leaderSync = coordinator.syncGroup(
            groupId = groupId,
            generationId = 1,
            memberId = leaderJoin.memberId,
            groupInstanceId = null,
            protocolType = "consumer",
            protocolName = "range",
            assignments = listOf(
                SyncGroupAssignmentInput(leaderJoin.memberId, assignLeader),
                SyncGroupAssignmentInput(followerJoin.memberId, assignFollower),
            ),
        )
        val followerSync = followerSyncDef.await()

        assertEquals(ErrorCode.NONE, leaderSync.errorCode)
        assertEquals(ErrorCode.NONE, followerSync.errorCode)
        assertContentEquals(assignLeader, leaderSync.assignment)
        assertContentEquals(assignFollower, followerSync.assignment)

        val stableSnap = assertNotNull(coordinator.snapshotGroup(groupId))
        assertEquals(GroupState.STABLE, stableSnap.state)
        assertEquals(1, stableSnap.generationId)
        assertEquals(2, stableSnap.members.size)

        // Heartbeats in STABLE succeed with NONE
        assertEquals(ErrorCode.NONE, coordinator.heartbeat(groupId, 1, leaderJoin.memberId, null))
        assertEquals(ErrorCode.NONE, coordinator.heartbeat(groupId, 1, followerJoin.memberId, null))

        // Consumer 3 arrives -> triggers rebalance into Generation 2; existing member heartbeat sees REBALANCE_IN_PROGRESS
        val join3Def = async {
            coordinator.joinGroup(
                groupId = groupId,
                memberId = "",
                groupInstanceId = null,
                clientId = "consumer-3",
                sessionTimeoutMs = 5_000,
                rebalanceTimeoutMs = 5_000,
                protocolType = "consumer",
                protocols = listOf(GroupProtocolMetadata("range", "sub-c3".encodeToByteArray())),
                requireKnownMemberId = false,
            )
        }
        delay(10)
        assertEquals(
            ErrorCode.REBALANCE_IN_PROGRESS,
            coordinator.heartbeat(groupId, 1, leaderJoin.memberId, null),
        )

        // Existing two consumers rejoin with their assigned memberIds -> completes immediately without waiting for timeout!
        val rejoinLeaderDef = async {
            coordinator.joinGroup(
                groupId = groupId,
                memberId = leaderJoin.memberId,
                groupInstanceId = null,
                clientId = "consumer-1",
                sessionTimeoutMs = 5_000,
                rebalanceTimeoutMs = 5_000,
                protocolType = "consumer",
                protocols = listOf(GroupProtocolMetadata("range", subMeta1)),
                requireKnownMemberId = false,
            )
        }
        val rejoinFollowerDef = async {
            coordinator.joinGroup(
                groupId = groupId,
                memberId = followerJoin.memberId,
                groupInstanceId = null,
                clientId = "consumer-2",
                sessionTimeoutMs = 5_000,
                rebalanceTimeoutMs = 5_000,
                protocolType = "consumer",
                protocols = listOf(GroupProtocolMetadata("range", subMeta2)),
                requireKnownMemberId = false,
            )
        }

        val r1 = rejoinLeaderDef.await()
        val r2 = rejoinFollowerDef.await()
        val r3 = join3Def.await()

        assertEquals(2, r1.generationId)
        assertEquals(2, r2.generationId)
        assertEquals(2, r3.generationId)
        assertEquals(leaderJoin.memberId, r1.leaderId)
        assertEquals(3, r1.members.size)

        coordinator.stop()
    }

    @Test
    fun `persists OffsetCommit durably in __consumer_offsets survives broker restart and compacts older commits`(
        @TempDir tempDir: Path,
    ) = runTest {
        val clock = MutableClock(2_000_000L)
        val ioDispatcher = StandardTestDispatcher(testScheduler)
        val topic = TopicName("ledger-events")
        val topicId = UUID.randomUUID()
        val groupId = GroupId("ledger-indexer")

        // Phase 1: Initialize coordinator #1, register user topic, commit multiple versions of offsets + roll segment
        run {
            val logStore1 = PartitionLogStore(
                logDir = tempDir,
                segmentBytes = 256,
                indexIntervalBytes = 64,
                ioDispatcher = ioDispatcher,
                clock = clock,
            )
            logStore1.initialize()
            val metadata1 = ClusterMetadata(logStore1).also { it.initialize() }
            metadata1.registerTopic(
                name = topic,
                topicId = topicId,
                partitions = listOf(
                    PartitionMetadata(PartitionId(0), topicId, 0, 0, 0, listOf(0), listOf(0)),
                    PartitionMetadata(PartitionId(1), topicId, 0, 0, 0, listOf(0), listOf(0)),
                ),
            )

            val coordinator1 = GroupCoordinator(
                clusterMetadata = metadata1,
                logStore = logStore1,
                offsetsTopicNumPartitions = 2,
                clock = clock,
            )
            coordinator1.initialize()

            // Verify __consumer_offsets was registered as an internal topic
            val internalTopic = assertNotNull(metadata1.getTopic(GroupCoordinator.CONSUMER_OFFSETS_TOPIC))
            assertTrue(internalTopic.isInternal)
            assertEquals(2, internalTopic.partitions.size)

            // Commit progressive offsets for partition 0 & 1 so segments roll and compaction can exercise
            for (step in 1..6) {
                clock.advanceBy(1_000L)
                val res = coordinator1.commitOffsets(
                    groupId = groupId,
                    generationIdOrMemberEpoch = -1,
                    memberId = "",
                    groupInstanceId = null,
                    partitions = listOf(
                        PartitionOffsetCommitInput(
                            topic = topic,
                            partition = PartitionId(0),
                            committedOffset = step * 10L,
                            committedLeaderEpoch = 2,
                            committedMetadata = "checkpoint-$step",
                        ),
                        PartitionOffsetCommitInput(
                            topic = topic,
                            partition = PartitionId(1),
                            committedOffset = step * 5L,
                            committedLeaderEpoch = 1,
                            committedMetadata = null,
                        ),
                    ),
                )
                assertTrue(res.all { it.errorCode == ErrorCode.NONE })
            }

            // Run LogCleaner with COMPACT override for __consumer_offsets
            val cleaner = LogCleaner(
                logStore = logStore1,
                cleanupPolicy = CleanupPolicy.DELETE,
                clock = clock,
                topicPolicyOverride = { t ->
                    if (t == GroupCoordinator.CONSUMER_OFFSETS_TOPIC) CleanupPolicy.COMPACT else null
                },
            )
            cleaner.runOnce()

            // Append a tombstone for partition 1 and another update for partition 0 to verify tombstone replay
            val targetOffsetsPart = coordinator1.partitionForGroup(groupId)
            val tombstoneKey = ConsumerOffsetsCodec.encodeOffsetCommitKey(
                GroupTopicPartitionKey(groupId, topic, PartitionId(1)),
            )
            logStore1.append(
                topic = GroupCoordinator.CONSUMER_OFFSETS_TOPIC,
                partition = targetOffsetsPart,
                rawRecordsBytes = RecordBatchCodec.encodeBatch(
                    records = listOf(RecordEntry(key = tombstoneKey, value = null)),
                    baseTimestamp = clock.millis(),
                ),
            )
        }

        // Phase 2: Cold restart on the same logDir -> verify __consumer_offsets and ClusterMetadata recover seamlessly
        val logStore2 = PartitionLogStore(
            logDir = tempDir,
            segmentBytes = 256,
            indexIntervalBytes = 64,
            ioDispatcher = ioDispatcher,
            clock = clock,
        )
        logStore2.initialize()
        val metadata2 = ClusterMetadata(logStore2).also { it.initialize() }
        val coordinator2 = GroupCoordinator(
            clusterMetadata = metadata2,
            logStore = logStore2,
            offsetsTopicNumPartitions = 2,
            clock = clock,
        )
        coordinator2.initialize()

        val (err, fetched) = coordinator2.fetchOffsets(
            groupId = groupId,
            requestedPartitions = listOf(
                TopicPartition(topic, PartitionId(0)),
                TopicPartition(topic, PartitionId(1)),
            ),
        )
        assertEquals(ErrorCode.NONE, err)
        assertEquals(2, fetched.size)

        // Partition 0 retained latest committed offset (60L, "checkpoint-6")
        assertEquals(60L, fetched[0].committedOffset)
        assertEquals(2, fetched[0].committedLeaderEpoch)
        assertEquals("checkpoint-6", fetched[0].metadata)

        // Partition 1 was tombstoned -> returns UNCOMMITTED_OFFSET (-1L)
        assertEquals(GroupCoordinator.UNCOMMITTED_OFFSET, fetched[1].committedOffset)
        assertNull(fetched[1].metadata)

        // Wildcard fetch (null partitions) returns only active committed partitions for the group
        val (wildErr, wildFetched) = coordinator2.fetchOffsets(groupId = groupId, requestedPartitions = null)
        assertEquals(ErrorCode.NONE, wildErr)
        assertEquals(1, wildFetched.size)
        assertEquals(PartitionId(0), wildFetched.single().partition)
        assertEquals(60L, wildFetched.single().committedOffset)
    }

    @Test
    fun `handles explicit LeaveGroup and session timeout heartbeat expiration cleanly`(
        @TempDir tempDir: Path,
    ) = runTest {
        val clock = MutableClock(5_000_000L)
        val logStore = PartitionLogStore(
            logDir = tempDir,
            ioDispatcher = StandardTestDispatcher(testScheduler),
            clock = clock,
        )
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val coordinator = GroupCoordinator(
            clusterMetadata = metadata,
            logStore = logStore,
            minSessionTimeoutMs = 500,
            maxSessionTimeoutMs = 30_000,
            initialRebalanceDelayMs = 0,
            expirationCheckIntervalMs = 200L,
            clock = clock,
        )
        coordinator.initialize()
        coordinator.start(backgroundScope)

        val groupId = GroupId("ephemeral-consumers")

        // Consumer A joins alone (initialRebalanceDelayMs = 0 -> immediate Generation 1)
        val joinA = coordinator.joinGroup(
            groupId = groupId,
            memberId = "",
            groupInstanceId = null,
            clientId = "c-a",
            sessionTimeoutMs = 1_000,
            rebalanceTimeoutMs = 1_000,
            protocolType = "consumer",
            protocols = listOf(GroupProtocolMetadata("range", byteArrayOf(1))),
            requireKnownMemberId = true, // first call exercises KIP-394 MEMBER_ID_REQUIRED!
        )
        assertEquals(ErrorCode.MEMBER_ID_REQUIRED, joinA.errorCode)
        assertTrue(joinA.memberId.isNotBlank())

        val confirmedJoinA = coordinator.joinGroup(
            groupId = groupId,
            memberId = joinA.memberId,
            groupInstanceId = null,
            clientId = "c-a",
            sessionTimeoutMs = 1_000,
            rebalanceTimeoutMs = 1_000,
            protocolType = "consumer",
            protocols = listOf(GroupProtocolMetadata("range", byteArrayOf(1))),
            requireKnownMemberId = true,
        )
        assertEquals(ErrorCode.NONE, confirmedJoinA.errorCode)
        assertEquals(1, confirmedJoinA.generationId)

        coordinator.syncGroup(
            groupId = groupId,
            generationId = 1,
            memberId = confirmedJoinA.memberId,
            groupInstanceId = null,
            protocolType = "consumer",
            protocolName = "range",
            assignments = listOf(SyncGroupAssignmentInput(confirmedJoinA.memberId, byteArrayOf(9))),
        )

        // Consumer B joins -> triggers Generation 2 with A & B
        val joinBDef = async {
            coordinator.joinGroup(
                groupId = groupId,
                memberId = "",
                groupInstanceId = "static-b",
                clientId = "c-b",
                sessionTimeoutMs = 1_000,
                rebalanceTimeoutMs = 1_000,
                protocolType = "consumer",
                protocols = listOf(GroupProtocolMetadata("range", byteArrayOf(2))),
                requireKnownMemberId = true,
            )
        }
        delay(10)
        val rejoinADef = async {
            coordinator.joinGroup(
                groupId = groupId,
                memberId = confirmedJoinA.memberId,
                groupInstanceId = null,
                clientId = "c-a",
                sessionTimeoutMs = 1_000,
                rebalanceTimeoutMs = 1_000,
                protocolType = "consumer",
                protocols = listOf(GroupProtocolMetadata("range", byteArrayOf(1))),
                requireKnownMemberId = true,
            )
        }
        val gen2A = rejoinADef.await()
        val gen2B = joinBDef.await()
        assertEquals(2, gen2A.generationId)
        assertEquals(2, gen2B.generationId)

        val syncBDef = async {
            coordinator.syncGroup(groupId, 2, gen2B.memberId, "static-b", "consumer", "range", emptyList())
        }
        coordinator.syncGroup(
            groupId = groupId,
            generationId = 2,
            memberId = gen2A.memberId,
            groupInstanceId = null,
            protocolType = "consumer",
            protocolName = "range",
            assignments = listOf(
                SyncGroupAssignmentInput(gen2A.memberId, byteArrayOf(1)),
                SyncGroupAssignmentInput(gen2B.memberId, byteArrayOf(2)),
            ),
        )
        syncBDef.await()
        assertEquals(GroupState.STABLE, assertNotNull(coordinator.snapshotGroup(groupId)).state)

        // 1. Explicit LeaveGroup by static member B -> group immediately transitions to PREPARING_REBALANCE
        val leaveOutcome = coordinator.leaveGroup(
            groupId = groupId,
            membersToLeave = listOf(LeaveMemberInput(memberId = gen2B.memberId, groupInstanceId = "static-b")),
        )
        assertEquals(ErrorCode.NONE, leaveOutcome.errorCode)
        assertEquals(ErrorCode.NONE, leaveOutcome.members.single().errorCode)
        assertEquals(
            ErrorCode.REBALANCE_IN_PROGRESS,
            coordinator.heartbeat(groupId, 2, gen2A.memberId, null),
        )

        // Remaining member A rejoins and stabilizes Generation 3 alone
        val gen3A = coordinator.joinGroup(
            groupId = groupId,
            memberId = gen2A.memberId,
            groupInstanceId = null,
            clientId = "c-a",
            sessionTimeoutMs = 1_000,
            rebalanceTimeoutMs = 1_000,
            protocolType = "consumer",
            protocols = listOf(GroupProtocolMetadata("range", byteArrayOf(1))),
            requireKnownMemberId = true,
        )
        assertEquals(3, gen3A.generationId)
        assertEquals(1, gen3A.members.size)
        coordinator.syncGroup(
            groupId = groupId,
            generationId = 3,
            memberId = gen3A.memberId,
            groupInstanceId = null,
            protocolType = "consumer",
            protocolName = "range",
            assignments = listOf(SyncGroupAssignmentInput(gen3A.memberId, byteArrayOf(7))),
        )
        assertEquals(GroupState.STABLE, assertNotNull(coordinator.snapshotGroup(groupId)).state)

        // 2. Heartbeat expiration: advance clock beyond 1_000ms sessionTimeoutMs and let reaper sweep run
        clock.advanceBy(1_500L)
        delay(250)

        val emptySnap = assertNotNull(coordinator.snapshotGroup(groupId))
        assertEquals(GroupState.EMPTY, emptySnap.state)
        assertTrue(emptySnap.members.isEmpty())
        assertEquals(
            ErrorCode.UNKNOWN_MEMBER_ID,
            coordinator.heartbeat(groupId, 3, gen3A.memberId, null),
        )

        coordinator.stop()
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
