package br.com.ocartaxo.kokazero.coordinator

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.InternalTopicManager
import br.com.ocartaxo.kokazero.metadata.MetadataSnapshot
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.metadata.TopicAlreadyExistsException
import br.com.ocartaxo.kokazero.metadata.TopicMetadata
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.raft.KRaftController
import br.com.ocartaxo.kokazero.replication.ReplicaManager
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RecordEntry
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.time.Clock
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.abs

private val logger = KotlinLogging.logger {}

/**
 * Coordinator partition readiness status for KEDA/Admin lag queries.
 */
enum class CoordinatorPartitionHealth {
    ACTIVE,
    LOADING,
    NOT_OWNER,
    UNAVAILABLE,
}

/**
 * Point-in-time consumer group lag entry for a single topic partition.
 */
data class PartitionLagEntry(
    val topic: String,
    val partition: Int,
    val committedOffset: Long,
    val highWatermark: Long,
    val lag: Long,
)

/**
 * Point-in-time consumer group lag snapshot exposed by `/metrics` and `/keda/groups/{groupId}`.
 */
data class GroupLagSnapshot(
    val groupId: String,
    val coordinatorState: CoordinatorPartitionHealth,
    val leaderBrokerId: Int?,
    val totalLag: Long,
    val partitions: List<PartitionLagEntry>,
)

/**
 * Coroutines-First Consumer Group Coordinator and durable `__consumer_offsets` manager.
 *
 * Architectural guarantees:
 * - **Granular concurrency**: per-group [Mutex] inside [GroupRuntimeState]; zero global lock across unrelated groups.
 * - **Structured lifecycle**: rebalance timers and periodic session expiration sweep run as child coroutines
 *   under the broker's root [CoroutineScope] (`SupervisorJob()`), shutting down deterministically via [stop].
 * - **Durable offset commits**: bootstraps/loads the internal compacted topic `__consumer_offsets`, replays
 *   committed offsets on startup, and persists every `OffsetCommit` batch before acknowledging the client.
 */
class GroupCoordinator(
    private val clusterMetadata: ClusterMetadata,
    private val logStore: PartitionLogStore,
    private val brokerId: Int = BrokerConfig.DEFAULT_BROKER_ID,
    private val offsetsTopicNumPartitions: Int = BrokerConfig.DEFAULT_OFFSETS_TOPIC_NUM_PARTITIONS,
    private val offsetsTopicReplicationFactor: Short = BrokerConfig.DEFAULT_OFFSETS_TOPIC_REPLICATION_FACTOR,
    private val minSessionTimeoutMs: Int = BrokerConfig.DEFAULT_GROUP_MIN_SESSION_TIMEOUT_MS,
    private val maxSessionTimeoutMs: Int = BrokerConfig.DEFAULT_GROUP_MAX_SESSION_TIMEOUT_MS,
    private val initialRebalanceDelayMs: Int = BrokerConfig.DEFAULT_GROUP_INITIAL_REBALANCE_DELAY_MS,
    private val expirationCheckIntervalMs: Long = DEFAULT_EXPIRATION_CHECK_INTERVAL_MS,
    private val clock: Clock = Clock.systemUTC(),
    private val replicaManager: ReplicaManager? = null,
    private val kraftController: KRaftController? = null,
    private val internalTopicManager: InternalTopicManager? = null,
    private val internalWriteAckTimeoutMs: Int = DEFAULT_INTERNAL_WRITE_ACK_TIMEOUT_MS,
) {
    init {
        require(offsetsTopicNumPartitions >= 1) {
            "offsetsTopicNumPartitions must be >= 1, got: $offsetsTopicNumPartitions"
        }
        require(minSessionTimeoutMs > 0 && maxSessionTimeoutMs >= minSessionTimeoutMs) {
            "Invalid session timeout bounds: min=$minSessionTimeoutMs, max=$maxSessionTimeoutMs"
        }
        require(initialRebalanceDelayMs >= 0) {
            "initialRebalanceDelayMs must be >= 0, got: $initialRebalanceDelayMs"
        }
    }

    private val groups = ConcurrentHashMap<GroupId, GroupRuntimeState>()
    private val committedOffsets = ConcurrentHashMap<GroupTopicPartitionKey, CommittedOffsetRecord>()
    private val pendingTransactionalOffsets =
        ConcurrentHashMap<PendingTxnOffsetsKey, MutableMap<GroupTopicPartitionKey, CommittedOffsetRecord>>()
    private val pendingOffsetsMutex = Mutex()
    private val ownedPartitions = ConcurrentHashMap<PartitionId, OwnedPartitionEntry>()
    private val ownershipMutex = Mutex()

    @Volatile
    internal var partitionLoadDelayMs: Long = 0L

    @Volatile
    private var coordinatorScope: CoroutineScope? = null

    @Volatile
    private var expirationSweepJob: Job? = null

    @Volatile
    private var topologyCollectorJob: Job? = null

    @Volatile
    private var effectiveOffsetsPartitions: Int = offsetsTopicNumPartitions

    @Volatile
    private var initialized: Boolean = false

    /**
     * Initializes the coordinator: in standalone/unit-test mode (no [KRaftController]) ensures
     * `__consumer_offsets` exists immediately; in clustered KRaft mode avoids eager RF=1 creation
     * prior to quorum join and replays any already-registered partitions owned by this broker.
     */
    suspend fun initialize() {
        committedOffsets.clear()
        pendingTransactionalOffsets.clear()
        ownedPartitions.clear()

        val offsetsTopic = if (kraftController == null) {
            ensureOffsetsTopicExists()
        } else {
            clusterMetadata.getTopic(CONSUMER_OFFSETS_TOPIC)
        }

        if (offsetsTopic != null) {
            effectiveOffsetsPartitions = offsetsTopic.partitions.size.coerceAtLeast(1)
            var replayedRecords = 0
            for (partitionMeta in offsetsTopic.partitions) {
                if (partitionMeta.leaderId == brokerId) {
                    replayedRecords += replayPartitionFromLog(partitionMeta.partitionId)
                    ownedPartitions[partitionMeta.partitionId] = OwnedPartitionEntry(
                        partitionId = partitionMeta.partitionId,
                        leaderEpoch = partitionMeta.leaderEpoch,
                        state = PartitionLoadState.ACTIVE,
                    )
                }
            }
            logger.info {
                "Initialized GroupCoordinator (__consumer_offsets partitions=$effectiveOffsetsPartitions, " +
                    "ownedPartitions=${ownedPartitions.keys.map { it.value }.sorted()}, replayedActiveOffsets=${committedOffsets.size}, " +
                    "totalRecordsScanned=$replayedRecords)"
            }
        } else {
            logger.info {
                "Initialized GroupCoordinator in lazy cluster mode (__consumer_offsets deferred until first coordinator lookup)"
            }
        }

        initialized = true
    }

    fun start(scope: CoroutineScope) {
        coordinatorScope = scope
        if (topologyCollectorJob?.isActive != true) {
            topologyCollectorJob = scope.launch(CoroutineName("koka-group-topology-$brokerId")) {
                reconcileOwnedPartitions(clusterMetadata.currentSnapshot())
                clusterMetadata.snapshot.collect { snap ->
                    reconcileOwnedPartitions(snap)
                }
            }
        }

        if (expirationCheckIntervalMs <= 0L) return
        if (expirationSweepJob?.isActive == true) return

        expirationSweepJob = scope.launch(CoroutineName("koka-group-heartbeat-reaper-$brokerId")) {
            while (isActive) {
                delay(expirationCheckIntervalMs)
                try {
                    evictExpiredMembers(clock.millis())
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    logger.warn(e) { "Unexpected error during group session expiration sweep: ${e.message}" }
                }
            }
        }
    }

    suspend fun stop() {
        val topoJob = topologyCollectorJob
        topologyCollectorJob = null
        if (topoJob != null) {
            topoJob.cancelAndJoin()
        }

        val sweep = expirationSweepJob
        expirationSweepJob = null
        if (sweep != null) {
            sweep.cancelAndJoin()
        }

        ownershipMutex.withLock {
            for (entry in ownedPartitions.values) {
                entry.loadJob?.cancel()
            }
            ownedPartitions.clear()
        }

        for (state in groups.values) {
            state.mutex.withLock {
                state.rebalanceTimerJob?.cancel()
                state.rebalanceTimerJob = null
                state.syncTimerJob?.cancel()
                state.syncTimerJob = null
            }
        }
    }

    suspend fun ensureOffsetsTopicExists(): TopicMetadata? {
        clusterMetadata.getTopic(CONSUMER_OFFSETS_TOPIC)?.let {
            effectiveOffsetsPartitions = it.partitions.size.coerceAtLeast(1)
            return it
        }
        val created = if (internalTopicManager != null) {
            internalTopicManager.ensureInternalTopic(
                topicName = CONSUMER_OFFSETS_TOPIC,
                numPartitions = offsetsTopicNumPartitions,
                desiredReplicationFactor = offsetsTopicReplicationFactor,
            )
        } else {
            ensureConsumerOffsetsTopicRegistered()
        }
        if (created != null) {
            effectiveOffsetsPartitions = created.partitions.size.coerceAtLeast(1)
        }
        return created
    }

    fun partitionForGroup(groupId: GroupId): PartitionId =
        partitionForGroup(groupId, effectiveOffsetsPartitions.coerceAtLeast(1))

    suspend fun snapshotGroup(groupId: GroupId): GroupSnapshot? {
        val state = groups[groupId] ?: return null
        return state.mutex.withLock { state.toSnapshot(groupId) }
    }

    fun knownGroupIds(): Set<GroupId> = buildSet {
        addAll(groups.keys)
        for (key in committedOffsets.keys) {
            add(key.groupId)
        }
    }

    suspend fun computeGroupLag(
        groupId: GroupId,
        topicFilter: String? = null,
    ): GroupLagSnapshot {
        val controller = kraftController
        if (controller != null && !controller.isSingleNodeQuorum() && controller.currentLeaderId() == null) {
            return GroupLagSnapshot(
                groupId = groupId.value,
                coordinatorState = CoordinatorPartitionHealth.UNAVAILABLE,
                leaderBrokerId = null,
                totalLag = 0L,
                partitions = emptyList(),
            )
        }

        val topicMeta = clusterMetadata.getTopic(CONSUMER_OFFSETS_TOPIC)
        if (topicMeta == null) {
            if (!initialized) {
                return GroupLagSnapshot(
                    groupId = groupId.value,
                    coordinatorState = CoordinatorPartitionHealth.LOADING,
                    leaderBrokerId = null,
                    totalLag = 0L,
                    partitions = emptyList(),
                )
            }
            val state = if (controller == null || controller.isSingleNodeQuorum()) {
                CoordinatorPartitionHealth.ACTIVE
            } else {
                CoordinatorPartitionHealth.UNAVAILABLE
            }
            return GroupLagSnapshot(
                groupId = groupId.value,
                coordinatorState = state,
                leaderBrokerId = if (state == CoordinatorPartitionHealth.ACTIVE) brokerId else null,
                totalLag = 0L,
                partitions = emptyList(),
            )
        }

        val partCount = topicMeta.partitions.size.coerceAtLeast(1)
        val pid = partitionForGroup(groupId, partCount)
        val partMeta = topicMeta.findPartition(pid)
            ?: return GroupLagSnapshot(
                groupId = groupId.value,
                coordinatorState = CoordinatorPartitionHealth.UNAVAILABLE,
                leaderBrokerId = null,
                totalLag = 0L,
                partitions = emptyList(),
            )

        if (partMeta.leaderId < 0) {
            return GroupLagSnapshot(
                groupId = groupId.value,
                coordinatorState = CoordinatorPartitionHealth.UNAVAILABLE,
                leaderBrokerId = null,
                totalLag = 0L,
                partitions = emptyList(),
            )
        }

        if (partMeta.leaderId != brokerId) {
            return GroupLagSnapshot(
                groupId = groupId.value,
                coordinatorState = CoordinatorPartitionHealth.NOT_OWNER,
                leaderBrokerId = partMeta.leaderId,
                totalLag = 0L,
                partitions = emptyList(),
            )
        }

        val owned = ownedPartitions[pid]
        if (!initialized || owned == null || owned.leaderEpoch < partMeta.leaderEpoch || owned.state == PartitionLoadState.LOADING) {
            return GroupLagSnapshot(
                groupId = groupId.value,
                coordinatorState = CoordinatorPartitionHealth.LOADING,
                leaderBrokerId = brokerId,
                totalLag = 0L,
                partitions = emptyList(),
            )
        }

        val entries = ArrayList<PartitionLagEntry>()
        var totalLag = 0L
        val matchingOffsets = committedOffsets.entries
            .filter { (key, _) ->
                key.groupId == groupId && (topicFilter == null || key.topicPartition.topic.value == topicFilter)
            }
            .sortedWith(compareBy({ it.key.topicPartition.topic.value }, { it.key.topicPartition.partition.value }))

        for ((key, record) in matchingOffsets) {
            val tp = key.topicPartition
            val localLeo = logStore.nextOffset(tp.topic, tp.partition)
            val hw = if (replicaManager != null) {
                replicaManager.committedHighWatermark(
                    tp = tp,
                    localLogEndOffset = localLeo,
                ).value
            } else {
                localLeo.value
            }
            val lag = (hw - record.offset).coerceAtLeast(0L)
            totalLag += lag
            entries.add(
                PartitionLagEntry(
                    topic = tp.topic.value,
                    partition = tp.partition.value,
                    committedOffset = record.offset,
                    highWatermark = hw,
                    lag = lag,
                ),
            )
        }

        return GroupLagSnapshot(
            groupId = groupId.value,
            coordinatorState = CoordinatorPartitionHealth.ACTIVE,
            leaderBrokerId = brokerId,
            totalLag = totalLag,
            partitions = entries,
        )
    }

    /**
     *Deterministically checks all tracked groups and evicts members whose `nowMs - lastHeartbeatMs > sessionTimeoutMs`.
     * Useful both for the periodic background reaper and deterministic unit tests with an injected [Clock].
     */
    suspend fun evictExpiredMembers(nowMs: Long = clock.millis()): Int {
        var totalEvicted = 0
        for ((groupId, state) in groups.entries) {
            totalEvicted += state.mutex.withLock {
                evictExpiredMembersLocked(groupId, state, nowMs)
            }
        }
        return totalEvicted
    }

    suspend fun joinGroup(
        groupId: GroupId,
        memberId: String,
        groupInstanceId: String?,
        clientId: String,
        sessionTimeoutMs: Int,
        rebalanceTimeoutMs: Int,
        protocolType: String,
        protocols: List<GroupProtocolMetadata>,
        requireKnownMemberId: Boolean,
    ): JoinGroupOutcome {
        if (groupId.value.isBlank()) {
            return JoinGroupOutcome(errorCode = ErrorCode.INVALID_GROUP_ID)
        }
        when (val ownership = requireOwnedActivePartition(partitionForGroup(groupId))) {
            is PartitionOwnershipCheck.Unavailable -> return JoinGroupOutcome(errorCode = ownership.errorCode)
            is PartitionOwnershipCheck.Active -> Unit
        }
        if (sessionTimeoutMs !in minSessionTimeoutMs..maxSessionTimeoutMs) {
            return JoinGroupOutcome(errorCode = ErrorCode.INVALID_SESSION_TIMEOUT)
        }
        if (protocolType.isBlank() || protocols.isEmpty() || protocols.any { it.name.isBlank() }) {
            return JoinGroupOutcome(errorCode = ErrorCode.INCONSISTENT_GROUP_PROTOCOL)
        }

        val normalizedStaticId = groupInstanceId?.takeIf { it.isNotBlank() }
        val effectiveRebalanceTimeoutMs = if (rebalanceTimeoutMs > 0) rebalanceTimeoutMs else sessionTimeoutMs
        val state = groups.computeIfAbsent(groupId) { GroupRuntimeState() }

        val joinWaiter: CompletableDeferred<JoinGroupOutcome> = state.mutex.withLock {
            if (state.state == GroupState.DEAD) {
                return JoinGroupOutcome(errorCode = ErrorCode.COORDINATOR_NOT_AVAILABLE)
            }
            if (state.protocolType != null && state.protocolType != protocolType && state.members.isNotEmpty()) {
                return JoinGroupOutcome(errorCode = ErrorCode.INCONSISTENT_GROUP_PROTOCOL)
            }
            if (!supportsCommonProtocolLocked(state, memberId, normalizedStaticId, protocols)) {
                return JoinGroupOutcome(errorCode = ErrorCode.INCONSISTENT_GROUP_PROTOCOL)
            }

            val nowMs = clock.millis()

            // KIP-394: dynamic members joining with empty memberId on v4+ first receive a generated ID + MEMBER_ID_REQUIRED
            if (memberId.isEmpty() && normalizedStaticId == null && requireKnownMemberId) {
                val assignedId = generateMemberId(clientId, state)
                state.pendingDynamicMembers[assignedId] = PendingMemberSlot(
                    memberId = assignedId,
                    sessionTimeoutMs = sessionTimeoutMs,
                    createdAtMs = nowMs,
                )
                return JoinGroupOutcome(
                    errorCode = ErrorCode.MEMBER_ID_REQUIRED,
                    memberId = assignedId,
                )
            }

            val resolvedMemberId = resolveJoiningMemberIdLocked(
                state = state,
                requestedMemberId = memberId,
                staticInstanceId = normalizedStaticId,
                clientId = clientId,
            ) ?: return JoinGroupOutcome(errorCode = ErrorCode.UNKNOWN_MEMBER_ID)

            state.pendingDynamicMembers.remove(resolvedMemberId)
            state.protocolType = protocolType

            val existing = state.members[resolvedMemberId]
            val previousAssignment = existing?.assignment ?: ByteArray(0)
            val member = MutableMemberState(
                memberId = resolvedMemberId,
                groupInstanceId = normalizedStaticId,
                clientId = clientId,
                sessionTimeoutMs = sessionTimeoutMs,
                rebalanceTimeoutMs = effectiveRebalanceTimeoutMs,
                lastHeartbeatMs = nowMs,
                protocols = protocols,
                assignment = previousAssignment,
                replayedFromLog = false,
            )

            val isNewMember = existing == null
            val protocolsChanged = existing != null && existing.protocols != protocols
            state.members[resolvedMemberId] = member
            if (normalizedStaticId != null) {
                state.staticMemberIndex[normalizedStaticId] = resolvedMemberId
            }

            val deferred = CompletableDeferred<JoinGroupOutcome>()
            state.awaitingJoinCallbacks.put(resolvedMemberId, deferred)?.cancel()

            // Static leader/follower rejoining in STABLE without metadata change could fast-path,
            // otherwise transition into PREPARING_REBALANCE so all active members synchronize.
            if (state.state != GroupState.PREPARING_REBALANCE) {
                if (isNewMember || protocolsChanged || state.state == GroupState.EMPTY || state.state == GroupState.COMPLETING_REBALANCE || state.state == GroupState.STABLE) {
                    beginPreparingRebalanceLocked(groupId, state, isInitialFromEmpty = state.generationId == 0 && state.members.size == 1)
                }
            }

            maybeCompleteJoinPhaseLocked(groupId, state)
            deferred
        }

        return joinWaiter.await()
    }

    suspend fun syncGroup(
        groupId: GroupId,
        generationId: Int,
        memberId: String,
        groupInstanceId: String?,
        protocolType: String?,
        protocolName: String?,
        assignments: List<SyncGroupAssignmentInput>,
    ): SyncGroupOutcome {
        if (groupId.value.isBlank()) {
            return SyncGroupOutcome(errorCode = ErrorCode.INVALID_GROUP_ID)
        }
        val activePartition = when (val ownership = requireOwnedActivePartition(partitionForGroup(groupId))) {
            is PartitionOwnershipCheck.Unavailable -> return SyncGroupOutcome(errorCode = ownership.errorCode)
            is PartitionOwnershipCheck.Active -> ownership
        }
        if (memberId.isBlank()) {
            return SyncGroupOutcome(errorCode = ErrorCode.UNKNOWN_MEMBER_ID)
        }

        val state = groups[groupId] ?: return SyncGroupOutcome(errorCode = ErrorCode.UNKNOWN_MEMBER_ID)
        val normalizedStaticId = groupInstanceId?.takeIf { it.isNotBlank() }

        val syncWaiter: CompletableDeferred<SyncGroupOutcome> = state.mutex.withLock {
            val member = state.members[memberId]
                ?: return SyncGroupOutcome(errorCode = ErrorCode.UNKNOWN_MEMBER_ID)

            if (normalizedStaticId != null && member.groupInstanceId != null && member.groupInstanceId != normalizedStaticId) {
                return SyncGroupOutcome(errorCode = ErrorCode.FENCED_INSTANCE_ID)
            }
            if (generationId != state.generationId) {
                return SyncGroupOutcome(errorCode = ErrorCode.ILLEGAL_GENERATION)
            }
            if (protocolType != null && state.protocolType != null && protocolType != state.protocolType) {
                return SyncGroupOutcome(errorCode = ErrorCode.INCONSISTENT_GROUP_PROTOCOL)
            }
            if (protocolName != null && state.protocolName != null && protocolName != state.protocolName) {
                return SyncGroupOutcome(errorCode = ErrorCode.INCONSISTENT_GROUP_PROTOCOL)
            }

            member.lastHeartbeatMs = clock.millis()
            member.replayedFromLog = false

            when (state.state) {
                GroupState.EMPTY, GroupState.DEAD -> {
                    return SyncGroupOutcome(errorCode = ErrorCode.UNKNOWN_MEMBER_ID)
                }
                GroupState.PREPARING_REBALANCE -> {
                    return SyncGroupOutcome(errorCode = ErrorCode.REBALANCE_IN_PROGRESS)
                }
                GroupState.STABLE -> {
                    return SyncGroupOutcome(
                        errorCode = ErrorCode.NONE,
                        protocolType = state.protocolType,
                        protocolName = state.protocolName,
                        assignment = member.assignment.copyOf(),
                    )
                }
                GroupState.COMPLETING_REBALANCE -> {
                    val deferred = CompletableDeferred<SyncGroupOutcome>()
                    state.awaitingSyncCallbacks.put(memberId, deferred)?.cancel()

                    if (memberId == state.leaderId) {
                        val assignmentByMember = assignments.associate { it.memberId to it.assignment }
                        for ((id, m) in state.members) {
                            m.assignment = assignmentByMember[id]?.copyOf() ?: ByteArray(0)
                        }
                        val persistErr = persistGroupMetadataLocked(
                            groupId = groupId,
                            state = state,
                            activePartition = activePartition,
                        )
                        if (persistErr != ErrorCode.NONE) {
                            val callbacks = LinkedHashMap(state.awaitingSyncCallbacks)
                            state.awaitingSyncCallbacks.clear()
                            for ((_, waiter) in callbacks) {
                                waiter.complete(SyncGroupOutcome(errorCode = persistErr))
                            }
                        } else {
                            completeSyncPhaseLocked(state)
                        }
                    }
                    deferred
                }
            }
        }

        return syncWaiter.await()
    }

    suspend fun heartbeat(
        groupId: GroupId,
        generationId: Int,
        memberId: String,
        groupInstanceId: String?,
    ): ErrorCode {
        if (groupId.value.isBlank()) return ErrorCode.INVALID_GROUP_ID
        when (val ownership = requireOwnedActivePartition(partitionForGroup(groupId))) {
            is PartitionOwnershipCheck.Unavailable -> return ownership.errorCode
            is PartitionOwnershipCheck.Active -> Unit
        }
        if (memberId.isBlank()) return ErrorCode.UNKNOWN_MEMBER_ID

        val state = groups[groupId] ?: return ErrorCode.UNKNOWN_MEMBER_ID
        val normalizedStaticId = groupInstanceId?.takeIf { it.isNotBlank() }

        return state.mutex.withLock {
            when (state.state) {
                GroupState.EMPTY, GroupState.DEAD -> ErrorCode.UNKNOWN_MEMBER_ID
                GroupState.PREPARING_REBALANCE -> {
                    val member = state.members[memberId] ?: return@withLock ErrorCode.UNKNOWN_MEMBER_ID
                    if (normalizedStaticId != null && member.groupInstanceId != null && member.groupInstanceId != normalizedStaticId) {
                        return@withLock ErrorCode.FENCED_INSTANCE_ID
                    }
                    member.lastHeartbeatMs = clock.millis()
                    member.replayedFromLog = false
                    ErrorCode.REBALANCE_IN_PROGRESS
                }
                GroupState.COMPLETING_REBALANCE, GroupState.STABLE -> {
                    val member = state.members[memberId] ?: return@withLock ErrorCode.UNKNOWN_MEMBER_ID
                    if (normalizedStaticId != null && member.groupInstanceId != null && member.groupInstanceId != normalizedStaticId) {
                        return@withLock ErrorCode.FENCED_INSTANCE_ID
                    }
                    if (generationId != state.generationId) {
                        return@withLock ErrorCode.ILLEGAL_GENERATION
                    }
                    member.lastHeartbeatMs = clock.millis()
                    member.replayedFromLog = false
                    ErrorCode.NONE
                }
            }
        }
    }

    suspend fun leaveGroup(
        groupId: GroupId,
        membersToLeave: List<LeaveMemberInput>,
    ): LeaveGroupOutcome {
        if (groupId.value.isBlank()) {
            return LeaveGroupOutcome(errorCode = ErrorCode.INVALID_GROUP_ID)
        }
        val activePartition = when (val ownership = requireOwnedActivePartition(partitionForGroup(groupId))) {
            is PartitionOwnershipCheck.Unavailable -> return LeaveGroupOutcome(errorCode = ownership.errorCode)
            is PartitionOwnershipCheck.Active -> ownership
        }

        val state = groups[groupId]
            ?: return LeaveGroupOutcome(
                errorCode = ErrorCode.NONE,
                members = membersToLeave.map {
                    LeaveMemberResult(
                        memberId = it.memberId,
                        groupInstanceId = it.groupInstanceId,
                        errorCode = ErrorCode.UNKNOWN_MEMBER_ID,
                    )
                },
            )

        return state.mutex.withLock {
            val memberResults = ArrayList<LeaveMemberResult>(membersToLeave.size)
            var removedAnyActiveMember = false

            for (leaving in membersToLeave) {
                val staticId = leaving.groupInstanceId?.takeIf { it.isNotBlank() }
                val targetMemberId = if (staticId != null) {
                    state.staticMemberIndex[staticId]
                } else {
                    leaving.memberId
                }

                if (targetMemberId != null && state.pendingDynamicMembers.remove(targetMemberId) != null) {
                    memberResults.add(
                        LeaveMemberResult(
                            memberId = leaving.memberId,
                            groupInstanceId = leaving.groupInstanceId,
                            errorCode = ErrorCode.NONE,
                        ),
                    )
                    continue
                }

                val existing = if (targetMemberId != null) state.members[targetMemberId] else null
                if (existing == null) {
                    memberResults.add(
                        LeaveMemberResult(
                            memberId = leaving.memberId,
                            groupInstanceId = leaving.groupInstanceId,
                            errorCode = ErrorCode.UNKNOWN_MEMBER_ID,
                        ),
                    )
                    continue
                }

                if (staticId != null && leaving.memberId.isNotBlank() && existing.memberId != leaving.memberId) {
                    memberResults.add(
                        LeaveMemberResult(
                            memberId = leaving.memberId,
                            groupInstanceId = leaving.groupInstanceId,
                            errorCode = ErrorCode.FENCED_INSTANCE_ID,
                        ),
                    )
                    continue
                }

                removeMemberLocked(state, existing.memberId)
                removedAnyActiveMember = true
                memberResults.add(
                    LeaveMemberResult(
                        memberId = leaving.memberId,
                        groupInstanceId = leaving.groupInstanceId,
                        errorCode = ErrorCode.NONE,
                    ),
                )
            }

            if (removedAnyActiveMember) {
                onMembershipShrunkLocked(groupId, state)
                if (state.state == GroupState.EMPTY) {
                    runCatching {
                        persistGroupMetadataLocked(
                            groupId = groupId,
                            state = state,
                            activePartition = activePartition,
                        )
                    }
                }
            }

            LeaveGroupOutcome(
                errorCode = ErrorCode.NONE,
                members = memberResults,
            )
        }
    }

    suspend fun commitOffsets(
        groupId: GroupId,
        generationIdOrMemberEpoch: Int,
        memberId: String,
        groupInstanceId: String?,
        partitions: List<PartitionOffsetCommitInput>,
    ): List<PartitionOffsetCommitResult> {
        if (partitions.isEmpty()) return emptyList()

        if (groupId.value.isBlank()) {
            return partitions.map { PartitionOffsetCommitResult(it.topic, it.partition, ErrorCode.INVALID_GROUP_ID) }
        }
        val activePartition = when (val ownership = requireOwnedActivePartition(partitionForGroup(groupId))) {
            is PartitionOwnershipCheck.Unavailable -> {
                return partitions.map { PartitionOffsetCommitResult(it.topic, it.partition, ownership.errorCode) }
            }
            is PartitionOwnershipCheck.Active -> ownership
        }

        val state = groups.computeIfAbsent(groupId) { GroupRuntimeState() }
        val normalizedStaticId = groupInstanceId?.takeIf { it.isNotBlank() }

        return state.mutex.withLock {
            // Validate active group membership unless this is a standalone/simple commit (generationId < 0 with empty group)
            val groupError = validateOffsetCommitMembershipLocked(
                state = state,
                generationId = generationIdOrMemberEpoch,
                memberId = memberId,
                staticInstanceId = normalizedStaticId,
            )
            if (groupError != ErrorCode.NONE) {
                return@withLock partitions.map {
                    PartitionOffsetCommitResult(it.topic, it.partition, groupError)
                }
            }

            val metadataSnapshot = clusterMetadata.currentSnapshot()
            val nowMs = clock.millis()
            val results = ArrayList<PartitionOffsetCommitResult>(partitions.size)
            val validEntriesToPersist = ArrayList<Pair<GroupTopicPartitionKey, CommittedOffsetRecord>>(partitions.size)

            for (req in partitions) {
                val topicMeta = metadataSnapshot.topicsByName[req.topic]
                val partitionExists = topicMeta?.findPartition(req.partition) != null
                when {
                    !partitionExists -> {
                        results.add(
                            PartitionOffsetCommitResult(
                                topic = req.topic,
                                partition = req.partition,
                                errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                            ),
                        )
                    }
                    req.committedOffset < 0L -> {
                        results.add(
                            PartitionOffsetCommitResult(
                                topic = req.topic,
                                partition = req.partition,
                                errorCode = ErrorCode.INVALID_COMMIT_OFFSET_SIZE,
                            ),
                        )
                    }
                    req.committedMetadata != null && req.committedMetadata.length > MAX_OFFSET_METADATA_CHARS -> {
                        results.add(
                            PartitionOffsetCommitResult(
                                topic = req.topic,
                                partition = req.partition,
                                errorCode = ErrorCode.OFFSET_METADATA_TOO_LARGE,
                            ),
                        )
                    }
                    else -> {
                        val key = GroupTopicPartitionKey(groupId, req.topic, req.partition)
                        val record = CommittedOffsetRecord(
                            offset = req.committedOffset,
                            leaderEpoch = req.committedLeaderEpoch,
                            metadata = req.committedMetadata,
                            commitTimestampMs = nowMs,
                        )
                        validEntriesToPersist.add(key to record)
                        results.add(
                            PartitionOffsetCommitResult(
                                topic = req.topic,
                                partition = req.partition,
                                errorCode = ErrorCode.NONE,
                            ),
                        )
                    }
                }
            }

            if (validEntriesToPersist.isNotEmpty()) {
                val recordEntries = validEntriesToPersist.map { (key, value) ->
                    RecordEntry(
                        key = ConsumerOffsetsCodec.encodeOffsetCommitKey(key),
                        value = ConsumerOffsetsCodec.encodeOffsetCommitValue(value),
                    )
                }
                val batchBytes = RecordBatchCodec.encodeBatch(
                    records = recordEntries,
                    baseTimestamp = nowMs,
                )
                val targetOffsetsPartition = activePartition.partition.partitionId
                val writeErr = appendInternalAndAwaitQuorum(
                    tp = TopicPartition(CONSUMER_OFFSETS_TOPIC, targetOffsetsPartition),
                    expectedLeaderEpoch = activePartition.leaderEpoch,
                    rawBatchBytes = batchBytes,
                )
                if (writeErr != ErrorCode.NONE) {
                    return@withLock partitions.map {
                        PartitionOffsetCommitResult(it.topic, it.partition, writeErr)
                    }
                }
                for ((key, value) in validEntriesToPersist) {
                    committedOffsets[key] = value
                }
            }

            results
        }
    }

    /**
     * Handles `TxnOffsetCommit` (API Key 28): validates membership & target partitions, appends
     * transactional offset batches (`IS_TRANSACTIONAL_MASK`) into `__consumer_offsets-<p>` with
     * `acks = -1`, and buffers them in [pendingTransactionalOffsets] until `WriteTxnMarkers`
     * (`COMMIT` or `ABORT`) arrives.
     */
    suspend fun commitTransactionalOffsets(
        transactionalIdRaw: String,
        groupId: GroupId,
        producerId: Long,
        producerEpoch: Short,
        generationId: Int,
        memberId: String,
        groupInstanceId: String?,
        partitions: List<PartitionOffsetCommitInput>,
    ): List<PartitionOffsetCommitResult> {
        if (partitions.isEmpty()) return emptyList()

        if (transactionalIdRaw.isBlank() || producerId < 0L || producerEpoch < 0) {
            return partitions.map { PartitionOffsetCommitResult(it.topic, it.partition, ErrorCode.INVALID_REQUEST) }
        }
        if (groupId.value.isBlank()) {
            return partitions.map { PartitionOffsetCommitResult(it.topic, it.partition, ErrorCode.INVALID_GROUP_ID) }
        }

        val activePartition = when (val ownership = requireOwnedActivePartition(partitionForGroup(groupId))) {
            is PartitionOwnershipCheck.Unavailable -> {
                return partitions.map { PartitionOffsetCommitResult(it.topic, it.partition, ownership.errorCode) }
            }
            is PartitionOwnershipCheck.Active -> ownership
        }

        val state = groups.computeIfAbsent(groupId) { GroupRuntimeState() }
        val normalizedStaticId = groupInstanceId?.takeIf { it.isNotBlank() }

        return state.mutex.withLock {
            val groupError = validateOffsetCommitMembershipLocked(
                state = state,
                generationId = generationId,
                memberId = memberId,
                staticInstanceId = normalizedStaticId,
            )
            if (groupError != ErrorCode.NONE) {
                return@withLock partitions.map {
                    PartitionOffsetCommitResult(it.topic, it.partition, groupError)
                }
            }

            val metadataSnapshot = clusterMetadata.currentSnapshot()
            val nowMs = clock.millis()
            val results = ArrayList<PartitionOffsetCommitResult>(partitions.size)
            val validEntriesToPersist = ArrayList<Pair<GroupTopicPartitionKey, CommittedOffsetRecord>>(partitions.size)

            for (req in partitions) {
                val topicMeta = metadataSnapshot.topicsByName[req.topic]
                val partitionExists = topicMeta?.findPartition(req.partition) != null
                when {
                    !partitionExists -> {
                        results.add(
                            PartitionOffsetCommitResult(
                                topic = req.topic,
                                partition = req.partition,
                                errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                            ),
                        )
                    }
                    req.committedOffset < 0L -> {
                        results.add(
                            PartitionOffsetCommitResult(
                                topic = req.topic,
                                partition = req.partition,
                                errorCode = ErrorCode.INVALID_COMMIT_OFFSET_SIZE,
                            ),
                        )
                    }
                    req.committedMetadata != null && req.committedMetadata.length > MAX_OFFSET_METADATA_CHARS -> {
                        results.add(
                            PartitionOffsetCommitResult(
                                topic = req.topic,
                                partition = req.partition,
                                errorCode = ErrorCode.OFFSET_METADATA_TOO_LARGE,
                            ),
                        )
                    }
                    else -> {
                        val key = GroupTopicPartitionKey(groupId, req.topic, req.partition)
                        val record = CommittedOffsetRecord(
                            offset = req.committedOffset,
                            leaderEpoch = req.committedLeaderEpoch,
                            metadata = req.committedMetadata,
                            commitTimestampMs = nowMs,
                        )
                        validEntriesToPersist.add(key to record)
                        results.add(
                            PartitionOffsetCommitResult(
                                topic = req.topic,
                                partition = req.partition,
                                errorCode = ErrorCode.NONE,
                            ),
                        )
                    }
                }
            }

            if (validEntriesToPersist.isNotEmpty()) {
                val recordEntries = validEntriesToPersist.map { (key, value) ->
                    RecordEntry(
                        key = ConsumerOffsetsCodec.encodeOffsetCommitKey(key),
                        value = ConsumerOffsetsCodec.encodeOffsetCommitValue(value),
                    )
                }
                val batchBytes = RecordBatchCodec.encodeBatch(
                    records = recordEntries,
                    attributes = RecordBatchCodec.IS_TRANSACTIONAL_MASK.toShort(),
                    baseTimestamp = nowMs,
                    producerId = producerId,
                    producerEpoch = producerEpoch,
                    baseSequence = 0,
                )
                val targetOffsetsPartition = activePartition.partition.partitionId
                val writeErr = appendInternalAndAwaitQuorum(
                    tp = TopicPartition(CONSUMER_OFFSETS_TOPIC, targetOffsetsPartition),
                    expectedLeaderEpoch = activePartition.leaderEpoch,
                    rawBatchBytes = batchBytes,
                )
                if (writeErr != ErrorCode.NONE) {
                    return@withLock partitions.map {
                        PartitionOffsetCommitResult(it.topic, it.partition, writeErr)
                    }
                }
                pendingOffsetsMutex.withLock {
                    val key = PendingTxnOffsetsKey(targetOffsetsPartition, producerId)
                    val map = pendingTransactionalOffsets.getOrPut(key) { LinkedHashMap() }
                    for ((offsetKey, offsetRecord) in validEntriesToPersist) {
                        map[offsetKey] = offsetRecord
                    }
                }
            }

            results
        }
    }

    /**
     * Invoked once a `COMMIT` or `ABORT` transactional control marker is durably written to
     * `__consumer_offsets-<partitionId>`.
     */
    suspend fun onTransactionalMarkerWritten(
        partitionId: PartitionId,
        producerId: Long,
        producerEpoch: Short,
        isCommit: Boolean,
    ) {
        pendingOffsetsMutex.withLock {
            val removed = pendingTransactionalOffsets.remove(PendingTxnOffsetsKey(partitionId, producerId))
            if (isCommit && removed != null && removed.isNotEmpty()) {
                committedOffsets.putAll(removed)
            }
        }
    }

    suspend fun fetchOffsets(
        groupId: GroupId,
        requestedPartitions: List<TopicPartition>?,
        requireStable: Boolean = false,
    ): Pair<ErrorCode, List<PartitionOffsetFetchResult>> {
        if (groupId.value.isBlank()) {
            return ErrorCode.INVALID_GROUP_ID to emptyList()
        }
        val activePartition = when (val ownership = requireOwnedActivePartition(partitionForGroup(groupId))) {
            is PartitionOwnershipCheck.Unavailable -> return ownership.errorCode to emptyList()
            is PartitionOwnershipCheck.Active -> ownership
        }

        if (requireStable) {
            val targetPartId = activePartition.partition.partitionId
            val hasUnstable = pendingOffsetsMutex.withLock {
                pendingTransactionalOffsets.entries.any { (pendingKey, entries) ->
                    pendingKey.partitionId == targetPartId && entries.keys.any { k ->
                        k.groupId == groupId &&
                            (requestedPartitions == null || k.topicPartition in requestedPartitions)
                    }
                }
            }
            if (hasUnstable) {
                return ErrorCode.UNSTABLE_OFFSET_COMMIT to emptyList()
            }
        }

        // Null requestedPartitions (KIP-109 / v2+) fetches all committed offsets for this group
        if (requestedPartitions == null) {
            val allForGroup = committedOffsets.entries
                .filter { it.key.groupId == groupId }
                .sortedWith(
                    compareBy<Map.Entry<GroupTopicPartitionKey, CommittedOffsetRecord>> {
                        it.key.topicPartition.topic.value
                    }.thenBy { it.key.topicPartition.partition.value },
                )
                .map { (key, record) ->
                    PartitionOffsetFetchResult(
                        topic = key.topicPartition.topic,
                        partition = key.topicPartition.partition,
                        committedOffset = record.offset,
                        committedLeaderEpoch = record.leaderEpoch,
                        metadata = record.metadata,
                        errorCode = ErrorCode.NONE,
                    )
                }
            return ErrorCode.NONE to allForGroup
        }

        val fetched = requestedPartitions.map { tp ->
            val key = GroupTopicPartitionKey(groupId, tp)
            val record = committedOffsets[key]
            if (record != null) {
                PartitionOffsetFetchResult(
                    topic = tp.topic,
                    partition = tp.partition,
                    committedOffset = record.offset,
                    committedLeaderEpoch = record.leaderEpoch,
                    metadata = record.metadata,
                    errorCode = ErrorCode.NONE,
                )
            } else {
                PartitionOffsetFetchResult(
                    topic = tp.topic,
                    partition = tp.partition,
                    committedOffset = UNCOMMITTED_OFFSET,
                    committedLeaderEpoch = -1,
                    metadata = null,
                    errorCode = ErrorCode.NONE,
                )
            }
        }
        return ErrorCode.NONE to fetched
    }

    private suspend fun reconcileOwnedPartitions(snapshot: MetadataSnapshot) {
        val offsetsTopic = snapshot.topicsByName[CONSUMER_OFFSETS_TOPIC] ?: return
        val partCount = offsetsTopic.partitions.size.coerceAtLeast(1)
        effectiveOffsetsPartitions = partCount

        val lostPartitions = ArrayList<PartitionId>()
        ownershipMutex.withLock {
            for (partMeta in offsetsTopic.partitions) {
                val pId = partMeta.partitionId
                if (partMeta.leaderId == brokerId) {
                    val existing = ownedPartitions[pId]
                    if (existing == null || existing.leaderEpoch < partMeta.leaderEpoch) {
                        existing?.loadJob?.cancel()
                        val entry = OwnedPartitionEntry(
                            partitionId = pId,
                            leaderEpoch = partMeta.leaderEpoch,
                            state = PartitionLoadState.LOADING,
                        )
                        ownedPartitions[pId] = entry
                        val scope = coordinatorScope
                        val isEmptyFreshPartition = partitionLoadDelayMs == 0L &&
                            logStore.nextOffset(CONSUMER_OFFSETS_TOPIC, pId).value == 0L
                        if (scope != null && scope.isActive && !isEmptyFreshPartition) {
                            entry.loadJob = scope.launch(CoroutineName("koka-group-load-$brokerId-${pId.value}")) {
                                loadPartitionAsync(entry, partCount)
                            }
                        } else {
                            replayPartitionFromLog(pId, partCount)
                            entry.state = PartitionLoadState.ACTIVE
                        }
                    }
                } else {
                    val removed = ownedPartitions.remove(pId)
                    if (removed != null) {
                        removed.loadJob?.cancel()
                        lostPartitions.add(pId)
                    }
                }
            }
        }

        for (lostPid in lostPartitions) {
            unloadPartitionGroupsAndOffsets(lostPid, partCount)
        }
    }

    private suspend fun loadPartitionAsync(entry: OwnedPartitionEntry, partCount: Int) {
        try {
            unloadPartitionGroupsAndOffsets(entry.partitionId, partCount, failReason = ErrorCode.COORDINATOR_LOAD_IN_PROGRESS)
            val delayMs = partitionLoadDelayMs
            if (delayMs > 0L) {
                delay(delayMs)
            }
            val replayed = replayPartitionFromLog(entry.partitionId, partCount)
            ownershipMutex.withLock {
                if (ownedPartitions[entry.partitionId] === entry) {
                    entry.state = PartitionLoadState.ACTIVE
                    logger.info {
                        "Loaded __consumer_offsets-${entry.partitionId.value} on broker $brokerId " +
                            "(leaderEpoch=${entry.leaderEpoch}, replayedRecords=$replayed)"
                    }
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.warn(e) {
                "Failed to load __consumer_offsets-${entry.partitionId.value} on broker $brokerId: ${e.message}"
            }
        }
    }

    private suspend fun unloadPartitionGroupsAndOffsets(
        partitionId: PartitionId,
        partCount: Int,
        failReason: ErrorCode = ErrorCode.NOT_COORDINATOR,
    ) {
        val groupIdsToEvict = groups.keys.filter { partitionForGroup(it, partCount) == partitionId }
        for (gid in groupIdsToEvict) {
            val state = groups.remove(gid) ?: continue
            state.mutex.withLock {
                state.rebalanceTimerJob?.cancel()
                state.rebalanceTimerJob = null
                state.syncTimerJob?.cancel()
                state.syncTimerJob = null
                val joinCallbacks = state.awaitingJoinCallbacks.values.toList()
                state.awaitingJoinCallbacks.clear()
                joinCallbacks.forEach { it.complete(JoinGroupOutcome(errorCode = failReason)) }
                val syncCallbacks = state.awaitingSyncCallbacks.values.toList()
                state.awaitingSyncCallbacks.clear()
                syncCallbacks.forEach { it.complete(SyncGroupOutcome(errorCode = failReason)) }
            }
        }
        committedOffsets.keys.removeIf { partitionForGroup(it.groupId, partCount) == partitionId }
        pendingOffsetsMutex.withLock {
            pendingTransactionalOffsets.keys.removeIf { it.partitionId == partitionId }
        }
    }

    private suspend fun replayPartitionFromLog(
        partitionId: PartitionId,
        partCount: Int = effectiveOffsetsPartitions.coerceAtLeast(1),
    ): Int {
        committedOffsets.keys.removeIf { partitionForGroup(it.groupId, partCount) == partitionId }
        groups.keys.removeIf { partitionForGroup(it, partCount) == partitionId }
        pendingOffsetsMutex.withLock {
            pendingTransactionalOffsets.keys.removeIf { it.partitionId == partitionId }
        }
        val raw = logStore.read(
            topic = CONSUMER_OFFSETS_TOPIC,
            partition = partitionId,
            fetchOffset = LogOffset(0L),
            maxBytes = Int.MAX_VALUE,
        )
        if (raw.sizeInBytes == 0) return 0

        var replayedRecords = 0
        val nowMs = clock.millis()
        val replayedPending = HashMap<Long, MutableMap<GroupTopicPartitionKey, CommittedOffsetRecord>>()
        val batches = RecordBatchCodec.decodeAllBatches(raw.recordsBytes)
        for (batch in batches) {
            if (batch.isControlBatch) {
                val isCommit = RecordBatchCodec.decodeControlMarkerIsCommitFromDecoded(batch) ?: continue
                val pending = replayedPending.remove(batch.producerId)
                if (isCommit && pending != null && pending.isNotEmpty()) {
                    committedOffsets.putAll(pending)
                    replayedRecords += pending.size
                }
                continue
            }

            val decodedBatchEntries = ArrayList<Pair<GroupTopicPartitionKey, CommittedOffsetRecord?>>()
            for (entry in batch.records) {
                val keyBytes = entry.key ?: continue
                when (val decodedKey = ConsumerOffsetsCodec.decodeKey(keyBytes)) {
                    is ConsumerOffsetsCodec.DecodedOffsetsKey.OffsetCommit -> {
                        val valueBytes = entry.value
                        val decodedValue = if (valueBytes == null) {
                            null
                        } else {
                            ConsumerOffsetsCodec.decodeOffsetCommitValue(valueBytes)
                        }
                        if (valueBytes == null || decodedValue != null) {
                            decodedBatchEntries.add(decodedKey.key to decodedValue)
                        }
                    }
                    is ConsumerOffsetsCodec.DecodedOffsetsKey.GroupMetadata -> {
                        val valueBytes = entry.value
                        if (valueBytes == null) {
                            groups.remove(decodedKey.groupId)
                        } else {
                            val decodedMeta = ConsumerOffsetsCodec.decodeGroupMetadataValue(valueBytes) ?: continue
                            if (decodedMeta.members.isEmpty()) {
                                groups.remove(decodedKey.groupId)
                            } else {
                                val restored = groups.computeIfAbsent(decodedKey.groupId) { GroupRuntimeState() }
                                restored.state = GroupState.STABLE
                                restored.generationId = decodedMeta.generationId
                                restored.protocolType = decodedMeta.protocolType
                                restored.protocolName = decodedMeta.protocolName
                                restored.leaderId = decodedMeta.leaderId
                                restored.members.clear()
                                restored.staticMemberIndex.clear()
                                for (m in decodedMeta.members) {
                                    restored.members[m.memberId] = MutableMemberState(
                                        memberId = m.memberId,
                                        groupInstanceId = m.groupInstanceId,
                                        clientId = m.clientId,
                                        sessionTimeoutMs = m.sessionTimeoutMs,
                                        rebalanceTimeoutMs = m.rebalanceTimeoutMs,
                                        lastHeartbeatMs = nowMs,
                                        protocols = m.protocols.map { GroupProtocolMetadata(it.name, it.metadata.copyOf()) },
                                        assignment = m.assignment.copyOf(),
                                        replayedFromLog = true,
                                    )
                                    if (m.groupInstanceId != null) {
                                        restored.staticMemberIndex[m.groupInstanceId] = m.memberId
                                    }
                                }
                                replayedRecords += 1
                            }
                        }
                    }
                    is ConsumerOffsetsCodec.DecodedOffsetsKey.Unknown -> Unit
                }
            }

            if (batch.isTransactional && batch.producerId >= 0L) {
                val pendingForPid = replayedPending.getOrPut(batch.producerId) { LinkedHashMap() }
                for ((k, v) in decodedBatchEntries) {
                    if (v == null) pendingForPid.remove(k) else pendingForPid[k] = v
                }
            } else {
                for ((k, v) in decodedBatchEntries) {
                    if (v == null) {
                        committedOffsets.remove(k)
                    } else {
                        committedOffsets[k] = v
                        replayedRecords += 1
                    }
                }
            }
        }

        if (replayedPending.isNotEmpty()) {
            pendingOffsetsMutex.withLock {
                for ((pid, pendingMap) in replayedPending) {
                    if (pendingMap.isNotEmpty()) {
                        pendingTransactionalOffsets[PendingTxnOffsetsKey(partitionId, pid)] = pendingMap
                    }
                }
            }
        }
        return replayedRecords
    }

    private suspend fun requireOwnedActivePartition(partitionId: PartitionId): PartitionOwnershipCheck {
        if (!initialized) {
            return PartitionOwnershipCheck.Unavailable(ErrorCode.COORDINATOR_LOAD_IN_PROGRESS)
        }
        var topicMeta = clusterMetadata.getTopic(CONSUMER_OFFSETS_TOPIC)
        if (topicMeta == null) {
            if (kraftController == null || kraftController.isSingleNodeQuorum()) {
                topicMeta = ensureOffsetsTopicExists()
            }
            if (topicMeta == null) {
                return PartitionOwnershipCheck.Unavailable(ErrorCode.COORDINATOR_NOT_AVAILABLE)
            }
        }

        val partCount = topicMeta.partitions.size.coerceAtLeast(1)
        effectiveOffsetsPartitions = partCount
        val resolvedPartitionId = PartitionId(partitionId.value.mod(partCount))
        val partMeta = topicMeta.findPartition(resolvedPartitionId)
            ?: return PartitionOwnershipCheck.Unavailable(ErrorCode.COORDINATOR_NOT_AVAILABLE)

        if (partMeta.leaderId != brokerId) {
            return PartitionOwnershipCheck.Unavailable(ErrorCode.NOT_COORDINATOR)
        }

        val owned = ownedPartitions[resolvedPartitionId]
        if (owned == null || owned.leaderEpoch < partMeta.leaderEpoch) {
            reconcileOwnedPartitions(clusterMetadata.currentSnapshot())
            val refreshed = ownedPartitions[resolvedPartitionId]
            return if (refreshed != null && refreshed.leaderEpoch == partMeta.leaderEpoch && refreshed.state == PartitionLoadState.ACTIVE) {
                PartitionOwnershipCheck.Active(partMeta, refreshed.leaderEpoch)
            } else {
                PartitionOwnershipCheck.Unavailable(ErrorCode.COORDINATOR_LOAD_IN_PROGRESS)
            }
        }
        if (owned.leaderEpoch > partMeta.leaderEpoch) {
            return PartitionOwnershipCheck.Unavailable(ErrorCode.NOT_COORDINATOR)
        }
        if (owned.state == PartitionLoadState.LOADING) {
            return PartitionOwnershipCheck.Unavailable(ErrorCode.COORDINATOR_LOAD_IN_PROGRESS)
        }
        return PartitionOwnershipCheck.Active(partMeta, owned.leaderEpoch)
    }

    private suspend fun persistGroupMetadataLocked(
        groupId: GroupId,
        state: GroupRuntimeState,
        activePartition: PartitionOwnershipCheck.Active,
    ): ErrorCode {
        val nowMs = clock.millis()
        val persistedMeta = ConsumerOffsetsCodec.PersistedGroupMetadata(
            generationId = state.generationId,
            protocolType = state.protocolType,
            protocolName = state.protocolName,
            leaderId = state.leaderId,
            members = state.members.values.map { m ->
                ConsumerOffsetsCodec.PersistedGroupMember(
                    memberId = m.memberId,
                    groupInstanceId = m.groupInstanceId,
                    clientId = m.clientId,
                    sessionTimeoutMs = m.sessionTimeoutMs,
                    rebalanceTimeoutMs = m.rebalanceTimeoutMs,
                    protocols = m.protocols.map { GroupProtocolMetadata(it.name, it.metadata.copyOf()) },
                    assignment = m.assignment.copyOf(),
                )
            },
        )
        val record = RecordEntry(
            key = ConsumerOffsetsCodec.encodeGroupMetadataKey(groupId),
            value = ConsumerOffsetsCodec.encodeGroupMetadataValue(persistedMeta),
        )
        val batchBytes = RecordBatchCodec.encodeBatch(
            records = listOf(record),
            baseTimestamp = nowMs,
        )
        return appendInternalAndAwaitQuorum(
            tp = TopicPartition(CONSUMER_OFFSETS_TOPIC, activePartition.partition.partitionId),
            expectedLeaderEpoch = activePartition.leaderEpoch,
            rawBatchBytes = batchBytes,
        )
    }

    private suspend fun appendInternalAndAwaitQuorum(
        tp: TopicPartition,
        expectedLeaderEpoch: Int,
        rawBatchBytes: ByteArray,
    ): ErrorCode {
        val currentMeta = clusterMetadata.getTopic(tp.topic)?.findPartition(tp.partition)
        if (currentMeta == null || currentMeta.leaderId != brokerId || currentMeta.leaderEpoch != expectedLeaderEpoch) {
            return ErrorCode.NOT_COORDINATOR
        }
        val appendResult = logStore.append(
            topic = tp.topic,
            partition = tp.partition,
            rawRecordsBytes = rawBatchBytes,
        )
        val repMgr = replicaManager
        if (repMgr != null) {
            val updatedHw = repMgr.onLeaderLocalAppend(tp, currentMeta, appendResult.nextOffset)
            if (updatedHw.value < appendResult.nextOffset.value) {
                val replicated = repMgr.awaitHighWatermark(
                    tp = tp,
                    requiredOffset = appendResult.nextOffset,
                    timeoutMs = internalWriteAckTimeoutMs,
                )
                if (!replicated) {
                    val afterMeta = clusterMetadata.getTopic(tp.topic)?.findPartition(tp.partition)
                    return if (afterMeta == null || afterMeta.leaderId != brokerId || afterMeta.leaderEpoch != expectedLeaderEpoch) {
                        ErrorCode.NOT_COORDINATOR
                    } else {
                        ErrorCode.REQUEST_TIMED_OUT
                    }
                }
            }
        }
        return ErrorCode.NONE
    }

    private data class PendingTxnOffsetsKey(
        val partitionId: PartitionId,
        val producerId: Long,
    )

    private enum class PartitionLoadState {
        LOADING,
        ACTIVE,
    }

    private class OwnedPartitionEntry(
        val partitionId: PartitionId,
        val leaderEpoch: Int,
        @Volatile var state: PartitionLoadState,
        var loadJob: Job? = null,
    )

    private sealed interface PartitionOwnershipCheck {
        data class Active(val partition: PartitionMetadata, val leaderEpoch: Int) : PartitionOwnershipCheck
        data class Unavailable(val errorCode: ErrorCode) : PartitionOwnershipCheck
    }

    private suspend fun ensureConsumerOffsetsTopicRegistered(): TopicMetadata {
        clusterMetadata.getTopic(CONSUMER_OFFSETS_TOPIC)?.let { return it }

        val topicId = UUID.nameUUIDFromBytes(CONSUMER_OFFSETS_TOPIC.value.encodeToByteArray())
        val partitions = (0 until offsetsTopicNumPartitions).map { index ->
            PartitionMetadata(
                partitionId = PartitionId(index),
                topicId = topicId,
                leaderId = brokerId,
                leaderEpoch = 0,
                partitionEpoch = 0,
                replicas = listOf(brokerId),
                isr = listOf(brokerId),
            )
        }

        return try {
            clusterMetadata.registerTopic(
                name = CONSUMER_OFFSETS_TOPIC,
                topicId = topicId,
                partitions = partitions,
            )
        } catch (_: TopicAlreadyExistsException) {
            clusterMetadata.getTopic(CONSUMER_OFFSETS_TOPIC)
                ?: TopicMetadata(topicId = topicId, name = CONSUMER_OFFSETS_TOPIC, partitions = partitions)
        }
    }

    private fun validateOffsetCommitMembershipLocked(
        state: GroupRuntimeState,
        generationId: Int,
        memberId: String,
        staticInstanceId: String?,
    ): ErrorCode {
        if (generationId < 0) {
            return if (state.state == GroupState.EMPTY) {
                ErrorCode.NONE
            } else {
                ErrorCode.ILLEGAL_GENERATION
            }
        }

        return when (state.state) {
            GroupState.EMPTY, GroupState.DEAD -> ErrorCode.UNKNOWN_MEMBER_ID
            GroupState.PREPARING_REBALANCE, GroupState.COMPLETING_REBALANCE -> ErrorCode.REBALANCE_IN_PROGRESS
            GroupState.STABLE -> {
                val member = state.members[memberId] ?: return ErrorCode.UNKNOWN_MEMBER_ID
                if (staticInstanceId != null && member.groupInstanceId != null && member.groupInstanceId != staticInstanceId) {
                    return ErrorCode.FENCED_INSTANCE_ID
                }
                if (generationId != state.generationId) {
                    return ErrorCode.ILLEGAL_GENERATION
                }
                member.lastHeartbeatMs = clock.millis()
                member.replayedFromLog = false
                ErrorCode.NONE
            }
        }
    }

    private fun resolveJoiningMemberIdLocked(
        state: GroupRuntimeState,
        requestedMemberId: String,
        staticInstanceId: String?,
        clientId: String,
    ): String? {
        if (staticInstanceId != null) {
            val previousMemberId = state.staticMemberIndex[staticInstanceId]
            if (previousMemberId != null && previousMemberId != requestedMemberId) {
                val fencedWaiter = state.awaitingJoinCallbacks.remove(previousMemberId)
                fencedWaiter?.complete(JoinGroupOutcome(errorCode = ErrorCode.FENCED_INSTANCE_ID))
                val fencedSync = state.awaitingSyncCallbacks.remove(previousMemberId)
                fencedSync?.complete(SyncGroupOutcome(errorCode = ErrorCode.FENCED_INSTANCE_ID))
                state.members.remove(previousMemberId)
            }
            val newId = if (requestedMemberId.isNotBlank() && state.members.containsKey(requestedMemberId)) {
                requestedMemberId
            } else {
                generateMemberId(clientId, state)
            }
            state.staticMemberIndex[staticInstanceId] = newId
            return newId
        }

        if (requestedMemberId.isEmpty()) {
            return generateMemberId(clientId, state)
        }

        if (state.members.containsKey(requestedMemberId) || state.pendingDynamicMembers.containsKey(requestedMemberId)) {
            return requestedMemberId
        }

        return null
    }

    private fun generateMemberId(clientId: String, state: GroupRuntimeState): String {
        val safePrefix = clientId.ifBlank { "consumer" }
        val seq = state.memberSequence.incrementAndGet()
        return "$safePrefix-${UUID.randomUUID()}-$seq"
    }

    private fun supportsCommonProtocolLocked(
        state: GroupRuntimeState,
        joiningMemberId: String,
        staticInstanceId: String?,
        candidateProtocols: List<GroupProtocolMetadata>,
    ): Boolean {
        val candidateNames = candidateProtocols.mapTo(linkedSetOf()) { it.name }
        val replacedStaticMemberId = staticInstanceId?.let { state.staticMemberIndex[it] }

        for ((id, existing) in state.members) {
            if (id == joiningMemberId || id == replacedStaticMemberId) continue
            val existingNames = existing.protocols.mapTo(hashSetOf()) { it.name }
            candidateNames.retainAll(existingNames)
            if (candidateNames.isEmpty()) return false
        }
        return candidateNames.isNotEmpty()
    }

    private fun beginPreparingRebalanceLocked(
        groupId: GroupId,
        state: GroupRuntimeState,
        isInitialFromEmpty: Boolean,
    ) {
        // Fail any in-flight SyncGroup waiters from a superseded CompletingRebalance generation
        val staleSyncWaiters = state.awaitingSyncCallbacks.values.toList()
        state.awaitingSyncCallbacks.clear()
        for (waiter in staleSyncWaiters) {
            waiter.complete(SyncGroupOutcome(errorCode = ErrorCode.REBALANCE_IN_PROGRESS))
        }
        state.syncTimerJob?.cancel()
        state.syncTimerJob = null

        state.state = GroupState.PREPARING_REBALANCE
        state.initialJoinDelayActive = isInitialFromEmpty && initialRebalanceDelayMs > 0

        val maxRebalanceTimeoutMs = state.members.values
            .maxOfOrNull { it.rebalanceTimeoutMs }
            ?.coerceAtLeast(1)
            ?: minSessionTimeoutMs

        val missingMembers = state.members.values.filter { !state.awaitingJoinCallbacks.containsKey(it.memberId) }
        val onlyReplayedMembersMissing = !state.initialJoinDelayActive &&
            missingMembers.isNotEmpty() &&
            missingMembers.all { it.replayedFromLog }

        val timeoutMs = when {
            state.initialJoinDelayActive -> initialRebalanceDelayMs.toLong()
            onlyReplayedMembersMissing -> minOf(maxRebalanceTimeoutMs.toLong(), REPLAYED_MEMBER_REBALANCE_TIMEOUT_CAP_MS)
            else -> maxRebalanceTimeoutMs.toLong()
        }

        scheduleRebalanceTimeoutLocked(groupId, state, timeoutMs)
    }

    private fun scheduleRebalanceTimeoutLocked(
        groupId: GroupId,
        state: GroupRuntimeState,
        delayMs: Long,
    ) {
        state.rebalanceTimerJob?.cancel()
        state.rebalanceTimerJob = null
        val scope = coordinatorScope ?: return

        state.rebalanceTimerJob = scope.launch(CoroutineName("koka-rebalance-${groupId.value}")) {
            delay(delayMs)
            state.mutex.withLock {
                if (state.state != GroupState.PREPARING_REBALANCE) return@withLock
                state.initialJoinDelayActive = false
                state.pendingDynamicMembers.clear()

                // Evict any registered members that failed to rejoin before the rebalance deadline
                val missingMemberIds = state.members.keys
                    .filter { !state.awaitingJoinCallbacks.containsKey(it) }
                for (missingId in missingMemberIds) {
                    removeMemberLocked(state, missingId)
                }

                if (state.members.isEmpty()) {
                    transitionToEmptyLocked(state)
                } else {
                    completeJoinPhaseLocked(groupId, state)
                }
            }
        }
    }

    private fun maybeCompleteJoinPhaseLocked(groupId: GroupId, state: GroupRuntimeState) {
        if (state.state != GroupState.PREPARING_REBALANCE) return
        if (state.initialJoinDelayActive) return
        if (state.pendingDynamicMembers.isNotEmpty()) return
        if (state.members.isEmpty()) {
            transitionToEmptyLocked(state)
            return
        }

        val allKnownMembersJoined = state.members.keys.all { state.awaitingJoinCallbacks.containsKey(it) }
        if (allKnownMembersJoined) {
            completeJoinPhaseLocked(groupId, state)
        }
    }

    private fun completeJoinPhaseLocked(groupId: GroupId, state: GroupRuntimeState) {
        state.rebalanceTimerJob?.cancel()
        state.rebalanceTimerJob = null
        state.initialJoinDelayActive = false

        if (state.members.isEmpty()) {
            transitionToEmptyLocked(state)
            return
        }

        state.generationId += 1
        val electedProtocol = selectGroupProtocolLocked(state)
        state.protocolName = electedProtocol

        val currentLeader = state.leaderId
        val electedLeader = if (currentLeader != null && state.members.containsKey(currentLeader)) {
            currentLeader
        } else {
            state.members.keys.first()
        }
        state.leaderId = electedLeader
        state.state = GroupState.COMPLETING_REBALANCE

        val leaderMemberList = state.members.values.map { m ->
            JoinGroupMemberSummary(
                memberId = m.memberId,
                groupInstanceId = m.groupInstanceId,
                metadata = m.metadataForProtocol(electedProtocol),
            )
        }

        val callbacks = LinkedHashMap(state.awaitingJoinCallbacks)
        state.awaitingJoinCallbacks.clear()

        for ((id, waiter) in callbacks) {
            val isLeader = id == electedLeader
            waiter.complete(
                JoinGroupOutcome(
                    errorCode = ErrorCode.NONE,
                    generationId = state.generationId,
                    protocolType = state.protocolType,
                    protocolName = electedProtocol,
                    leaderId = electedLeader,
                    memberId = id,
                    skipAssignment = false,
                    members = if (isLeader) leaderMemberList else emptyList(),
                ),
            )
        }

        scheduleSyncTimeoutLocked(groupId, state, state.generationId)
    }

    private fun scheduleSyncTimeoutLocked(
        groupId: GroupId,
        state: GroupRuntimeState,
        expectedGeneration: Int,
    ) {
        state.syncTimerJob?.cancel()
        state.syncTimerJob = null
        val scope = coordinatorScope ?: return

        val syncTimeoutMs = state.members.values
            .maxOfOrNull { it.rebalanceTimeoutMs }
            ?.coerceAtLeast(minSessionTimeoutMs)
            ?.toLong()
            ?: minSessionTimeoutMs.toLong()

        state.syncTimerJob = scope.launch(CoroutineName("koka-sync-${groupId.value}")) {
            delay(syncTimeoutMs)
            state.mutex.withLock {
                if (state.state != GroupState.COMPLETING_REBALANCE || state.generationId != expectedGeneration) {
                    return@withLock
                }
                // Leader did not send SyncGroup in time: evict non-synced members and trigger a fresh rebalance
                val unsyncedIds = state.members.keys.filter { !state.awaitingSyncCallbacks.containsKey(it) }
                for (id in unsyncedIds) {
                    removeMemberLocked(state, id)
                }
                if (state.members.isEmpty()) {
                    val waiters = state.awaitingSyncCallbacks.values.toList()
                    state.awaitingSyncCallbacks.clear()
                    waiters.forEach { it.complete(SyncGroupOutcome(errorCode = ErrorCode.REBALANCE_IN_PROGRESS)) }
                    transitionToEmptyLocked(state)
                } else {
                    beginPreparingRebalanceLocked(groupId, state, isInitialFromEmpty = false)
                }
            }
        }
    }

    private fun completeSyncPhaseLocked(state: GroupRuntimeState) {
        state.syncTimerJob?.cancel()
        state.syncTimerJob = null
        state.state = GroupState.STABLE

        val callbacks = LinkedHashMap(state.awaitingSyncCallbacks)
        state.awaitingSyncCallbacks.clear()

        for ((id, waiter) in callbacks) {
            val assignedBytes = state.members[id]?.assignment?.copyOf() ?: ByteArray(0)
            waiter.complete(
                SyncGroupOutcome(
                    errorCode = ErrorCode.NONE,
                    protocolType = state.protocolType,
                    protocolName = state.protocolName,
                    assignment = assignedBytes,
                ),
            )
        }
    }

    private fun selectGroupProtocolLocked(state: GroupRuntimeState): String {
        val allMembers = state.members.values.toList()
        if (allMembers.isEmpty()) return ""

        val commonCandidates = allMembers.first().protocols.map { it.name }.filter { candidate ->
            allMembers.all { m -> m.protocols.any { it.name == candidate } }
        }
        if (commonCandidates.size <= 1) {
            return commonCandidates.firstOrNull() ?: allMembers.first().protocols.first().name
        }

        // Standard Kafka majority vote across common supported protocols (ties broken by first member's preference order)
        val votes = LinkedHashMap<String, Int>()
        for (candidate in commonCandidates) {
            votes[candidate] = 0
        }
        for (member in allMembers) {
            val preferred = member.protocols.firstOrNull { votes.containsKey(it.name) }?.name
            if (preferred != null) {
                votes[preferred] = (votes[preferred] ?: 0) + 1
            }
        }
        return votes.maxBy { it.value }.key
    }

    private fun evictExpiredMembersLocked(
        groupId: GroupId,
        state: GroupRuntimeState,
        nowMs: Long,
    ): Int {
        // Expire abandoned KIP-394 pending dynamic member IDs
        val expiredPending = state.pendingDynamicMembers.values
            .filter { nowMs - it.createdAtMs > it.sessionTimeoutMs.toLong() }
            .map { it.memberId }
        for (pendingId in expiredPending) {
            state.pendingDynamicMembers.remove(pendingId)
        }

        var evictedCount = 0
        if (state.state == GroupState.STABLE || state.state == GroupState.COMPLETING_REBALANCE) {
            val expiredMemberIds = state.members.values
                .filter { nowMs - it.lastHeartbeatMs > it.sessionTimeoutMs.toLong() }
                .map { it.memberId }

            for (memberId in expiredMemberIds) {
                removeMemberLocked(state, memberId)
                evictedCount += 1
                logger.info { "Expired consumer group member '$memberId' from group '${groupId.value}' due to heartbeat timeout" }
            }
        }

        if (evictedCount > 0) {
            onMembershipShrunkLocked(groupId, state)
        } else if (expiredPending.isNotEmpty() && state.state == GroupState.PREPARING_REBALANCE) {
            maybeCompleteJoinPhaseLocked(groupId, state)
        }

        return evictedCount
    }

    private fun removeMemberLocked(state: GroupRuntimeState, memberId: String) {
        val removed = state.members.remove(memberId)
        if (removed?.groupInstanceId != null) {
            state.staticMemberIndex.remove(removed.groupInstanceId, memberId)
        }
        state.awaitingJoinCallbacks.remove(memberId)?.complete(
            JoinGroupOutcome(errorCode = ErrorCode.UNKNOWN_MEMBER_ID),
        )
        state.awaitingSyncCallbacks.remove(memberId)?.complete(
            SyncGroupOutcome(errorCode = ErrorCode.UNKNOWN_MEMBER_ID),
        )
        if (state.leaderId == memberId) {
            state.leaderId = state.members.keys.firstOrNull()
        }
    }

    private fun onMembershipShrunkLocked(groupId: GroupId, state: GroupRuntimeState) {
        if (state.members.isEmpty()) {
            transitionToEmptyLocked(state)
            return
        }
        when (state.state) {
            GroupState.PREPARING_REBALANCE -> maybeCompleteJoinPhaseLocked(groupId, state)
            GroupState.COMPLETING_REBALANCE, GroupState.STABLE -> {
                beginPreparingRebalanceLocked(groupId, state, isInitialFromEmpty = false)
            }
            GroupState.EMPTY, GroupState.DEAD -> Unit
        }
    }

    private fun transitionToEmptyLocked(state: GroupRuntimeState) {
        state.rebalanceTimerJob?.cancel()
        state.rebalanceTimerJob = null
        state.syncTimerJob?.cancel()
        state.syncTimerJob = null
        state.initialJoinDelayActive = false
        state.state = GroupState.EMPTY
        state.leaderId = null
        state.protocolName = null
        if (state.pendingDynamicMembers.isEmpty()) {
            state.protocolType = null
        }
    }

    private class PendingMemberSlot(
        val memberId: String,
        val sessionTimeoutMs: Int,
        val createdAtMs: Long,
    )

    private class MutableMemberState(
        val memberId: String,
        val groupInstanceId: String?,
        val clientId: String,
        var sessionTimeoutMs: Int,
        var rebalanceTimeoutMs: Int,
        var lastHeartbeatMs: Long,
        var protocols: List<GroupProtocolMetadata>,
        var assignment: ByteArray,
        var replayedFromLog: Boolean = false,
    ) {
        fun metadataForProtocol(protocolName: String): ByteArray =
            protocols.firstOrNull { it.name == protocolName }?.metadata?.copyOf() ?: ByteArray(0)

        fun toSnapshot(): GroupMemberSnapshot = GroupMemberSnapshot(
            memberId = memberId,
            groupInstanceId = groupInstanceId,
            clientId = clientId,
            sessionTimeoutMs = sessionTimeoutMs,
            rebalanceTimeoutMs = rebalanceTimeoutMs,
            lastHeartbeatMs = lastHeartbeatMs,
            protocols = protocols.map { GroupProtocolMetadata(it.name, it.metadata.copyOf()) },
            assignment = assignment.copyOf(),
        )
    }

    private class GroupRuntimeState {
        val mutex = Mutex()
        val memberSequence = AtomicInteger(0)
        var state: GroupState = GroupState.EMPTY
        var generationId: Int = 0
        var protocolType: String? = null
        var protocolName: String? = null
        var leaderId: String? = null
        var initialJoinDelayActive: Boolean = false
        val members = LinkedHashMap<String, MutableMemberState>()
        val staticMemberIndex = HashMap<String, String>()
        val pendingDynamicMembers = LinkedHashMap<String, PendingMemberSlot>()
        val awaitingJoinCallbacks = LinkedHashMap<String, CompletableDeferred<JoinGroupOutcome>>()
        val awaitingSyncCallbacks = LinkedHashMap<String, CompletableDeferred<SyncGroupOutcome>>()
        var rebalanceTimerJob: Job? = null
        var syncTimerJob: Job? = null

        fun toSnapshot(groupId: GroupId): GroupSnapshot = GroupSnapshot(
            groupId = groupId,
            state = state,
            generationId = generationId,
            protocolType = protocolType,
            protocolName = protocolName,
            leaderId = leaderId,
            members = members.values.map { it.toSnapshot() },
        )
    }

    companion object {
        val CONSUMER_OFFSETS_TOPIC: TopicName = TopicName("__consumer_offsets")
        const val UNCOMMITTED_OFFSET: Long = -1L
        const val DEFAULT_EXPIRATION_CHECK_INTERVAL_MS: Long = 500L
        const val DEFAULT_INTERNAL_WRITE_ACK_TIMEOUT_MS: Int = 5_000
        private const val MAX_OFFSET_METADATA_CHARS: Int = 4_096
        private const val CONTROL_BATCH_MASK: Int = 0x20
        private const val REPLAYED_MEMBER_REBALANCE_TIMEOUT_CAP_MS: Long = 500L

        fun partitionForGroup(groupId: GroupId, numPartitions: Int): PartitionId {
            val count = numPartitions.coerceAtLeast(1)
            val positiveHash = abs(groupId.value.hashCode().toLong())
            return PartitionId((positiveHash % count.toLong()).toInt())
        }
    }
}
