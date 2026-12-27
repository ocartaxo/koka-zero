package br.com.ocartaxo.kokazero.raft

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.config.QuorumVoter
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.LoadedMetadataSnapshot
import br.com.ocartaxo.kokazero.metadata.MetadataRecord
import br.com.ocartaxo.kokazero.metadata.MetadataSnapshotStore
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.metadata.RegisteredBroker
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import java.time.Clock
import java.util.UUID
import kotlin.random.Random

private val logger = KotlinLogging.logger {}

/**
 * Coroutines-First KRaft Consensus & Metadata Controller managing:
 * - Raft leader election (`ApiKey.VOTE`), heartbeat & log replication (`ApiKey.RAFT_APPEND`),
 *   and lagging-follower snapshot transfer (`ApiKey.FETCH_SNAPSHOT`).
 * - Automatic & explicit compacted `.checkpoint` snapshots of `__cluster_metadata-0` with prefix log truncation.
 * - Broker registration, liveness tracking (`ApiKey.BROKER_HEARTBEAT`), automatic partition leader failover,
 *   and dynamic `ISR` mutations (`ApiKey.ALTER_PARTITION`).
 */
class KRaftController(
    val nodeId: Int,
    private val clusterId: String = DEFAULT_CLUSTER_ID,
    private val clusterMetadata: ClusterMetadata,
    logStore: PartitionLogStore,
    private val rpcClient: InterBrokerRpcClient,
    private val localEndpointProvider: () -> Pair<String, Int>,
    initialVoters: List<QuorumVoter> = emptyList(),
    private val maxRecordsBetweenSnapshots: Int = 1_000,
    private val electionTimeoutRangeMs: LongRange = DEFAULT_ELECTION_TIMEOUT_RANGE_MS,
    private val heartbeatIntervalMs: Long = DEFAULT_HEARTBEAT_INTERVAL_MS,
    private val brokerHeartbeatIntervalMs: Long = DEFAULT_BROKER_HEARTBEAT_INTERVAL_MS,
    private val brokerSessionTimeoutMs: Long = DEFAULT_BROKER_SESSION_TIMEOUT_MS,
    private val proposeTimeoutMs: Long = DEFAULT_PROPOSE_TIMEOUT_MS,
    private val checkQuorumTimeoutMs: Long = maxOf(electionTimeoutRangeMs.last * 2L, heartbeatIntervalMs * 8L),
    private val leaderImbalanceCheckIntervalMs: Long = BrokerConfig.DEFAULT_LEADER_IMBALANCE_CHECK_INTERVAL_MS,
    private val clock: Clock = Clock.systemUTC(),
) {
    private val stateMutex = Mutex()
    private val snapshotStore = MetadataSnapshotStore()
    internal val raftStorage = RaftStorage(logStore = logStore, snapshotStore = snapshotStore)

    @Volatile
    private var votersById: Map<Int, QuorumVoter> = initialVoters.associateBy { it.nodeId }

    private var role: RaftRole = RaftRole.FOLLOWER
    private var leaderId: Int? = null
    private var commitIndex: Long = 0L
    private var lastApplied: Long = 0L
    private var lastLeaderContactMs: Long = clock.millis()
    private var currentElectionTimeoutMs: Long = randomElectionTimeoutMs()

    private val nextIndexByPeer = HashMap<Int, Long>()
    private val matchIndexByPeer = HashMap<Int, Long>()
    private val peerLastAckMs = HashMap<Int, Long>()
    private val brokerLastSeenMs = HashMap<Int, Long>()
    private val pendingProposals = HashMap<Long, CompletableDeferred<Unit>>()

    private val replicationWakeup = MutableSharedFlow<Unit>(
        replay = 0,
        extraBufferCapacity = 1,
        onBufferOverflow = BufferOverflow.DROP_OLDEST,
    )
    private val _status = MutableStateFlow(
        RaftStatusSnapshot(
            nodeId = nodeId,
            role = RaftRole.FOLLOWER,
            currentTerm = 0L,
            leaderId = null,
            commitIndex = 0L,
            lastApplied = 0L,
            lastLogIndex = 0L,
            lastLogTerm = 0L,
            snapshotLastIndex = 0L,
        ),
    )
    val status: StateFlow<RaftStatusSnapshot> = _status.asStateFlow()

    @Volatile
    private var controllerJob: Job? = null

    @Volatile
    private var parentScope: CoroutineScope? = null

    fun currentStatus(): RaftStatusSnapshot = _status.value

    fun currentLeaderId(): Int? = _status.value.leaderId

    fun isControllerLeader(): Boolean = _status.value.role == RaftRole.LEADER

    fun isSingleNodeQuorum(): Boolean {
        val voters = votersById
        return voters.isEmpty() || (voters.size == 1 && voters.containsKey(nodeId))
    }

    fun quorumVoters(): List<QuorumVoter> = votersById.values.sortedBy { it.nodeId }

    fun resolveBrokerEndpoint(targetNodeId: Int): Pair<String, Int>? {
        val registered = clusterMetadata.currentSnapshot().brokersById[targetNodeId]
        if (registered != null && !registered.fenced && registered.port > 0) {
            return registered.host to registered.port
        }
        val voter = votersById[targetNodeId]
        if (voter != null && voter.port > 0) {
            return voter.host to voter.port
        }
        return null
    }

    suspend fun initialize() {
        stateMutex.withLock {
            raftStorage.initialize()
            val snapIdx = raftStorage.snapshotLastIndex()
            val lastIdx = raftStorage.lastLogIndex()
            commitIndex = if (isSingleNodeQuorumLocked()) lastIdx else snapIdx
            lastApplied = commitIndex
            lastLeaderContactMs = clock.millis()
            currentElectionTimeoutMs = randomElectionTimeoutMs()

            if (isSingleNodeQuorumLocked()) {
                val targetTerm = maxOf(1L, raftStorage.hardState.currentTerm)
                if (targetTerm != raftStorage.hardState.currentTerm || raftStorage.hardState.votedFor != nodeId) {
                    raftStorage.saveHardState(currentTerm = targetTerm, votedFor = nodeId)
                }
                role = RaftRole.LEADER
                leaderId = nodeId
            } else {
                role = RaftRole.FOLLOWER
                leaderId = null
            }
            publishStatusLocked()
        }
        clusterMetadata.attachConsensusProposer { records ->
            propose(records)
        }
    }

    suspend fun start(scope: CoroutineScope) {
        parentScope = scope
        stateMutex.withLock {
            if (isSingleNodeQuorumLocked()) {
                ensureLocalBrokerRegisteredSingleNodeLocked()
            }
        }
        restartBackgroundLoops(scope)
    }

    /**
     * Dynamically updates the KRaft quorum voter topology (enabling zero-race ephemeral-port `port = 0`
     * multi-broker startup in tests where sockets bind before voter ports are exchanged).
     */
    suspend fun configureQuorumVoters(voters: List<QuorumVoter>) {
        require(voters.map { it.nodeId }.distinct().size == voters.size) {
            "Duplicate node IDs in quorum voters: $voters"
        }
        stateMutex.withLock {
            votersById = voters.associateBy { it.nodeId }
            val now = clock.millis()
            lastLeaderContactMs = now
            currentElectionTimeoutMs = randomElectionTimeoutMs()
            for (v in voters) {
                brokerLastSeenMs[v.nodeId] = now
            }

            if (isSingleNodeQuorumLocked()) {
                val nextTerm = maxOf(1L, raftStorage.hardState.currentTerm)
                raftStorage.saveHardState(currentTerm = nextTerm, votedFor = nodeId)
                role = RaftRole.LEADER
                leaderId = nodeId
                ensureLocalBrokerRegisteredSingleNodeLocked()
            } else if (role == RaftRole.LEADER) {
                role = RaftRole.FOLLOWER
                leaderId = null
            }
            publishStatusLocked()
        }
        val activeScope = parentScope
        if (activeScope != null && activeScope.isActive) {
            restartBackgroundLoops(activeScope)
        }
    }

    suspend fun stop() {
        clusterMetadata.attachConsensusProposer(null)
        val job = controllerJob
        controllerJob = null
        if (job != null) {
            job.cancelAndJoin()
        }
        stateMutex.withLock {
            failAllPendingProposalsLocked(activeLeader = null)
        }
    }

    /**
     * Proposes a batch of [MetadataRecord]s to the KRaft log and suspends until committed by a majority of voters
     * and applied to [ClusterMetadata].
     */
    suspend fun propose(records: List<MetadataRecord>) {
        if (records.isEmpty()) return

        val proposalWaiter: CompletableDeferred<Unit>? = stateMutex.withLock {
            if (isSingleNodeQuorumLocked()) {
                commitSingleNodeRecordsLocked(records)
                return@withLock null
            }
            if (role != RaftRole.LEADER) {
                throw NotControllerException(activeLeaderId = leaderId)
            }
            val entryIndex = raftStorage.lastLogIndex() + 1L
            val entry = RaftLogEntry(
                index = entryIndex,
                term = raftStorage.hardState.currentTerm,
                records = records,
            )
            raftStorage.appendEntries(listOf(entry))
            val waiter = CompletableDeferred<Unit>()
            pendingProposals[entryIndex] = waiter
            publishStatusLocked()
            replicationWakeup.tryEmit(Unit)
            waiter
        }

        if (proposalWaiter != null) {
            try {
                withTimeout(proposeTimeoutMs) {
                    proposalWaiter.await()
                }
            } finally {
                if (!proposalWaiter.isCompleted) {
                    stateMutex.withLock {
                        pendingProposals.entries.removeIf { it.value === proposalWaiter }
                    }
                }
            }
        }
    }

    /**
     * Forces creation of a compacted `.checkpoint` snapshot up to `lastApplied` and truncates the
     * covered prefix of `__cluster_metadata-0`.
     */
    suspend fun createSnapshot(): LoadedMetadataSnapshot? = stateMutex.withLock {
        if (lastApplied <= raftStorage.snapshotLastIndex()) {
            return@withLock raftStorage.latestLoadedSnapshot
        }
        val termAtApplied = raftStorage.termAt(lastApplied) ?: raftStorage.hardState.currentTerm
        val compactedRecords = clusterMetadata.currentSnapshot().toCompactedRecords()
        val created = raftStorage.createCompactedSnapshot(
            upToIndex = lastApplied,
            upToTerm = termAtApplied,
            compactedRecords = compactedRecords,
        )
        publishStatusLocked()
        logger.info {
            "Created compacted __cluster_metadata snapshot on node $nodeId at index=${created.snapshot.lastIncludedIndex}, " +
                "term=${created.snapshot.lastIncludedTerm} (records=${compactedRecords.size})"
        }
        created
    }

    // -------------------------------------------------------------------------
    // Incoming KRaft & Cluster Control RPC Handlers
    // -------------------------------------------------------------------------

    suspend fun handleVoteRequest(request: VoteRequestData): VoteResponseData = stateMutex.withLock {
        val currentTerm = raftStorage.hardState.currentTerm
        if (request.preVote) {
            val now = clock.millis()
            val hasActiveLeader = role == RaftRole.LEADER ||
                (leaderId != null && now - lastLeaderContactMs < electionTimeoutRangeMs.first)
            val myLastTerm = raftStorage.lastLogTerm()
            val myLastIdx = raftStorage.lastLogIndex()
            val logUpToDate = request.lastLogTerm > myLastTerm ||
                (request.lastLogTerm == myLastTerm && request.lastLogIndex >= myLastIdx)
            val preVoteGranted = !hasActiveLeader && request.candidateTerm >= currentTerm && logUpToDate
            return@withLock VoteResponseData(
                errorCode = ErrorCode.NONE,
                term = currentTerm,
                voteGranted = preVoteGranted,
                leaderId = leaderId ?: -1,
            )
        }

        if (request.candidateTerm < currentTerm) {
            return@withLock VoteResponseData(
                errorCode = ErrorCode.NONE,
                term = currentTerm,
                voteGranted = false,
                leaderId = leaderId ?: -1,
            )
        }

        if (request.candidateTerm > currentTerm) {
            stepDownLocked(newTerm = request.candidateTerm, newLeaderId = null)
        }

        val updatedHard = raftStorage.hardState
        val myLastTerm = raftStorage.lastLogTerm()
        val myLastIdx = raftStorage.lastLogIndex()
        val logUpToDate = request.lastLogTerm > myLastTerm ||
            (request.lastLogTerm == myLastTerm && request.lastLogIndex >= myLastIdx)

        val canVote = (updatedHard.votedFor == null || updatedHard.votedFor == request.candidateId) && logUpToDate
        if (canVote) {
            raftStorage.saveHardState(currentTerm = updatedHard.currentTerm, votedFor = request.candidateId)
            lastLeaderContactMs = clock.millis()
            currentElectionTimeoutMs = randomElectionTimeoutMs()
            publishStatusLocked()
        }

        VoteResponseData(
            errorCode = ErrorCode.NONE,
            term = raftStorage.hardState.currentTerm,
            voteGranted = canVote,
            leaderId = leaderId ?: -1,
        )
    }

    suspend fun handleRaftAppend(request: RaftAppendRequestData): RaftAppendResponseData = stateMutex.withLock {
        val currentTerm = raftStorage.hardState.currentTerm
        if (request.term < currentTerm) {
            return@withLock RaftAppendResponseData(
                errorCode = ErrorCode.FENCED_LEADER_EPOCH,
                term = currentTerm,
                success = false,
                matchIndex = 0L,
                conflictIndex = raftStorage.lastLogIndex() + 1L,
            )
        }

        if (request.term > currentTerm || role != RaftRole.FOLLOWER || leaderId != request.leaderId) {
            stepDownLocked(newTerm = request.term, newLeaderId = request.leaderId)
        } else {
            lastLeaderContactMs = clock.millis()
        }
        brokerLastSeenMs[request.leaderId] = clock.millis()

        val snapIdx = raftStorage.snapshotLastIndex()
        if (request.prevLogIndex > raftStorage.lastLogIndex()) {
            publishStatusLocked()
            return@withLock RaftAppendResponseData(
                errorCode = ErrorCode.NONE,
                term = raftStorage.hardState.currentTerm,
                success = false,
                matchIndex = raftStorage.lastLogIndex(),
                conflictIndex = raftStorage.lastLogIndex() + 1L,
            )
        }

        if (request.prevLogIndex >= snapIdx) {
            val localPrevTerm = raftStorage.termAt(request.prevLogIndex)
            if (localPrevTerm == null || localPrevTerm != request.prevLogTerm) {
                val conflictStart = maxOf(snapIdx + 1L, request.prevLogIndex)
                raftStorage.truncateSuffixFrom(conflictStart)
                publishStatusLocked()
                return@withLock RaftAppendResponseData(
                    errorCode = ErrorCode.NONE,
                    term = raftStorage.hardState.currentTerm,
                    success = false,
                    matchIndex = raftStorage.lastLogIndex(),
                    conflictIndex = maxOf(1L, conflictStart),
                )
            }
        }

        if (request.entries.isNotEmpty()) {
            val toAppend = ArrayList<RaftLogEntry>(request.entries.size)
            for (incoming in request.entries) {
                if (incoming.index <= raftStorage.snapshotLastIndex()) {
                    continue
                }
                val existingTerm = raftStorage.termAt(incoming.index)
                if (existingTerm != null && existingTerm != incoming.term) {
                    raftStorage.truncateSuffixFrom(incoming.index)
                    toAppend.add(incoming)
                } else if (existingTerm == null) {
                    toAppend.add(incoming)
                }
            }
            if (toAppend.isNotEmpty()) {
                raftStorage.appendEntries(toAppend)
            }
        }

        val effectiveMatch = maxOf(
            request.prevLogIndex,
            request.entries.lastOrNull()?.index ?: request.prevLogIndex,
        ).coerceAtMost(raftStorage.lastLogIndex())

        if (request.leaderCommit > commitIndex) {
            commitIndex = minOf(request.leaderCommit, raftStorage.lastLogIndex())
            applyCommittedEntriesLocked()
            maybeCreateAutomaticSnapshotLocked()
        }

        publishStatusLocked()
        RaftAppendResponseData(
            errorCode = ErrorCode.NONE,
            term = raftStorage.hardState.currentTerm,
            success = true,
            matchIndex = effectiveMatch,
            conflictIndex = effectiveMatch + 1L,
        )
    }

    suspend fun handleFetchSnapshot(request: FetchSnapshotRequestData): FetchSnapshotResponseData = stateMutex.withLock {
        val currentTerm = raftStorage.hardState.currentTerm
        if (request.term < currentTerm) {
            return@withLock FetchSnapshotResponseData(
                errorCode = ErrorCode.FENCED_LEADER_EPOCH,
                term = currentTerm,
                success = false,
                snapshotIndex = raftStorage.snapshotLastIndex(),
            )
        }

        stepDownLocked(newTerm = request.term, newLeaderId = request.leaderId)
        brokerLastSeenMs[request.leaderId] = clock.millis()

        if (request.lastIncludedIndex <= raftStorage.snapshotLastIndex()) {
            publishStatusLocked()
            return@withLock FetchSnapshotResponseData(
                errorCode = ErrorCode.NONE,
                term = raftStorage.hardState.currentTerm,
                success = true,
                snapshotIndex = raftStorage.snapshotLastIndex(),
            )
        }

        val installed = raftStorage.installExternalSnapshot(
            rawCheckpointBytes = request.rawCheckpointBytes,
            leaderTerm = request.term,
        )
        val snapIdx = installed.snapshot.lastIncludedIndex
        commitIndex = maxOf(commitIndex, snapIdx)
        lastApplied = maxOf(lastApplied, snapIdx)
        clusterMetadata.installCompactedSnapshot(installed.snapshot.records)

        // Apply any retained suffix entries beyond the installed snapshot up to commitIndex
        if (commitIndex > lastApplied) {
            applyCommittedEntriesLocked()
        }
        publishStatusLocked()
        logger.info {
            "Installed leader snapshot on follower node $nodeId (index=$snapIdx, term=${installed.snapshot.lastIncludedTerm})"
        }

        FetchSnapshotResponseData(
            errorCode = ErrorCode.NONE,
            term = raftStorage.hardState.currentTerm,
            success = true,
            snapshotIndex = snapIdx,
        )
    }

    suspend fun handleBrokerHeartbeat(request: BrokerHeartbeatRequestData): BrokerHeartbeatResponseData {
        val registrationProposal: List<MetadataRecord>? = stateMutex.withLock {
            if (role != RaftRole.LEADER) {
                return@withLock null
            }
            val now = clock.millis()
            brokerLastSeenMs[request.brokerId] = now

            val snapshot = clusterMetadata.currentSnapshot()
            val existing = snapshot.brokersById[request.brokerId]
            val needsRegistration = existing == null ||
                existing.fenced ||
                existing.host != request.host ||
                existing.port != request.port

            if (!needsRegistration) {
                return BrokerHeartbeatResponseData(
                    errorCode = ErrorCode.NONE,
                    isCaughtUp = request.currentMetadataOffset >= commitIndex,
                    isFenced = false,
                    leaderId = nodeId,
                )
            }

            buildBrokerUnfenceRecords(
                targetNodeId = request.brokerId,
                host = request.host,
                port = request.port,
                nextEpoch = (existing?.epoch ?: 0L) + 1L,
            )
        }

        if (registrationProposal == null) {
            return BrokerHeartbeatResponseData(
                errorCode = ErrorCode.NOT_CONTROLLER,
                isCaughtUp = false,
                isFenced = true,
                leaderId = currentLeaderId() ?: -1,
            )
        }

        return try {
            propose(registrationProposal)
            BrokerHeartbeatResponseData(
                errorCode = ErrorCode.NONE,
                isCaughtUp = true,
                isFenced = false,
                leaderId = nodeId,
            )
        } catch (_: NotControllerException) {
            BrokerHeartbeatResponseData(
                errorCode = ErrorCode.NOT_CONTROLLER,
                isCaughtUp = false,
                isFenced = true,
                leaderId = currentLeaderId() ?: -1,
            )
        }
    }

    suspend fun handleAlterPartition(request: AlterPartitionRequestData): AlterPartitionResponseData {
        val validatedUpdate: Pair<MetadataRecord.PartitionRecord, PartitionMetadata>? = stateMutex.withLock {
            if (role != RaftRole.LEADER) {
                return AlterPartitionResponseData(
                    errorCode = ErrorCode.NOT_CONTROLLER,
                    leaderId = leaderId ?: -1,
                    leaderEpoch = -1,
                    partitionEpoch = -1,
                    isr = emptyList(),
                )
            }
            brokerLastSeenMs[request.brokerId] = clock.millis()

            val snap = clusterMetadata.currentSnapshot()
            val topic = snap.topicsById[request.topicId]
                ?: return AlterPartitionResponseData(
                    errorCode = ErrorCode.UNKNOWN_TOPIC_ID,
                    leaderId = -1,
                    leaderEpoch = -1,
                    partitionEpoch = -1,
                    isr = emptyList(),
                )
            val part = topic.findPartition(PartitionId(request.partitionIndex))
                ?: return AlterPartitionResponseData(
                    errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                    leaderId = -1,
                    leaderEpoch = -1,
                    partitionEpoch = -1,
                    isr = emptyList(),
                )

            if (part.leaderId != request.brokerId || part.leaderEpoch != request.leaderEpoch) {
                return AlterPartitionResponseData(
                    errorCode = ErrorCode.FENCED_LEADER_EPOCH,
                    leaderId = part.leaderId,
                    leaderEpoch = part.leaderEpoch,
                    partitionEpoch = part.partitionEpoch,
                    isr = part.isr,
                )
            }

            val cleanedIsr = request.newIsr.distinct().filter { it in part.replicas }
            if (cleanedIsr.isEmpty() || part.leaderId !in cleanedIsr) {
                return AlterPartitionResponseData(
                    errorCode = ErrorCode.INVALID_REQUEST,
                    leaderId = part.leaderId,
                    leaderEpoch = part.leaderEpoch,
                    partitionEpoch = part.partitionEpoch,
                    isr = part.isr,
                )
            }

            if (cleanedIsr == part.isr) {
                return AlterPartitionResponseData(
                    errorCode = ErrorCode.NONE,
                    leaderId = part.leaderId,
                    leaderEpoch = part.leaderEpoch,
                    partitionEpoch = part.partitionEpoch,
                    isr = part.isr,
                )
            }

            val updatedOffline = part.offlineReplicas.filterNot { it in cleanedIsr }
            val record = MetadataRecord.PartitionRecord(
                partitionId = part.partitionId,
                topicId = part.topicId,
                replicas = part.replicas,
                isr = cleanedIsr,
                leaderId = part.leaderId,
                leaderEpoch = part.leaderEpoch,
                partitionEpoch = part.partitionEpoch + 1,
                offlineReplicas = updatedOffline,
            )
            record to part
        }

        val (recordToCommit, _) = validatedUpdate ?: return AlterPartitionResponseData(
            errorCode = ErrorCode.NOT_CONTROLLER,
            leaderId = currentLeaderId() ?: -1,
            leaderEpoch = -1,
            partitionEpoch = -1,
            isr = emptyList(),
        )

        return try {
            propose(listOf(recordToCommit))
            AlterPartitionResponseData(
                errorCode = ErrorCode.NONE,
                leaderId = recordToCommit.leaderId,
                leaderEpoch = recordToCommit.leaderEpoch,
                partitionEpoch = recordToCommit.partitionEpoch,
                isr = recordToCommit.isr,
            )
        } catch (_: NotControllerException) {
            AlterPartitionResponseData(
                errorCode = ErrorCode.NOT_CONTROLLER,
                leaderId = currentLeaderId() ?: -1,
                leaderEpoch = -1,
                partitionEpoch = -1,
                isr = emptyList(),
            )
        }
    }

    /**
     * Submits an `AlterPartition` request either locally (if this node is the KRaft controller leader)
     * or via RPC to the active KRaft controller leader.
     */
    suspend fun submitAlterPartition(
        topicId: UUID,
        partitionIndex: Int,
        leaderEpoch: Int,
        partitionEpoch: Int,
        newIsr: List<Int>,
    ): AlterPartitionResponseData? {
        val req = AlterPartitionRequestData(
            brokerId = nodeId,
            topicId = topicId,
            partitionIndex = partitionIndex,
            leaderEpoch = leaderEpoch,
            partitionEpoch = partitionEpoch,
            newIsr = newIsr,
        )
        if (isControllerLeader()) {
            return handleAlterPartition(req)
        }
        val activeLeader = currentLeaderId() ?: return null
        val (host, port) = resolveBrokerEndpoint(activeLeader) ?: return null
        return rpcClient.sendAlterPartition(host = host, port = port, request = req)
    }

    // -------------------------------------------------------------------------
    // Background Coroutine Loops (Election, Replication, Broker Liveness)
    // -------------------------------------------------------------------------

    private suspend fun restartBackgroundLoops(scope: CoroutineScope) {
        val previous = controllerJob
        controllerJob = null
        if (previous != null) {
            previous.cancelAndJoin()
        }

        val isMultiNode = stateMutex.withLock { !isSingleNodeQuorumLocked() }
        if (!isMultiNode) {
            return
        }

        val supJob = SupervisorJob(scope.coroutineContext[Job])
        val controllerScope = CoroutineScope(scope.coroutineContext + supJob + CoroutineName("koka-kraft-$nodeId"))
        controllerJob = supJob

        controllerScope.launch(CoroutineName("koka-kraft-election-$nodeId")) {
            runElectionLoop()
        }
        controllerScope.launch(CoroutineName("koka-kraft-replication-$nodeId")) {
            runLeaderReplicationLoop()
        }
        controllerScope.launch(CoroutineName("koka-kraft-liveness-$nodeId")) {
            runBrokerLivenessLoop()
        }
        if (leaderImbalanceCheckIntervalMs > 0L) {
            controllerScope.launch(CoroutineName("koka-kraft-preferred-leader-$nodeId")) {
                runPreferredLeaderBalanceLoop()
            }
        }
    }

    private suspend fun runElectionLoop() {
        val pollStepMs = (electionTimeoutRangeMs.first / 4L).coerceIn(15L, 50L)
        while (true) {
            delay(pollStepMs)
            try {
                val preVoteRound = stateMutex.withLock {
                    if (isSingleNodeQuorumLocked() || role == RaftRole.LEADER) {
                        return@withLock null
                    }
                    val now = clock.millis()
                    if (now - lastLeaderContactMs < currentElectionTimeoutMs) {
                        return@withLock null
                    }

                    val baseTerm = raftStorage.hardState.currentTerm
                    role = RaftRole.PROSPECTIVE
                    leaderId = null
                    lastLeaderContactMs = now
                    currentElectionTimeoutMs = randomElectionTimeoutMs()
                    publishStatusLocked()

                    val peers = votersById.values.filter { it.nodeId != nodeId }
                    val majority = (votersById.size / 2) + 1
                    ElectionRoundContext(
                        term = baseTerm + 1L,
                        baseTerm = baseTerm,
                        lastLogIndex = raftStorage.lastLogIndex(),
                        lastLogTerm = raftStorage.lastLogTerm(),
                        peers = peers,
                        majority = majority,
                    )
                } ?: continue

                val preVoteSucceeded = executePreVoteRound(preVoteRound)
                if (!preVoteSucceeded) {
                    stateMutex.withLock {
                        if (role == RaftRole.PROSPECTIVE) {
                            role = RaftRole.FOLLOWER
                            publishStatusLocked()
                        }
                    }
                    continue
                }

                val electionRound = stateMutex.withLock {
                    if (role != RaftRole.PROSPECTIVE || raftStorage.hardState.currentTerm != preVoteRound.baseTerm) {
                        return@withLock null
                    }
                    val nextTerm = preVoteRound.baseTerm + 1L
                    raftStorage.saveHardState(currentTerm = nextTerm, votedFor = nodeId)
                    role = RaftRole.CANDIDATE
                    leaderId = null
                    lastLeaderContactMs = clock.millis()
                    currentElectionTimeoutMs = randomElectionTimeoutMs()
                    publishStatusLocked()
                    preVoteRound.copy(term = nextTerm)
                } ?: continue

                executeElectionRound(electionRound)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.warn(e) { "Unexpected error in KRaft election loop on node $nodeId: ${e.message}" }
            }
        }
    }

    private suspend fun executePreVoteRound(round: ElectionRoundContext): Boolean {
        if (round.peers.isEmpty()) {
            return true
        }

        val preVoteReq = VoteRequestData(
            clusterId = clusterId,
            candidateTerm = round.term,
            candidateId = nodeId,
            lastLogIndex = round.lastLogIndex,
            lastLogTerm = round.lastLogTerm,
            preVote = true,
        )
        val rpcTimeout = (electionTimeoutRangeMs.first / 2L).coerceIn(80L, 250L)

        return coroutineScope {
            val channel = Channel<VoteResponseData?>(capacity = round.peers.size)
            val rpcJobs = round.peers.map { peer ->
                launch {
                    val resp = rpcClient.sendVote(
                        host = peer.host,
                        port = peer.port,
                        request = preVoteReq,
                        timeoutMs = rpcTimeout,
                    )
                    channel.trySend(resp)
                }
            }

            var grantedPreVotes = 1
            var received = 0
            var won = false
            while (received < round.peers.size) {
                val resp = channel.receive()
                received += 1
                if (resp == null) continue

                val decision = stateMutex.withLock {
                    if (resp.term > raftStorage.hardState.currentTerm) {
                        stepDownLocked(
                            newTerm = resp.term,
                            newLeaderId = resp.leaderId.takeIf { it >= 0 },
                        )
                        publishStatusLocked()
                        return@withLock -1
                    }
                    if (role != RaftRole.PROSPECTIVE || raftStorage.hardState.currentTerm != round.baseTerm) {
                        return@withLock -1
                    }
                    if (resp.voteGranted) {
                        grantedPreVotes += 1
                        if (grantedPreVotes >= round.majority) {
                            return@withLock 1
                        }
                    }
                    0
                }

                if (decision != 0) {
                    won = decision > 0
                    rpcJobs.forEach { it.cancel() }
                    break
                }
            }
            won
        }
    }

    private suspend fun executeElectionRound(round: ElectionRoundContext) {
        if (round.peers.isEmpty()) {
            stateMutex.withLock {
                if (role == RaftRole.CANDIDATE && raftStorage.hardState.currentTerm == round.term) {
                    becomeLeaderLocked()
                }
            }
            return
        }

        val voteReq = VoteRequestData(
            clusterId = clusterId,
            candidateTerm = round.term,
            candidateId = nodeId,
            lastLogIndex = round.lastLogIndex,
            lastLogTerm = round.lastLogTerm,
            preVote = false,
        )
        val rpcTimeout = (electionTimeoutRangeMs.first / 2L).coerceIn(80L, 250L)

        coroutineScope {
            val channel = Channel<VoteResponseData?>(capacity = round.peers.size)
            val rpcJobs = round.peers.map { peer ->
                launch {
                    val resp = rpcClient.sendVote(
                        host = peer.host,
                        port = peer.port,
                        request = voteReq,
                        timeoutMs = rpcTimeout,
                    )
                    channel.trySend(resp)
                }
            }

            var grantedVotes = 1 // candidate voted for itself
            var received = 0
            while (received < round.peers.size) {
                val resp = channel.receive()
                received += 1
                if (resp == null) continue

                val wonOrAborted = stateMutex.withLock {
                    if (resp.term > raftStorage.hardState.currentTerm) {
                        stepDownLocked(
                            newTerm = resp.term,
                            newLeaderId = resp.leaderId.takeIf { it >= 0 },
                        )
                        publishStatusLocked()
                        return@withLock true
                    }
                    if (role != RaftRole.CANDIDATE || raftStorage.hardState.currentTerm != round.term) {
                        return@withLock true
                    }
                    if (resp.voteGranted) {
                        grantedVotes += 1
                        if (grantedVotes >= round.majority) {
                            becomeLeaderLocked()
                            return@withLock true
                        }
                    }
                    false
                }

                if (wonOrAborted) {
                    rpcJobs.forEach { it.cancel() }
                    break
                }
            }
        }
    }

    private suspend fun runLeaderReplicationLoop() {
        while (true) {
            withTimeoutOrNull(heartbeatIntervalMs) {
                replicationWakeup.first()
            }
            try {
                replicateOnceToAllPeers()
                checkLeaderQuorumLiveness()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.warn(e) { "Unexpected error in KRaft replication loop on node $nodeId: ${e.message}" }
            }
        }
    }

    private suspend fun replicateOnceToAllPeers() {
        val tasks = stateMutex.withLock {
            if (role != RaftRole.LEADER || isSingleNodeQuorumLocked()) {
                return@withLock emptyList()
            }
            val term = raftStorage.hardState.currentTerm
            val snapIdx = raftStorage.snapshotLastIndex()
            val commit = commitIndex
            val peers = votersById.values.filter { it.nodeId != nodeId }

            peers.mapNotNull { peer ->
                val peerNextIdx = nextIndexByPeer[peer.nodeId] ?: (raftStorage.lastLogIndex() + 1L)
                if (peerNextIdx <= snapIdx) {
                    val loadedSnap = raftStorage.latestLoadedSnapshot ?: return@mapNotNull null
                    PeerReplicationTask.SendSnapshot(
                        peer = peer,
                        request = FetchSnapshotRequestData(
                            clusterId = clusterId,
                            term = term,
                            leaderId = nodeId,
                            lastIncludedIndex = loadedSnap.snapshot.lastIncludedIndex,
                            lastIncludedTerm = loadedSnap.snapshot.lastIncludedTerm,
                            rawCheckpointBytes = loadedSnap.rawCheckpointBytes,
                        ),
                    )
                } else {
                    val prevIdx = peerNextIdx - 1L
                    val prevTerm = raftStorage.termAt(prevIdx) ?: 0L
                    val entries = raftStorage.entriesFrom(peerNextIdx)
                    PeerReplicationTask.SendAppend(
                        peer = peer,
                        request = RaftAppendRequestData(
                            clusterId = clusterId,
                            term = term,
                            leaderId = nodeId,
                            prevLogIndex = prevIdx,
                            prevLogTerm = prevTerm,
                            leaderCommit = commit,
                            entries = entries,
                        ),
                    )
                }
            }
        }

        if (tasks.isEmpty()) return

        val appendRpcTimeoutMs = minOf(
            maxOf(heartbeatIntervalMs * 2L, 80L),
            (checkQuorumTimeoutMs / 3L).coerceAtLeast(50L),
        )

        coroutineScope {
            for (task in tasks) {
                launch {
                    when (task) {
                        is PeerReplicationTask.SendAppend -> {
                            val resp = rpcClient.sendRaftAppend(
                                host = task.peer.host,
                                port = task.peer.port,
                                request = task.request,
                                timeoutMs = appendRpcTimeoutMs,
                            ) ?: return@launch

                            stateMutex.withLock {
                                processAppendResponseLocked(task.peer.nodeId, task.request.term, resp)
                            }
                        }
                        is PeerReplicationTask.SendSnapshot -> {
                            val resp = rpcClient.sendFetchSnapshot(
                                host = task.peer.host,
                                port = task.peer.port,
                                request = task.request,
                            ) ?: return@launch

                            stateMutex.withLock {
                                processSnapshotResponseLocked(task.peer.nodeId, task.request.term, resp)
                            }
                        }
                    }
                }
            }
        }
    }

    private suspend fun processAppendResponseLocked(
        peerId: Int,
        sentTerm: Long,
        resp: RaftAppendResponseData,
    ) {
        if (resp.term > raftStorage.hardState.currentTerm) {
            stepDownLocked(newTerm = resp.term, newLeaderId = null)
            publishStatusLocked()
            return
        }
        if (role != RaftRole.LEADER || raftStorage.hardState.currentTerm != sentTerm) {
            return
        }
        val now = clock.millis()
        peerLastAckMs[peerId] = now
        brokerLastSeenMs[peerId] = now

        if (resp.success) {
            val prevMatch = matchIndexByPeer[peerId] ?: 0L
            val updatedMatch = maxOf(prevMatch, resp.matchIndex)
            matchIndexByPeer[peerId] = updatedMatch
            nextIndexByPeer[peerId] = updatedMatch + 1L
            advanceLeaderCommitIndexLocked()
        } else {
            val currentNext = nextIndexByPeer[peerId] ?: (raftStorage.lastLogIndex() + 1L)
            val backedOff = minOf(currentNext - 1L, resp.conflictIndex).coerceAtLeast(1L)
            nextIndexByPeer[peerId] = backedOff
            replicationWakeup.tryEmit(Unit)
        }
        publishStatusLocked()
    }

    private suspend fun processSnapshotResponseLocked(
        peerId: Int,
        sentTerm: Long,
        resp: FetchSnapshotResponseData,
    ) {
        if (resp.term > raftStorage.hardState.currentTerm) {
            stepDownLocked(newTerm = resp.term, newLeaderId = null)
            publishStatusLocked()
            return
        }
        if (role != RaftRole.LEADER || raftStorage.hardState.currentTerm != sentTerm) {
            return
        }
        val now = clock.millis()
        peerLastAckMs[peerId] = now
        brokerLastSeenMs[peerId] = now
        if (resp.success) {
            val updatedMatch = maxOf(matchIndexByPeer[peerId] ?: 0L, resp.snapshotIndex)
            matchIndexByPeer[peerId] = updatedMatch
            nextIndexByPeer[peerId] = updatedMatch + 1L
            replicationWakeup.tryEmit(Unit)
        }
    }

    private suspend fun checkLeaderQuorumLiveness() {
        stateMutex.withLock {
            if (role != RaftRole.LEADER || isSingleNodeQuorumLocked()) {
                return@withLock
            }
            val now = clock.millis()
            val peers = votersById.values.filter { it.nodeId != nodeId }
            val majority = (votersById.size / 2) + 1
            val activeVoters = 1 + peers.count { now - (peerLastAckMs[it.nodeId] ?: 0L) < checkQuorumTimeoutMs }
            if (activeVoters < majority) {
                logger.warn {
                    "Node $nodeId stepping down from LEADER at term ${raftStorage.hardState.currentTerm}: " +
                        "CheckQuorum failed (activeVoters=$activeVoters < majority=$majority, timeoutMs=$checkQuorumTimeoutMs)"
                }
                stepDownLocked(newTerm = raftStorage.hardState.currentTerm, newLeaderId = null)
                publishStatusLocked()
            }
        }
    }

    private suspend fun runPreferredLeaderBalanceLoop() {
        while (true) {
            delay(leaderImbalanceCheckIntervalMs)
            try {
                rebalancePreferredLeadersOnce()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.debug(e) { "Preferred leader balancer tick error on node $nodeId: ${e.message}" }
            }
        }
    }

    /**
     * Evaluates all non-internal topic partitions and transfers leadership back to `replicas.first()`
     * when the preferred replica is `unfenced`, currently in `ISR`, and not marked offline.
     */
    internal suspend fun rebalancePreferredLeadersOnce(): Int {
        if (!isControllerLeader()) return 0
        val rebalanceRecords: List<MetadataRecord.PartitionRecord> = stateMutex.withLock {
            if (role != RaftRole.LEADER) return@withLock emptyList()
            val snap = clusterMetadata.currentSnapshot()
            val unfencedBrokers = snap.brokersById.values
                .filterNot { it.fenced }
                .map { it.nodeId }
                .toSet()

            buildList {
                for (topic in snap.topicsByName.values) {
                    if (topic.name == ClusterMetadata.METADATA_TOPIC) continue
                    for (part in topic.partitions) {
                        val preferred = part.replicas.firstOrNull() ?: continue
                        if (
                            part.leaderId != preferred &&
                            preferred in part.isr &&
                            preferred in unfencedBrokers &&
                            preferred !in part.offlineReplicas
                        ) {
                            add(
                                MetadataRecord.PartitionRecord(
                                    partitionId = part.partitionId,
                                    topicId = part.topicId,
                                    replicas = part.replicas,
                                    isr = part.isr,
                                    leaderId = preferred,
                                    leaderEpoch = part.leaderEpoch + 1,
                                    partitionEpoch = part.partitionEpoch + 1,
                                    offlineReplicas = part.offlineReplicas,
                                ),
                            )
                        }
                    }
                }
            }
        }

        if (rebalanceRecords.isEmpty()) return 0
        return try {
            propose(rebalanceRecords)
            logger.info {
                "Preferred leader election rebalanced ${rebalanceRecords.size} partition(s) on controller node $nodeId"
            }
            rebalanceRecords.size
        } catch (_: NotControllerException) {
            0
        }
    }

    private suspend fun runBrokerLivenessLoop() {
        while (true) {
            delay(brokerHeartbeatIntervalMs)
            try {
                val (localHost, localPort) = localEndpointProvider()
                val activeStatus = currentStatus()

                if (activeStatus.role == RaftRole.LEADER) {
                    ensureSelfRegisteredOnLeader(localHost, localPort)
                    sweepAndFenceExpiredBrokers()
                } else {
                    val knownLeader = activeStatus.leaderId
                    if (knownLeader != null && knownLeader != nodeId) {
                        val endpoint = resolveBrokerEndpoint(knownLeader)
                        if (endpoint != null && localPort > 0) {
                            rpcClient.sendBrokerHeartbeat(
                                host = endpoint.first,
                                port = endpoint.second,
                                request = BrokerHeartbeatRequestData(
                                    brokerId = nodeId,
                                    host = localHost,
                                    port = localPort,
                                    currentMetadataOffset = activeStatus.lastApplied,
                                ),
                                timeoutMs = maxOf(brokerHeartbeatIntervalMs * 3L, 250L),
                            )
                        }
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.debug(e) { "Broker liveness tick error on node $nodeId: ${e.message}" }
            }
        }
    }

    private suspend fun ensureSelfRegisteredOnLeader(localHost: String, localPort: Int) {
        if (localPort <= 0) return
        val proposal = stateMutex.withLock {
            if (role != RaftRole.LEADER) return@withLock null
            brokerLastSeenMs[nodeId] = clock.millis()
            val existing = clusterMetadata.currentSnapshot().brokersById[nodeId]
            if (existing != null && !existing.fenced && existing.host == localHost && existing.port == localPort) {
                return@withLock null
            }
            buildBrokerUnfenceRecords(
                targetNodeId = nodeId,
                host = localHost,
                port = localPort,
                nextEpoch = (existing?.epoch ?: 0L) + 1L,
            )
        } ?: return

        runCatching { propose(proposal) }
    }

    private suspend fun sweepAndFenceExpiredBrokers() {
        val fencingRecords: List<MetadataRecord> = stateMutex.withLock {
            if (role != RaftRole.LEADER) return@withLock emptyList()
            val now = clock.millis()
            val snap = clusterMetadata.currentSnapshot()

            val expiredBrokers = snap.brokersById.values.filter { broker ->
                broker.nodeId != nodeId &&
                    !broker.fenced &&
                    (now - (brokerLastSeenMs[broker.nodeId] ?: now)) >= brokerSessionTimeoutMs
            }

            if (expiredBrokers.isEmpty()) return@withLock emptyList()

            val expiredIds = expiredBrokers.map { it.nodeId }.toSet()
            buildBrokerFailoverRecords(snap, expiredBrokers, expiredIds)
        }

        if (fencingRecords.isNotEmpty()) {
            try {
                propose(fencingRecords)
            } catch (_: Exception) {
                // If leadership changed concurrently, the new leader will re-evaluate broker liveness.
            }
        }
    }

    // -------------------------------------------------------------------------
    // Internal State Machine Helpers (called with stateMutex held)
    // -------------------------------------------------------------------------

    private fun isSingleNodeQuorumLocked(): Boolean =
        votersById.isEmpty() || (votersById.size == 1 && votersById.containsKey(nodeId))

    private suspend fun stepDownLocked(newTerm: Long, newLeaderId: Int?) {
        val currentTerm = raftStorage.hardState.currentTerm
        if (newTerm > currentTerm) {
            raftStorage.saveHardState(currentTerm = newTerm, votedFor = null)
        }
        val wasLeader = role == RaftRole.LEADER
        role = RaftRole.FOLLOWER
        leaderId = newLeaderId
        lastLeaderContactMs = clock.millis()
        currentElectionTimeoutMs = randomElectionTimeoutMs()
        if (wasLeader) {
            failAllPendingProposalsLocked(activeLeader = newLeaderId)
        }
    }

    private suspend fun becomeLeaderLocked() {
        role = RaftRole.LEADER
        leaderId = nodeId
        val nextIdx = raftStorage.lastLogIndex() + 1L
        val now = clock.millis()

        nextIndexByPeer.clear()
        matchIndexByPeer.clear()
        peerLastAckMs.clear()
        for (peerId in votersById.keys) {
            if (peerId != nodeId) {
                nextIndexByPeer[peerId] = nextIdx
                matchIndexByPeer[peerId] = 0L
                peerLastAckMs[peerId] = now
                brokerLastSeenMs[peerId] = now
            }
        }
        for (registeredId in clusterMetadata.currentSnapshot().brokersById.keys) {
            brokerLastSeenMs[registeredId] = now
        }
        brokerLastSeenMs[nodeId] = now

        // Append a current-term leader registration barrier entry so previous-term entries can commit immediately
        val (localHost, localPort) = localEndpointProvider()
        if (localPort > 0) {
            val existing = clusterMetadata.currentSnapshot().brokersById[nodeId]
            val barrierRecords = buildBrokerUnfenceRecords(
                targetNodeId = nodeId,
                host = localHost,
                port = localPort,
                nextEpoch = (existing?.epoch ?: 0L) + 1L,
            )
            val barrierEntry = RaftLogEntry(
                index = nextIdx,
                term = raftStorage.hardState.currentTerm,
                records = barrierRecords,
            )
            raftStorage.appendEntries(listOf(barrierEntry))
        }

        publishStatusLocked()
        replicationWakeup.tryEmit(Unit)
        logger.info {
            "Node $nodeId elected KRaft LEADER for term ${raftStorage.hardState.currentTerm} " +
                "(voters=${votersById.keys.sorted()}, lastLogIndex=${raftStorage.lastLogIndex()})"
        }
    }

    private suspend fun advanceLeaderCommitIndexLocked() {
        val currentTerm = raftStorage.hardState.currentTerm
        val lastIdx = raftStorage.lastLogIndex()
        if (lastIdx <= commitIndex) return

        val voterIds = votersById.keys
        val majority = (voterIds.size / 2) + 1
        var candidate = lastIdx

        while (candidate > commitIndex) {
            if (raftStorage.termAt(candidate) == currentTerm) {
                val replicatedCount = voterIds.count { id ->
                    if (id == nodeId) {
                        true
                    } else {
                        (matchIndexByPeer[id] ?: 0L) >= candidate
                    }
                }
                if (replicatedCount >= majority) {
                    commitIndex = candidate
                    break
                }
            }
            candidate -= 1L
        }

        if (commitIndex > lastApplied) {
            applyCommittedEntriesLocked()
            maybeCreateAutomaticSnapshotLocked()
            replicationWakeup.tryEmit(Unit)
        }
    }

    private suspend fun applyCommittedEntriesLocked() {
        if (commitIndex <= lastApplied) return
        val entriesToApply = raftStorage.entriesInRange(
            fromInclusive = lastApplied + 1L,
            toInclusive = commitIndex,
        )
        val batchedRecords = ArrayList<MetadataRecord>()
        val completedIndices = ArrayList<Long>(entriesToApply.size)

        for (entry in entriesToApply) {
            batchedRecords.addAll(entry.records)
            lastApplied = entry.index
            completedIndices.add(entry.index)
        }
        if (batchedRecords.isNotEmpty()) {
            clusterMetadata.applyCommittedRecords(batchedRecords)
        }
        for (idx in completedIndices) {
            pendingProposals.remove(idx)?.complete(Unit)
        }
    }

    private suspend fun maybeCreateAutomaticSnapshotLocked() {
        val unsnapshottedCount = lastApplied - raftStorage.snapshotLastIndex()
        if (unsnapshottedCount < maxRecordsBetweenSnapshots.toLong()) {
            return
        }
        val termAtApplied = raftStorage.termAt(lastApplied) ?: raftStorage.hardState.currentTerm
        val compactedRecords = clusterMetadata.currentSnapshot().toCompactedRecords()
        raftStorage.createCompactedSnapshot(
            upToIndex = lastApplied,
            upToTerm = termAtApplied,
            compactedRecords = compactedRecords,
        )
        logger.debug {
            "Auto-compacted __cluster_metadata snapshot on node $nodeId at index=$lastApplied (threshold=$maxRecordsBetweenSnapshots)"
        }
    }

    private suspend fun ensureLocalBrokerRegisteredSingleNodeLocked() {
        val (localHost, localPort) = localEndpointProvider()
        if (localPort <= 0) return
        val existing = clusterMetadata.currentSnapshot().brokersById[nodeId]
        if (existing != null && !existing.fenced && existing.host == localHost && existing.port == localPort) {
            return
        }
        val record = MetadataRecord.BrokerRegistrationRecord(
            nodeId = nodeId,
            host = localHost,
            port = localPort,
            epoch = (existing?.epoch ?: 0L) + 1L,
            fenced = false,
        )
        commitSingleNodeRecordsLocked(listOf(record))
    }

    private suspend fun commitSingleNodeRecordsLocked(records: List<MetadataRecord>) {
        val term = maxOf(1L, raftStorage.hardState.currentTerm)
        if (term != raftStorage.hardState.currentTerm) {
            raftStorage.saveHardState(currentTerm = term, votedFor = nodeId)
        }
        val nextIdx = raftStorage.lastLogIndex() + 1L
        val entry = RaftLogEntry(index = nextIdx, term = term, records = records)
        raftStorage.appendEntries(listOf(entry))
        commitIndex = nextIdx
        lastApplied = nextIdx
        clusterMetadata.applyCommittedRecords(records)
        maybeCreateAutomaticSnapshotLocked()
        publishStatusLocked()
    }

    private fun buildBrokerUnfenceRecords(
        targetNodeId: Int,
        host: String,
        port: Int,
        nextEpoch: Long,
    ): List<MetadataRecord> = buildList {
        add(
            MetadataRecord.BrokerRegistrationRecord(
                nodeId = targetNodeId,
                host = host,
                port = port,
                epoch = nextEpoch,
                fenced = false,
            ),
        )
        val snap = clusterMetadata.currentSnapshot()
        for (topic in snap.topicsByName.values) {
            for (part in topic.partitions) {
                if (targetNodeId in part.offlineReplicas) {
                    val remainingOffline = part.offlineReplicas.filterNot { it == targetNodeId }
                    val restoredLeader = if (part.leaderId < 0) targetNodeId else part.leaderId
                    val restoredIsr = if (part.isr.isEmpty()) listOf(restoredLeader) else part.isr
                    val nextLeaderEpoch = if (restoredLeader != part.leaderId) part.leaderEpoch + 1 else part.leaderEpoch
                    add(
                        MetadataRecord.PartitionRecord(
                            partitionId = part.partitionId,
                            topicId = part.topicId,
                            replicas = part.replicas,
                            isr = restoredIsr,
                            leaderId = restoredLeader,
                            leaderEpoch = nextLeaderEpoch,
                            partitionEpoch = part.partitionEpoch + 1,
                            offlineReplicas = remainingOffline,
                        ),
                    )
                }
            }
        }
    }

    private fun buildBrokerFailoverRecords(
        snap: br.com.ocartaxo.kokazero.metadata.MetadataSnapshot,
        expiredBrokers: List<RegisteredBroker>,
        expiredIds: Set<Int>,
    ): List<MetadataRecord> = buildList {
        for (broker in expiredBrokers) {
            logger.info { "Fencing unresponsive broker ${broker.nodeId} (${broker.host}:${broker.port}) on KRaft leader $nodeId" }
            add(
                MetadataRecord.BrokerRegistrationRecord(
                    nodeId = broker.nodeId,
                    host = broker.host,
                    port = broker.port,
                    epoch = broker.epoch + 1L,
                    fenced = true,
                ),
            )
        }

        val unfencedBrokerIds = snap.brokersById.values
            .filter { !it.fenced && it.nodeId !in expiredIds }
            .map { it.nodeId }
            .toSet() + nodeId

        for (topic in snap.topicsByName.values) {
            for (part in topic.partitions) {
                val touchesExpired = part.leaderId in expiredIds ||
                    part.isr.any { it in expiredIds } ||
                    (part.replicas.any { it in expiredIds } && part.offlineReplicas.none { it in expiredIds })
                if (!touchesExpired) continue

                val survivingIsr = part.isr.filterNot { it in expiredIds }
                val newOffline = (part.offlineReplicas + part.replicas.filter { it in expiredIds }).distinct()

                val newLeader: Int
                val finalIsr: List<Int>
                val newLeaderEpoch: Int

                if (part.leaderId !in expiredIds) {
                    newLeader = part.leaderId
                    finalIsr = survivingIsr.ifEmpty { listOf(newLeader) }
                    newLeaderEpoch = part.leaderEpoch
                } else {
                    val candidateFromIsr = survivingIsr.firstOrNull { it in unfencedBrokerIds }
                        ?: survivingIsr.firstOrNull()
                    val fallbackReplica = part.replicas.firstOrNull { it !in expiredIds && it in unfencedBrokerIds }
                    newLeader = candidateFromIsr ?: fallbackReplica ?: -1
                    finalIsr = when {
                        survivingIsr.isNotEmpty() -> survivingIsr
                        newLeader >= 0 -> listOf(newLeader)
                        else -> emptyList()
                    }
                    newLeaderEpoch = part.leaderEpoch + 1
                }

                add(
                    MetadataRecord.PartitionRecord(
                        partitionId = part.partitionId,
                        topicId = part.topicId,
                        replicas = part.replicas,
                        isr = finalIsr,
                        leaderId = newLeader,
                        leaderEpoch = newLeaderEpoch,
                        partitionEpoch = part.partitionEpoch + 1,
                        offlineReplicas = newOffline,
                    ),
                )
            }
        }
    }

    private fun failAllPendingProposalsLocked(activeLeader: Int?) {
        val ex = NotControllerException(activeLeaderId = activeLeader)
        val waiters = pendingProposals.values.toList()
        pendingProposals.clear()
        for (waiter in waiters) {
            waiter.completeExceptionally(ex)
        }
    }

    private fun publishStatusLocked() {
        _status.value = RaftStatusSnapshot(
            nodeId = nodeId,
            role = role,
            currentTerm = raftStorage.hardState.currentTerm,
            leaderId = leaderId,
            commitIndex = commitIndex,
            lastApplied = lastApplied,
            lastLogIndex = raftStorage.lastLogIndex(),
            lastLogTerm = raftStorage.lastLogTerm(),
            snapshotLastIndex = raftStorage.snapshotLastIndex(),
        )
    }

    private fun randomElectionTimeoutMs(): Long =
        if (electionTimeoutRangeMs.first >= electionTimeoutRangeMs.last) {
            electionTimeoutRangeMs.first
        } else {
            Random.nextLong(electionTimeoutRangeMs.first, electionTimeoutRangeMs.last + 1L)
        }

    private data class ElectionRoundContext(
        val term: Long,
        val baseTerm: Long,
        val lastLogIndex: Long,
        val lastLogTerm: Long,
        val peers: List<QuorumVoter>,
        val majority: Int,
    )

    private sealed interface PeerReplicationTask {
        data class SendAppend(val peer: QuorumVoter, val request: RaftAppendRequestData) : PeerReplicationTask
        data class SendSnapshot(val peer: QuorumVoter, val request: FetchSnapshotRequestData) : PeerReplicationTask
    }

    companion object {
        const val DEFAULT_CLUSTER_ID: String = "koka-zero-cluster"
        val DEFAULT_ELECTION_TIMEOUT_RANGE_MS: LongRange = 260L..480L
        const val DEFAULT_HEARTBEAT_INTERVAL_MS: Long = 55L
        const val DEFAULT_BROKER_HEARTBEAT_INTERVAL_MS: Long = 90L
        const val DEFAULT_BROKER_SESSION_TIMEOUT_MS: Long = 750L
        const val DEFAULT_PROPOSE_TIMEOUT_MS: Long = 5_000L
    }
}
