package br.com.ocartaxo.kokazero.replication

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.MetadataSnapshot
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.raft.FollowerPartitionFetchQuery
import br.com.ocartaxo.kokazero.raft.InterBrokerRpcClient
import br.com.ocartaxo.kokazero.raft.KRaftController
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.TopicPartition
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.emptyFlow
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.flow.onSubscription
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import java.time.Clock
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

private val logger = KotlinLogging.logger {}

enum class HighWatermarkWaitResult {
    COMMITTED,
    TIMED_OUT,
    NOT_LEADER,
}

data class IsrMetricsSnapshot(
    val ledPartitions: Int,
    val underReplicatedPartitions: Int,
    val offlinePartitions: Int,
    val activeFollowerWorkers: Int,
)

/**
 * Coordinates multi-broker data-plane partition replication:
 * - Tracks follower `LogEndOffset` (`LEO`) progress on partition leaders, advances committed `highWatermark`
 *   across the active `ISR`, and unblocks `Produce(acks = -1)` & consumer `Fetch` long-polling reactively.
 * - Spawns **one structured follower fetch coroutine per `leaderBrokerId`** (`Fetch v14`, `replica_id >= 0`),
 *   batching all partitions led by that peer into a single grouped multi-partition `Fetch` to eliminate
 *   `120 ms` head-of-line blocking between idle and active partitions while truncating uncommitted tails
 *   on `leaderEpoch` transitions.
 * - Shrinks and expands partition `ISR` dynamically via `KRaftController.submitAlterPartition`.
 */
class ReplicaManager(
    val localNodeId: Int,
    private val clusterMetadata: ClusterMetadata,
    private val logStore: PartitionLogStore,
    private val kraftController: KRaftController,
    private val rpcClient: InterBrokerRpcClient,
    private val replicaLagTimeMaxMs: Long = DEFAULT_REPLICA_LAG_TIME_MAX_MS,
    private val isrCheckIntervalMs: Long = DEFAULT_ISR_CHECK_INTERVAL_MS,
    private val followerFetchMaxWaitMs: Int = DEFAULT_FOLLOWER_FETCH_MAX_WAIT_MS,
    private val followerRetryBackoffMs: Long = DEFAULT_FOLLOWER_RETRY_BACKOFF_MS,
    private val clock: Clock = Clock.systemUTC(),
) {
    private val partitionStates = ConcurrentHashMap<TopicPartition, PartitionReplicaState>()
    private val followerWorkersByLeader = ConcurrentHashMap<Int, RunningLeaderFollowerWorker>()
    private val workerLifecycleMutex = Mutex()

    @Volatile
    private var batchListener: ReplicaBatchListener? = null

    fun setBatchListener(listener: ReplicaBatchListener?) {
        batchListener = listener
    }

    interface ReplicaBatchListener {
        suspend fun onReplicatedBatchesAppended(tp: TopicPartition, rawRecordsBytes: ByteArray)
        suspend fun onPartitionTruncatedOrReset(tp: TopicPartition)
    }

    internal fun activeFollowerWorkerCount(): Int = followerWorkersByLeader.size

    internal fun activeFollowerLeaderIds(): Set<Int> = followerWorkersByLeader.keys.toSet()

    fun isrMetricsSnapshot(): IsrMetricsSnapshot {
        val snapshot = clusterMetadata.currentSnapshot()
        var led = 0
        var underReplicated = 0
        var offline = 0
        for (topic in snapshot.topicsByName.values) {
            for (part in topic.partitions) {
                if (part.leaderId < 0) {
                    offline += 1
                } else if (part.leaderId == localNodeId) {
                    led += 1
                    if (part.isr.size < part.replicas.size) {
                        underReplicated += 1
                    }
                }
            }
        }
        return IsrMetricsSnapshot(
            ledPartitions = led,
            underReplicatedPartitions = underReplicated,
            offlinePartitions = offline,
            activeFollowerWorkers = followerWorkersByLeader.size,
        )
    }

    @Volatile
    private var managerJob: Job? = null

    @Volatile
    private var workerScope: CoroutineScope? = null

    suspend fun start(scope: CoroutineScope) {
        if (managerJob?.isActive == true) return

        val supJob = SupervisorJob(scope.coroutineContext[Job])
        val internalScope = CoroutineScope(scope.coroutineContext + supJob + CoroutineName("koka-replica-mgr-$localNodeId"))
        managerJob = supJob
        workerScope = internalScope

        reconcileTopology(clusterMetadata.currentSnapshot(), internalScope)

        internalScope.launch(CoroutineName("koka-replica-topology-$localNodeId")) {
            clusterMetadata.snapshot.collect { snap ->
                reconcileTopology(snap, internalScope)
            }
        }

        internalScope.launch(CoroutineName("koka-replica-isr-monitor-$localNodeId")) {
            runDynamicIsrMonitorLoop()
        }
    }

    suspend fun stop() {
        val job = managerJob
        managerJob = null
        workerScope = null
        workerLifecycleMutex.withLock {
            val active = followerWorkersByLeader.values.toList()
            followerWorkersByLeader.clear()
            for (worker in active) {
                worker.job.cancel()
            }
        }
        if (job != null) {
            job.cancelAndJoin()
        }
    }

    /**
     * Returns the current committed `highWatermark` for [tp], falling back to [localLogEndOffset]
     * for single-replica partitions.
     */
    suspend fun committedHighWatermark(
        tp: TopicPartition,
        localLogEndOffset: LogOffset,
    ): LogOffset {
        if (tp.topic == ClusterMetadata.METADATA_TOPIC) {
            return localLogEndOffset
        }
        val topicMeta = clusterMetadata.getTopic(tp.topic)
        val partMeta = topicMeta?.findPartition(tp.partition)
        if (partMeta == null || (partMeta.leaderId == localNodeId && partMeta.isr.size <= 1)) {
            val state = partitionStates.computeIfAbsent(tp) { PartitionReplicaState() }
            state.updateHighWatermarkMonotonic(localLogEndOffset.value)
            return localLogEndOffset
        }

        val state = partitionStates.computeIfAbsent(tp) { PartitionReplicaState() }
        val trackedHw = state.highWatermark.get()
        if (trackedHw < 0L) {
            val initialHw = if (partMeta.leaderId == localNodeId && partMeta.isr.size <= 1) {
                localLogEndOffset.value
            } else {
                logStore.logStartOffset(tp.topic, tp.partition).value
            }
            state.highWatermark.compareAndSet(-1L, initialHw)
            return LogOffset(state.highWatermark.get().coerceAtMost(localLogEndOffset.value))
        }
        return LogOffset(trackedHw.coerceAtMost(localLogEndOffset.value))
    }

    /**
     * Records a local leader append on [tp] and immediately recalculates `highWatermark`.
     */
    suspend fun onLeaderLocalAppend(
        tp: TopicPartition,
        partitionMeta: PartitionMetadata,
        newLeaderLeo: LogOffset,
    ): LogOffset {
        val state = partitionStates.computeIfAbsent(tp) { PartitionReplicaState() }
        val now = clock.millis()
        return state.mutex.withLock {
            state.ensureLeaderEpochInitialized(partitionMeta, localNodeId, newLeaderLeo.value, now)
            state.replicaEndOffsets[localNodeId] = newLeaderLeo.value
            state.replicaLastCaughtUpMs[localNodeId] = now
            state.replicaLastContactMs[localNodeId] = now
            val updatedHw = state.recomputeLeaderHighWatermarkLocked(partitionMeta, localNodeId, newLeaderLeo.value)
            LogOffset(updatedHw)
        }
    }

    /**
     * Records a follower `Fetch` (`replicaId >= 0`) arriving at the partition leader, updating that
     * follower's known `LogEndOffset` (`followerFetchOffset`) and advancing `highWatermark` when all
     * `ISR` members have replicated past it.
     */
    suspend fun recordFollowerFetch(
        tp: TopicPartition,
        partitionMeta: PartitionMetadata,
        followerReplicaId: Int,
        followerFetchOffset: Long,
        currentLeaderLeo: Long,
    ): LogOffset {
        val state = partitionStates.computeIfAbsent(tp) { PartitionReplicaState() }
        val now = clock.millis()
        return state.mutex.withLock {
            state.ensureLeaderEpochInitialized(partitionMeta, localNodeId, currentLeaderLeo, now)
            state.replicaEndOffsets[localNodeId] = maxOf(state.replicaEndOffsets[localNodeId] ?: 0L, currentLeaderLeo)
            state.replicaLastCaughtUpMs[localNodeId] = now
            state.replicaLastContactMs[localNodeId] = now

            val prevFollowerLeo = state.replicaEndOffsets[followerReplicaId] ?: 0L
            val effectiveFollowerLeo = maxOf(prevFollowerLeo, followerFetchOffset.coerceAtLeast(0L))
            state.replicaEndOffsets[followerReplicaId] = effectiveFollowerLeo
            state.replicaLastContactMs[followerReplicaId] = now
            if (effectiveFollowerLeo >= currentLeaderLeo) {
                state.replicaLastCaughtUpMs[followerReplicaId] = now
            }

            val updatedHw = state.recomputeLeaderHighWatermarkLocked(partitionMeta, localNodeId, currentLeaderLeo)
            LogOffset(updatedHw)
        }
    }

    /**
     * Suspends cooperatively until [tp]'s committed `highWatermark >= requiredOffset`, leadership is lost,
     * or [timeoutMs] elapses.
     * Used by `Produce(acks = -1)` and coordinator quorum writes when `isr.size > 1`.
     */
    suspend fun awaitHighWatermark(
        tp: TopicPartition,
        requiredOffset: LogOffset,
        timeoutMs: Int,
    ): Boolean = awaitHighWatermarkForLeader(
        tp = tp,
        expectedLeaderEpoch = -1,
        requiredOffset = requiredOffset,
        timeoutMs = timeoutMs,
    ) == HighWatermarkWaitResult.COMMITTED

    suspend fun awaitHighWatermarkForLeader(
        tp: TopicPartition,
        expectedLeaderEpoch: Int,
        requiredOffset: LogOffset,
        timeoutMs: Int,
    ): HighWatermarkWaitResult {
        val state = partitionStates.computeIfAbsent(tp) { PartitionReplicaState() }
        if (state.highWatermark.get() >= requiredOffset.value) {
            return HighWatermarkWaitResult.COMMITTED
        }
        if (!isStillActiveLeader(clusterMetadata.currentSnapshot(), tp, expectedLeaderEpoch)) {
            return HighWatermarkWaitResult.NOT_LEADER
        }

        val hwFlow = state.hwNotifications
            .onSubscription {
                val current = state.highWatermark.get()
                if (current >= requiredOffset.value) {
                    emit(current)
                }
            }
            .filter { it >= requiredOffset.value }
            .map { HighWatermarkWaitResult.COMMITTED }

        val leadershipFlow = clusterMetadata.snapshot
            .filter { snap -> !isStillActiveLeader(snap, tp, expectedLeaderEpoch) }
            .map { HighWatermarkWaitResult.NOT_LEADER }

        val effectiveTimeout = timeoutMs.coerceAtLeast(1).toLong()
        val outcome = withTimeoutOrNull(effectiveTimeout) {
            merge(hwFlow, leadershipFlow).first()
        }
        if (outcome != null) {
            return outcome
        }
        return when {
            state.highWatermark.get() >= requiredOffset.value -> HighWatermarkWaitResult.COMMITTED
            !isStillActiveLeader(clusterMetadata.currentSnapshot(), tp, expectedLeaderEpoch) -> HighWatermarkWaitResult.NOT_LEADER
            else -> HighWatermarkWaitResult.TIMED_OUT
        }
    }

    private fun isStillActiveLeader(
        snapshot: MetadataSnapshot,
        tp: TopicPartition,
        expectedLeaderEpoch: Int,
    ): Boolean {
        val part = snapshot.topicsByName[tp.topic]?.findPartition(tp.partition) ?: return false
        if (part.leaderId != localNodeId) return false
        if (expectedLeaderEpoch >= 0 && part.leaderEpoch != expectedLeaderEpoch) return false
        return true
    }

    /**
     * Cold [Flow] emitting whenever any partition in [watchedHighWatermarks] advances its committed `highWatermark`
     * beyond the caller's previously observed value (used by consumer `Fetch` long-polling).
     */
    fun watchHighWatermarkAdvances(watchedHighWatermarks: Map<TopicPartition, Long>): Flow<TopicPartition> {
        if (watchedHighWatermarks.isEmpty()) return emptyFlow()
        return watchedHighWatermarks.map { (tp, observedHw) ->
            val state = partitionStates.computeIfAbsent(tp) { PartitionReplicaState() }
            state.hwNotifications
                .onSubscription {
                    val current = state.highWatermark.get()
                    if (current > observedHw) {
                        emit(current)
                    }
                }
                .map { tp }
        }.merge()
    }

    // -------------------------------------------------------------------------
    // Topology Reconciliation & Structured Follower Fetch Workers
    // -------------------------------------------------------------------------

    private suspend fun reconcileTopology(snapshot: MetadataSnapshot, scope: CoroutineScope) {
        val now = clock.millis()
        val desiredByLeader = HashMap<Int, MutableList<FollowerAssignment>>()

        val sortedTopics = snapshot.topicsByName.values.sortedBy { it.name.value }
        for (topic in sortedTopics) {
            if (topic.name == ClusterMetadata.METADATA_TOPIC) continue

            for (part in topic.partitions.sortedBy { it.partitionId.value }) {
                val tp = TopicPartition(topic.name, part.partitionId)
                if (part.leaderId == localNodeId) {
                    val state = partitionStates.computeIfAbsent(tp) { PartitionReplicaState() }
                    val localLeo = logStore.nextOffset(topic.name, part.partitionId).value
                    state.mutex.withLock {
                        state.lastTruncatedFollowerEpoch = -1
                        state.ensureLeaderEpochInitialized(part, localNodeId, localLeo, now)
                        state.replicaEndOffsets[localNodeId] = localLeo
                        state.recomputeLeaderHighWatermarkLocked(part, localNodeId, localLeo)
                    }
                } else if (localNodeId in part.replicas && part.leaderId >= 0) {
                    desiredByLeader.getOrPut(part.leaderId) { ArrayList() }.add(
                        FollowerAssignment(
                            tp = tp,
                            topicId = topic.topicId,
                            leaderId = part.leaderId,
                            leaderEpoch = part.leaderEpoch,
                        ),
                    )
                }
            }
        }

        val normalizedDesiredByLeader: Map<Int, List<FollowerAssignment>> =
            desiredByLeader.mapValues { (_, list) -> list.toList() }

        workerLifecycleMutex.withLock {
            val staleLeaderIds = followerWorkersByLeader.keys.filter { leaderId ->
                val desiredList = normalizedDesiredByLeader[leaderId]
                val running = followerWorkersByLeader[leaderId]
                desiredList.isNullOrEmpty() || running == null || running.assignments != desiredList
            }

            for (staleLeaderId in staleLeaderIds) {
                val removed = followerWorkersByLeader.remove(staleLeaderId)
                removed?.job?.cancelAndJoin()
            }

            for ((leaderId, assignments) in normalizedDesiredByLeader) {
                if (assignments.isNotEmpty() && !followerWorkersByLeader.containsKey(leaderId) && scope.isActive) {
                    val job = scope.launch(
                        CoroutineName("koka-follower-leader$leaderId-node$localNodeId"),
                    ) {
                        runLeaderFollowerReplicationLoop(leaderId = leaderId, assignments = assignments)
                    }
                    followerWorkersByLeader[leaderId] = RunningLeaderFollowerWorker(
                        leaderId = leaderId,
                        assignments = assignments,
                        job = job,
                    )
                }
            }
        }
    }

    private suspend fun runLeaderFollowerReplicationLoop(
        leaderId: Int,
        assignments: List<FollowerAssignment>,
    ) {
        if (assignments.isEmpty()) return

        // On leader epoch transitions, truncate uncommitted local tails once per (partition, leaderEpoch)
        for (assignment in assignments) {
            val tp = assignment.tp
            val state = partitionStates.computeIfAbsent(tp) { PartitionReplicaState() }
            val needsEpochTruncation = state.mutex.withLock {
                if (state.lastTruncatedFollowerEpoch != assignment.leaderEpoch) {
                    state.lastTruncatedFollowerEpoch = assignment.leaderEpoch
                    true
                } else {
                    false
                }
            }
            if (needsEpochTruncation) {
                val knownCommittedHw = state.highWatermark.get()
                if (knownCommittedHw >= 0L) {
                    runCatching {
                        logStore.truncateFromOffset(tp.topic, tp.partition, LogOffset(knownCommittedHw))
                        batchListener?.onPartitionTruncatedOrReset(tp)
                    }
                }
            }
        }

        val partitionBackoffUntilMs = HashMap<TopicPartition, Long>()
        var rotationCursor = 0

        while (true) {
            try {
                val leaderEndpoint = kraftController.resolveBrokerEndpoint(leaderId)
                if (leaderEndpoint == null) {
                    delay(followerRetryBackoffMs)
                    continue
                }

                val nowMs = clock.millis()
                val totalCount = assignments.size
                val eligibleAssignments = ArrayList<FollowerAssignment>(totalCount)
                for (offset in 0 until totalCount) {
                    val candidate = assignments[(rotationCursor + offset) % totalCount]
                    val backoffUntil = partitionBackoffUntilMs[candidate.tp] ?: 0L
                    if (nowMs >= backoffUntil) {
                        eligibleAssignments.add(candidate)
                    }
                }
                rotationCursor = (rotationCursor + 1) % totalCount

                if (eligibleAssignments.isEmpty()) {
                    delay(followerRetryBackoffMs)
                    continue
                }

                val queries = ArrayList<FollowerPartitionFetchQuery>(eligibleAssignments.size)
                val queryByKey = HashMap<TopicIdPartitionKey, Pair<FollowerAssignment, Long>>(eligibleAssignments.size)

                for (assignment in eligibleAssignments) {
                    val tp = assignment.tp
                    val fetchOffset = logStore.nextOffset(tp.topic, tp.partition).value
                    val localStartOffset = logStore.logStartOffset(tp.topic, tp.partition).value
                    queries.add(
                        FollowerPartitionFetchQuery(
                            topicId = assignment.topicId,
                            partitionIndex = tp.partition.value,
                            leaderEpoch = assignment.leaderEpoch,
                            fetchOffset = fetchOffset,
                            logStartOffset = localStartOffset,
                            partitionMaxBytes = InterBrokerRpcClient.DEFAULT_REPLICA_FETCH_MAX_BYTES,
                        ),
                    )
                    queryByKey[TopicIdPartitionKey(assignment.topicId, tp.partition.value)] = assignment to fetchOffset
                }

                val results = rpcClient.sendFollowerFetch(
                    host = leaderEndpoint.first,
                    port = leaderEndpoint.second,
                    replicaId = localNodeId,
                    queries = queries,
                    maxWaitMs = followerFetchMaxWaitMs,
                    minBytes = 1,
                )

                if (results == null || results.isEmpty()) {
                    delay(followerRetryBackoffMs)
                    continue
                }

                for (partResult in results) {
                    val matched = queryByKey[TopicIdPartitionKey(partResult.topicId, partResult.partitionIndex)] ?: continue
                    val assignment = matched.first
                    val queriedFetchOffset = matched.second
                    val tp = assignment.tp
                    val state = partitionStates.computeIfAbsent(tp) { PartitionReplicaState() }

                    when (partResult.errorCode) {
                        ErrorCode.NONE -> {
                            partitionBackoffUntilMs.remove(tp)
                            val payload = partResult.recordsBytes
                            val updatedLocalLeo = if (payload != null && payload.isNotEmpty()) {
                                val appended = logStore.appendReplicatedBatches(
                                    topic = tp.topic,
                                    partition = tp.partition,
                                    rawRecordsBytes = payload,
                                )
                                batchListener?.onReplicatedBatchesAppended(tp, payload)
                                appended.nextOffset.value
                            } else {
                                queriedFetchOffset
                            }

                            if (partResult.highWatermark >= 0L) {
                                val boundedHw = minOf(partResult.highWatermark, updatedLocalLeo)
                                state.updateHighWatermarkMonotonic(boundedHw)
                            }
                        }
                        ErrorCode.OFFSET_OUT_OF_RANGE -> {
                            partitionBackoffUntilMs.remove(tp)
                            val resetOffset = partResult.logStartOffset.coerceAtLeast(0L)
                            logStore.replacePartitionBatches(
                                topic = tp.topic,
                                partition = tp.partition,
                                rawBatchesBytes = ByteArray(0),
                                startingOffset = resetOffset,
                                preserveBatchBaseOffsets = true,
                            )
                            batchListener?.onPartitionTruncatedOrReset(tp)
                            state.resetHighWatermark(resetOffset)
                        }
                        else -> {
                            partitionBackoffUntilMs[tp] = clock.millis() + followerRetryBackoffMs
                        }
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.debug(e) {
                    "Grouped follower fetch error on node $localNodeId for leader $leaderId: ${e.message}"
                }
                delay(followerRetryBackoffMs)
            }
        }
    }

    // -------------------------------------------------------------------------
    // Dynamic ISR Shrink / Expand Monitor on Partition Leaders
    // -------------------------------------------------------------------------

    private suspend fun runDynamicIsrMonitorLoop() {
        while (true) {
            delay(isrCheckIntervalMs)
            try {
                evaluateLeaderPartitionsIsr()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logger.debug(e) { "ISR evaluation error on node $localNodeId: ${e.message}" }
            }
        }
    }

    private suspend fun evaluateLeaderPartitionsIsr() {
        val snapshot = clusterMetadata.currentSnapshot()
        val now = clock.millis()

        for (topic in snapshot.topicsByName.values) {
            if (topic.name == ClusterMetadata.METADATA_TOPIC) continue

            for (part in topic.partitions) {
                if (part.leaderId != localNodeId || part.replicas.size <= 1) continue

                val tp = TopicPartition(topic.name, part.partitionId)
                val state = partitionStates.computeIfAbsent(tp) { PartitionReplicaState() }
                val leaderLeo = logStore.nextOffset(topic.name, part.partitionId).value

                val desiredIsr: List<Int>? = state.mutex.withLock {
                    state.ensureLeaderEpochInitialized(part, localNodeId, leaderLeo, now)
                    state.replicaEndOffsets[localNodeId] = leaderLeo
                    state.replicaLastCaughtUpMs[localNodeId] = now
                    val currentHw = state.highWatermark.get().coerceAtLeast(0L)

                    val nextIsr = ArrayList<Int>(part.replicas.size)
                    nextIsr.add(localNodeId)

                    for (replicaId in part.replicas) {
                        if (replicaId == localNodeId) continue
                        val brokerReg = snapshot.brokersById[replicaId]
                        if (brokerReg != null && brokerReg.fenced) {
                            continue
                        }
                        val replicaLeo = state.replicaEndOffsets[replicaId] ?: 0L
                        val lastCaughtUp = state.replicaLastCaughtUpMs[replicaId] ?: state.leaderEpochStartedMs
                        val lastContact = state.replicaLastContactMs[replicaId] ?: 0L

                        if (replicaId in part.isr) {
                            val caughtUp = replicaLeo >= leaderLeo
                            if (caughtUp) {
                                state.replicaLastCaughtUpMs[replicaId] = now
                            }
                            val withinLagWindow = caughtUp || (now - lastCaughtUp) <= replicaLagTimeMaxMs
                            if (withinLagWindow) {
                                nextIsr.add(replicaId)
                            }
                        } else {
                            // Re-admit into ISR once actively fetching and caught up to leader LEO & HW
                            val recentlyActive = lastContact > 0L && (now - lastContact) <= replicaLagTimeMaxMs
                            if (recentlyActive && replicaLeo >= currentHw && replicaLeo >= leaderLeo) {
                                state.replicaLastCaughtUpMs[replicaId] = now
                                nextIsr.add(replicaId)
                            }
                        }
                    }

                    // Preserve replica ordering matching part.replicas / existing ISR
                    val orderedNextIsr = part.replicas.filter { it in nextIsr }
                    if (orderedNextIsr.toSet() != part.isr.toSet()) orderedNextIsr else null
                }

                if (desiredIsr != null) {
                    val alterResp = kraftController.submitAlterPartition(
                        topicId = topic.topicId,
                        partitionIndex = part.partitionId.value,
                        leaderEpoch = part.leaderEpoch,
                        partitionEpoch = part.partitionEpoch,
                        newIsr = desiredIsr,
                    )
                    if (alterResp != null && alterResp.errorCode == ErrorCode.NONE) {
                        val refreshedPart = part.copy(
                            isr = alterResp.isr,
                            partitionEpoch = alterResp.partitionEpoch,
                        )
                        state.mutex.withLock {
                            state.recomputeLeaderHighWatermarkLocked(refreshedPart, localNodeId, leaderLeo)
                        }
                    }
                }
            }
        }
    }

    private data class TopicIdPartitionKey(
        val topicId: UUID,
        val partitionIndex: Int,
    )

    private data class FollowerAssignment(
        val tp: TopicPartition,
        val topicId: UUID,
        val leaderId: Int,
        val leaderEpoch: Int,
    )

    private class RunningLeaderFollowerWorker(
        val leaderId: Int,
        val assignments: List<FollowerAssignment>,
        val job: Job,
    )

    private class PartitionReplicaState {
        val mutex = Mutex()
        val highWatermark = AtomicLong(-1L)
        val hwNotifications = MutableSharedFlow<Long>(
            replay = 0,
            extraBufferCapacity = 64,
            onBufferOverflow = BufferOverflow.DROP_OLDEST,
        )

        var trackedLeaderEpoch: Int = -1
        var lastTruncatedFollowerEpoch: Int = -1
        var leaderEpochStartedMs: Long = 0L
        val replicaEndOffsets = HashMap<Int, Long>()
        val replicaLastCaughtUpMs = HashMap<Int, Long>()
        val replicaLastContactMs = HashMap<Int, Long>()

        fun ensureLeaderEpochInitialized(
            part: PartitionMetadata,
            localNodeId: Int,
            localLeo: Long,
            nowMs: Long,
        ) {
            if (trackedLeaderEpoch != part.leaderEpoch) {
                trackedLeaderEpoch = part.leaderEpoch
                leaderEpochStartedMs = nowMs
                replicaEndOffsets[localNodeId] = localLeo
                replicaLastCaughtUpMs[localNodeId] = nowMs
                for (r in part.replicas) {
                    if (r != localNodeId) {
                        replicaEndOffsets.putIfAbsent(r, 0L)
                        replicaLastCaughtUpMs[r] = nowMs
                    }
                }
            }
        }

        fun recomputeLeaderHighWatermarkLocked(
            part: PartitionMetadata,
            localNodeId: Int,
            localLeo: Long,
        ): Long {
            val activeIsr = part.isr.ifEmpty { listOf(localNodeId) }
            val candidateHw = if (activeIsr.size <= 1) {
                localLeo
            } else {
                activeIsr.minOf { replicaId ->
                    if (replicaId == localNodeId) {
                        localLeo
                    } else {
                        replicaEndOffsets[replicaId] ?: 0L
                    }
                }
            }
            return updateHighWatermarkMonotonic(candidateHw)
        }

        fun updateHighWatermarkMonotonic(candidate: Long): Long {
            while (true) {
                val prev = highWatermark.get()
                if (candidate <= prev) {
                    return prev
                }
                if (highWatermark.compareAndSet(prev, candidate)) {
                    hwNotifications.tryEmit(candidate)
                    return candidate
                }
            }
        }

        fun resetHighWatermark(newValue: Long) {
            highWatermark.set(newValue)
            hwNotifications.tryEmit(newValue)
        }
    }

    companion object {
        const val DEFAULT_REPLICA_LAG_TIME_MAX_MS: Long = 600L
        const val DEFAULT_ISR_CHECK_INTERVAL_MS: Long = 150L
        const val DEFAULT_FOLLOWER_FETCH_MAX_WAIT_MS: Int = 120
        const val DEFAULT_FOLLOWER_RETRY_BACKOFF_MS: Long = 60L
    }
}
