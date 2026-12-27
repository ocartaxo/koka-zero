package br.com.ocartaxo.kokazero.raft

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.config.QuorumVoter
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Duration
import java.util.Properties
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class KRaftResilienceTest {

    @Test
    fun `isolated follower does not inflate currentTerm during network partition thanks to KIP-996 Pre-Vote`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val nodes = LinkedHashMap<Int, BrokerRuntime>()
        val portToNode = ConcurrentHashMap<Int, Int>()
        val isolatedNode = AtomicReference<Int?>(null)

        val interceptor = InterBrokerRpcInterceptor { fromNodeId, _, toPort, _, _, _, proceed ->
            val targetNodeId = portToNode[toPort]
            val isolated = isolatedNode.get()
            if (isolated != null && (fromNodeId == isolated || targetNodeId == isolated)) {
                null
            } else {
                proceed()
            }
        }

        try {
            for (nodeId in 0..2) {
                val runtime = BrokerRuntime.bootstrap(
                    args = arrayOf(
                        "--node-id=$nodeId",
                        "--host=127.0.0.1",
                        "--port=0",
                        "--log-dir=${tempDir.resolve("node-$nodeId")}",
                        "--flush-on-produce=true",
                        "--log-cleanup-interval-ms=0",
                        "--metrics-interval-ms=0",
                    ),
                    env = emptyMap(),
                    electionTimeoutRangeMs = 150L..220L,
                    heartbeatIntervalMs = 35L,
                    brokerHeartbeatIntervalMs = 50L,
                    brokerSessionTimeoutMs = 2_000L,
                    rpcInterceptor = interceptor,
                )
                runtime.start()
                nodes[nodeId] = runtime
                portToNode[runtime.boundPort] = nodeId
            }

            val voters = nodes.entries.map { (id, rt) ->
                QuorumVoter(nodeId = id, host = "127.0.0.1", port = rt.boundPort)
            }
            nodes.values.forEach { it.joinQuorum(voters) }

            val initialLeaderId = awaitCondition(timeoutMs = 6_000L) {
                val leader = nodes.values.singleOrNull { it.kraftController.currentStatus().role == RaftRole.LEADER }
                    ?: return@awaitCondition null
                val leaderId = leader.config.nodeId
                if (nodes.values.all { it.kraftController.currentLeaderId() == leaderId }) leaderId else null
            }

            val stabilizedTerm = nodes.getValue(initialLeaderId).kraftController.currentStatus().currentTerm
            val followerId = (0..2).first { it != initialLeaderId }

            // Isolate follower completely for > 4 * max election timeout (4 * 220ms = 880ms)
            isolatedNode.set(followerId)
            delay(1_100L)

            val isolatedStatus = nodes.getValue(followerId).kraftController.currentStatus()
            assertEquals(
                stabilizedTerm,
                isolatedStatus.currentTerm,
                "Isolated follower must not inflate currentTerm while partitioned (expected=$stabilizedTerm, got=${isolatedStatus.currentTerm})",
            )

            // Heal partition and verify cluster remains stable at the same term without election storm
            isolatedNode.set(null)
            awaitCondition(timeoutMs = 4_000L) {
                val status = nodes.getValue(followerId).kraftController.currentStatus()
                if (status.leaderId == initialLeaderId && status.role == RaftRole.FOLLOWER) Unit else null
            }
            assertEquals(stabilizedTerm, nodes.getValue(initialLeaderId).kraftController.currentStatus().currentTerm)
        } finally {
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    @Test
    fun `isolated leader automatically steps down via CheckQuorum while majority elects a new leader`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val nodes = LinkedHashMap<Int, BrokerRuntime>()
        val portToNode = ConcurrentHashMap<Int, Int>()
        val isolatedNode = AtomicReference<Int?>(null)

        val interceptor = InterBrokerRpcInterceptor { fromNodeId, _, toPort, _, _, _, proceed ->
            val targetNodeId = portToNode[toPort]
            val isolated = isolatedNode.get()
            if (isolated != null && (fromNodeId == isolated || targetNodeId == isolated)) {
                null
            } else {
                proceed()
            }
        }

        try {
            for (nodeId in 0..2) {
                val runtime = BrokerRuntime.bootstrap(
                    args = arrayOf(
                        "--node-id=$nodeId",
                        "--host=127.0.0.1",
                        "--port=0",
                        "--log-dir=${tempDir.resolve("cq-node-$nodeId")}",
                        "--flush-on-produce=true",
                        "--log-cleanup-interval-ms=0",
                        "--metrics-interval-ms=0",
                    ),
                    env = emptyMap(),
                    electionTimeoutRangeMs = 150L..220L,
                    heartbeatIntervalMs = 35L,
                    brokerHeartbeatIntervalMs = 50L,
                    brokerSessionTimeoutMs = 2_000L,
                    rpcInterceptor = interceptor,
                )
                runtime.start()
                nodes[nodeId] = runtime
                portToNode[runtime.boundPort] = nodeId
            }

            val voters = nodes.entries.map { (id, rt) ->
                QuorumVoter(nodeId = id, host = "127.0.0.1", port = rt.boundPort)
            }
            nodes.values.forEach { it.joinQuorum(voters) }

            val initialLeaderId = awaitCondition(timeoutMs = 6_000L) {
                val leader = nodes.values.singleOrNull { it.kraftController.currentStatus().role == RaftRole.LEADER }
                    ?: return@awaitCondition null
                val leaderId = leader.config.nodeId
                if (nodes.values.all { it.kraftController.currentLeaderId() == leaderId }) leaderId else null
            }

            // Isolate the active leader from all followers
            isolatedNode.set(initialLeaderId)

            // Isolated leader must step down automatically via CheckQuorum
            awaitCondition(timeoutMs = 4_000L) {
                val status = nodes.getValue(initialLeaderId).kraftController.currentStatus()
                if (status.role == RaftRole.FOLLOWER && status.leaderId == null) status else null
            }

            // Majority (2 surviving nodes) must elect a new leader
            val newLeaderId = awaitCondition(timeoutMs = 4_000L) {
                val majorityNodes = nodes.filterKeys { it != initialLeaderId }.values
                val elected = majorityNodes.singleOrNull { it.kraftController.currentStatus().role == RaftRole.LEADER }
                    ?: return@awaitCondition null
                if (majorityNodes.all { it.kraftController.currentLeaderId() == elected.config.nodeId }) {
                    elected.config.nodeId
                } else {
                    null
                }
            }
            assertNotEquals(initialLeaderId, newLeaderId)
            val staleStatus = assertNotNull(nodes[initialLeaderId]).kraftController.currentStatus()
            assertEquals(RaftRole.FOLLOWER, staleStatus.role)
        } finally {
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    @Test
    fun `preferred leader balancer restores leadership to unfenced in-ISR preferred replica and skips out-of-ISR or fenced replicas`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val nodes = LinkedHashMap<Int, BrokerRuntime>()
        val blockFetchForNode = AtomicReference<Int?>(null)
        val interceptor = InterBrokerRpcInterceptor { fromNodeId, _, _, _, apiKey, _, proceed ->
            if (apiKey == ApiKey.FETCH && blockFetchForNode.get() == fromNodeId) {
                null
            } else {
                proceed()
            }
        }

        try {
            fun startNode(nodeId: Int, port: Int = 0, votersArg: String? = null): BrokerRuntime {
                val baseArgs = mutableListOf(
                    "--node-id=$nodeId",
                    "--host=127.0.0.1",
                    "--port=$port",
                    "--log-dir=${tempDir.resolve("pref-node-$nodeId")}",
                    "--flush-on-produce=true",
                    "--log-cleanup-interval-ms=0",
                    "--metrics-interval-ms=0",
                )
                if (votersArg != null) {
                    baseArgs.add("--controller-quorum-voters=$votersArg")
                }
                return BrokerRuntime.bootstrap(
                    args = baseArgs.toTypedArray(),
                    env = emptyMap(),
                    electionTimeoutRangeMs = 160L..260L,
                    heartbeatIntervalMs = 35L,
                    brokerHeartbeatIntervalMs = 50L,
                    brokerSessionTimeoutMs = 450L,
                    replicaLagTimeMaxMs = 350L,
                    leaderImbalanceCheckIntervalMs = 120L,
                    rpcInterceptor = interceptor,
                )
            }

            for (nodeId in 0..2) {
                val rt = startNode(nodeId)
                rt.start()
                nodes[nodeId] = rt
            }
            val initialVoters = nodes.entries.map { (id, rt) ->
                QuorumVoter(nodeId = id, host = "127.0.0.1", port = rt.boundPort)
            }
            val votersString = initialVoters.joinToString(",")
            nodes.values.forEach { it.joinQuorum(initialVoters) }

            val controllerId = awaitCondition(timeoutMs = 8_000L) {
                val leader = nodes.values.singleOrNull { it.kraftController.currentStatus().role == RaftRole.LEADER }
                    ?: return@awaitCondition null
                val lid = leader.config.nodeId
                val allLive = nodes.values.all {
                    it.kraftController.currentLeaderId() == lid &&
                        it.metadata.currentSnapshot().liveBrokers().size == 3
                }
                if (allLive) lid else null
            }

            // Create topic with 3 partitions RF=3 -> each node is preferred leader (replicas[0]) of 1 partition
            val bootstrap = "127.0.0.1:${nodes.getValue(controllerId).boundPort}"
            val admin = AdminClient.create(Properties().apply { put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap) })
            try {
                admin.createTopics(listOf(NewTopic("pref-topic", 3, 3.toShort()))).all().get(10, TimeUnit.SECONDS)
            } finally {
                admin.close(Duration.ofSeconds(2))
            }

            awaitCondition(timeoutMs = 5_000L) {
                val converged = nodes.values.all { rt ->
                    val t = rt.metadata.getTopic(TopicName("pref-topic"))
                    t != null && t.partitions.size == 3 && t.partitions.all { it.isr.size == 3 }
                }
                if (converged) Unit else null
            }

            val initialTopic = assertNotNull(nodes.getValue(controllerId).metadata.getTopic(TopicName("pref-topic")))
            val targetFollowerToKill = (0..2).first { it != controllerId }
            val targetPartition = initialTopic.partitions.first { it.replicas.first() == targetFollowerToKill }
            val targetPartIdx = targetPartition.partitionId.value

            // 1. Kill preferred replica -> wait until fenced & leadership fails over to a secondary replica
            val restartPort = nodes.getValue(targetFollowerToKill).boundPort
            val killedNode = assertNotNull(nodes.remove(targetFollowerToKill))
            killedNode.shutdown()

            val afterFailover = awaitCondition(timeoutMs = 6_000L) {
                val p = nodes.getValue(controllerId).metadata
                    .getTopic(TopicName("pref-topic"))
                    ?.findPartition(PartitionId(targetPartIdx))
                if (p != null && targetFollowerToKill !in p.isr && p.leaderId != targetFollowerToKill && p.leaderId >= 0) {
                    p
                } else {
                    null
                }
            }

            // While fenced, preferred replica must never become leader
            delay(280L)
            val stillFenced = assertNotNull(
                nodes.getValue(controllerId).metadata
                    .getTopic(TopicName("pref-topic"))
                    ?.findPartition(PartitionId(targetPartIdx)),
            )
            assertEquals(afterFailover.leaderId, stillFenced.leaderId)

            // 2. Produce 1 record with acks=all (surviving ISR=2) while blocking FETCH for restarted node so it stays
            //    unfenced in KRaft metadata yet out-of-ISR (lagging) when restarted!
            val producer = KafkaProducer<String, String>(
                Properties().apply {
                    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.ACKS_CONFIG, "all")
                    put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000)
                },
            )
            try {
                producer.send(ProducerRecord("pref-topic", targetPartIdx, "k0", "v0")).get(10, TimeUnit.SECONDS)
            } finally {
                producer.close(Duration.ofSeconds(2))
            }

            blockFetchForNode.set(targetFollowerToKill)
            val restarted = startNode(targetFollowerToKill, port = restartPort, votersArg = votersString)
            restarted.start()
            nodes[targetFollowerToKill] = restarted

            // Wait until restarted broker is unfenced in ClusterMetadata while still out of ISR
            awaitCondition(timeoutMs = 5_000L) {
                val snap = nodes.getValue(controllerId).metadata.currentSnapshot()
                val reg = snap.brokersById[targetFollowerToKill]
                val p = snap.topicsByName[TopicName("pref-topic")]?.findPartition(PartitionId(targetPartIdx))
                if (reg != null && !reg.fenced && p != null && targetFollowerToKill !in p.isr) p else null
            }

            // Wait > 2 preferred-leader checks: unfenced yet out-of-ISR preferred replica must NOT be elected!
            delay(300L)
            val whileOutOfIsr = assertNotNull(
                nodes.getValue(controllerId).metadata
                    .getTopic(TopicName("pref-topic"))
                    ?.findPartition(PartitionId(targetPartIdx)),
            )
            assertNotEquals(
                targetFollowerToKill,
                whileOutOfIsr.leaderId,
                "Preferred replica out of ISR must NOT be elected as leader even when unfenced",
            )

            // 3. Unblock FETCH -> restarted node catches up, enters ISR, and balancer restores preferred leadership!
            blockFetchForNode.set(null)

            val restoredPartition = awaitCondition(timeoutMs = 10_000L) {
                val activeController = nodes.values.singleOrNull {
                    it.kraftController.currentStatus().role == RaftRole.LEADER
                } ?: return@awaitCondition null
                val p = activeController.metadata
                    .getTopic(TopicName("pref-topic"))
                    ?.findPartition(PartitionId(targetPartIdx))
                if (
                    p != null &&
                    p.leaderId == targetFollowerToKill &&
                    targetFollowerToKill in p.isr &&
                    p.offlineReplicas.isEmpty() &&
                    p.leaderEpoch > whileOutOfIsr.leaderEpoch
                ) {
                    p
                } else {
                    null
                }
            }
            assertEquals(targetFollowerToKill, restoredPartition.leaderId)
            assertTrue(restoredPartition.leaderEpoch > whileOutOfIsr.leaderEpoch)
        } finally {
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    private suspend fun <T : Any> awaitCondition(
        timeoutMs: Long,
        pollMs: Long = 25L,
        probe: suspend () -> T?,
    ): T = withTimeout(timeoutMs) {
        while (true) {
            val res = probe()
            if (res != null) return@withTimeout res
            delay(pollMs)
        }
        @Suppress("UNREACHABLE_CODE")
        error("Unreachable")
    }
}
