package br.com.ocartaxo.kokazero.chaos

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.config.QuorumVoter
import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.raft.RaftRole
import br.com.ocartaxo.kokazero.storage.DiskUsageSnapshot
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator
import br.com.ocartaxo.kokazero.transaction.TransactionalId
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.config.SaslConfigs
import org.apache.kafka.common.errors.KafkaStorageException
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.time.Duration
import java.util.Properties
import java.util.Random
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class ChaosClusterFaultInjectionTest {

    @Test
    fun `chaos scenario 1 - asymmetric partition preserves term stability steps down isolated leader and loses zero acks-all records`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val transport = FaultInjectingRpcTransport(seed = FIXED_SEED)
        val nodes = ConcurrentHashMap<Int, BrokerRuntime>()
        val nodePorts = LinkedHashMap<Int, Int>()

        val checker = ClusterInvariantChecker(
            nodesProvider = { nodes.toMap() },
            watchedTopics = setOf("chaos-acks-topic"),
            transport = transport,
        )

        try {
            bootThreeNodeCluster(tempDir.resolve("s1"), transport, nodes, nodePorts)
            val initialLeaderId = awaitQuorumConverged(nodes)
            val stabilizedTerm = nodes.getValue(initialLeaderId).kraftController.currentStatus().currentTerm
            val bootstrap = nodePorts.values.joinToString(",") { "127.0.0.1:$it" }

            AdminClient.create(Properties().apply { put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap) }).use { admin ->
                admin.createTopics(listOf(NewTopic("chaos-acks-topic", 3, 3.toShort()))).all().get(10, TimeUnit.SECONDS)
            }
            awaitTopicsReady(nodes, setOf("chaos-acks-topic"))

            checker.startSampling(this, intervalMs = 20L)

            val producer = KafkaProducer<String, String>(
                Properties().apply {
                    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.ACKS_CONFIG, "all")
                    put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
                },
            )

            try {
                // Phase A: Pre-partition acks=all writes
                for (i in 0 until 15) {
                    val meta = producer.send(ProducerRecord("chaos-acks-topic", i % 3, "pre-$i", "v-$i")).get(10, TimeUnit.SECONDS)
                    checker.recordAcksAllWrite("chaos-acks-topic", meta.partition(), meta.offset(), "pre-$i", "v-$i")
                }

                // Phase B: Asymmetric partition on 1 follower (leader <-> follower blocked, thirdNode -> follower blocked,
                // follower -> thirdNode kept open so follower actively sends PreVote and gets rejected without term inflation)
                val isolatedFollower = (0..2).first { it != initialLeaderId }
                val thirdNode = (0..2).first { it != initialLeaderId && it != isolatedFollower }
                transport.blockDirection(isolatedFollower, initialLeaderId)
                transport.blockDirection(initialLeaderId, isolatedFollower)
                transport.blockDirection(thirdNode, isolatedFollower)
                delay(700L)

                // Pre-Vote prevents isolatedFollower from inflating currentTerm!
                assertEquals(
                    stabilizedTerm,
                    nodes.getValue(isolatedFollower).kraftController.currentStatus().currentTerm,
                )

                // Heal follower, then asymmetrically partition the active leader (leader cannot receive majority RaftAppend acks)
                transport.healAll()
                transport.blockDirection(thirdNode, initialLeaderId)
                transport.blockDirection(isolatedFollower, initialLeaderId)

                // Leader steps down via CheckQuorum while majority elects a new leader
                awaitCondition(timeoutMs = 5_000L) {
                    val oldLeaderRole = nodes.getValue(initialLeaderId).kraftController.currentStatus().role
                    val majorityLeaders = listOf(isolatedFollower, thirdNode).filter {
                        nodes.getValue(it).kraftController.currentStatus().role == RaftRole.LEADER
                    }
                    if (oldLeaderRole == RaftRole.FOLLOWER && majorityLeaders.size == 1) majorityLeaders.single() else null
                }

                // Heal asymmetric partition and produce more acks=all records under random transient RaftAppend drops
                transport.healAll()
                awaitCondition(timeoutMs = 5_000L) {
                    val activeLeader = nodes.values.singleOrNull { it.kraftController.currentStatus().role == RaftRole.LEADER }
                        ?: return@awaitCondition null
                    val lid = activeLeader.config.nodeId
                    val converged = nodes.values.all {
                        it.kraftController.currentLeaderId() == lid &&
                            it.metadata.currentSnapshot().liveBrokers().size == 3
                    }
                    if (converged) lid else null
                }
                transport.dropApiKey(ApiKey.RAFT_APPEND, probability = 0.05)

                for (i in 15 until 35) {
                    val meta = producer.send(ProducerRecord("chaos-acks-topic", i % 3, "post-$i", "v-$i")).get(10, TimeUnit.SECONDS)
                    checker.recordAcksAllWrite("chaos-acks-topic", meta.partition(), meta.offset(), "post-$i", "v-$i")
                }
                transport.clearDrops()
            } finally {
                producer.close()
            }

            checker.stopSampling()
            val report = checker.auditFinalInvariants(
                scenario = "S1-AsymmetricPartition",
                bootstrapServers = bootstrap,
            )
            println(report.format())
            assertTrue(report.violations.isEmpty(), "Expected 0 invariant violations:\n${report.format()}")
            assertTrue(report.totalRpcDropped > 0L)
            assertEquals(35, report.acksAllVerifiedCount)
        } finally {
            checker.stopSampling()
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    @Test
    fun `chaos scenario 2 - crash between PREPARE_COMMIT and COMPLETE_COMMIT recovers cleanly with zero READ_COMMITTED leakage or duplication`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val transport = FaultInjectingRpcTransport(seed = FIXED_SEED + 1L)
        val nodes = ConcurrentHashMap<Int, BrokerRuntime>()
        val nodePorts = LinkedHashMap<Int, Int>()

        val checker = ClusterInvariantChecker(
            nodesProvider = { nodes.toMap() },
            watchedTopics = setOf("chaos-eos-out"),
            transport = transport,
        )

        try {
            bootThreeNodeCluster(tempDir.resolve("s2"), transport, nodes, nodePorts)
            awaitQuorumConverged(nodes)
            val bootstrap = nodePorts.values.joinToString(",") { "127.0.0.1:$it" }

            AdminClient.create(Properties().apply { put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap) }).use { admin ->
                admin.createTopics(listOf(NewTopic("chaos-eos-out", 3, 3.toShort()))).all().get(10, TimeUnit.SECONDS)
            }
            val txnTopic = assertNotNull(nodes.getValue(0).transactionCoordinator.ensureTransactionStateTopicExists())
            awaitTopicsReady(nodes, setOf("chaos-eos-out", TransactionCoordinator.TRANSACTION_STATE_TOPIC.value))

            val outMeta = assertNotNull(nodes.getValue(0).metadata.getTopic(TopicName("chaos-eos-out")))
            val targetOutPart = outMeta.partitions.first()
            val dataLeader = targetOutPart.leaderId
            val outPartIdx = targetOutPart.partitionId.value

            // Pick a transactionalId whose TransactionCoordinator is on a broker != dataLeader so WriteTxnMarkers goes over RPC!
            val txnId = (0 until 100).map { "chaos-prepare-txn-$it" }.first { id ->
                val p = TransactionCoordinator.partitionForTransactionalId(TransactionalId(id), txnTopic.partitions.size)
                val leader = txnTopic.findPartition(p)?.leaderId ?: -1
                leader >= 0 && leader != dataLeader
            }
            val tcPartition = TransactionCoordinator.partitionForTransactionalId(TransactionalId(txnId), txnTopic.partitions.size)
            val tcLeader = assertNotNull(txnTopic.findPartition(tcPartition)).leaderId
            assertNotEquals(dataLeader, tcLeader)

            checker.startSampling(this, intervalMs = 20L)

            val txnProducer = KafkaProducer<String, String>(
                Properties().apply {
                    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, txnId)
                    put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
                    put(ProducerConfig.ACKS_CONFIG, "all")
                    put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 25_000)
                    put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 30_000)
                },
            )

            try {
                txnProducer.initTransactions()

                // First produce an aborted transaction to exercise READ_COMMITTED filtering
                txnProducer.beginTransaction()
                txnProducer.send(ProducerRecord("chaos-eos-out", outPartIdx, "aborted-k1", "poison-1")).get(10, TimeUnit.SECONDS)
                checker.recordAbortedKey("aborted-k1")
                txnProducer.abortTransaction()

                // Second transaction: intercept WriteTxnMarkers leaving tcLeader (right after PREPARE_COMMIT is replicated acks=-1!),
                // drop WriteTxnMarkers, and abruptly kill tcLeader BEFORE COMPLETE_COMMIT can be written!
                val markerIntercepted = CompletableDeferred<Unit>()
                val crashTcLeader = AtomicBoolean(true)
                transport.onApiKeyIntercept(
                    apiKey = ApiKey.WRITE_TXN_MARKERS,
                    predicate = { fromNodeId, _ -> fromNodeId == tcLeader && crashTcLeader.get() },
                    action = { _, _ ->
                        markerIntercepted.complete(Unit)
                        true // drop WriteTxnMarkers from dying coordinator!
                    },
                )

                txnProducer.beginTransaction()
                for (i in 0 until 5) {
                    val key = "prepare-k-$i"
                    val valStr = "prepare-v-$i"
                    val meta = txnProducer.send(ProducerRecord("chaos-eos-out", outPartIdx, key, valStr)).get(10, TimeUnit.SECONDS)
                    checker.recordAcksAllWrite("chaos-eos-out", meta.partition(), meta.offset(), key, valStr)
                    checker.recordCommittedExpectation(key, valStr)
                }

                val commitFuture = async(Dispatchers.IO) {
                    txnProducer.commitTransaction()
                }

                // Wait until tcLeader has persisted PREPARE_COMMIT and attempted WriteTxnMarkers, then kill tcLeader!
                withTimeout(10_000L) { markerIntercepted.await() }
                val killedTc = assertNotNull(nodes.remove(tcLeader))
                transport.unregisterEndpoint(killedTc.boundPort)
                killedTc.shutdown()
                crashTcLeader.set(false)
                transport.clearDrops()

                // Wait for surviving brokers to elect new leader for __transaction_state-<tcPartition>,
                // recover PREPARE_COMMIT, write markers with higher coordinator_epoch, and complete COMPLETE_COMMIT!
                awaitCondition(timeoutMs = 10_000L) {
                    val surviving = nodes.values.toList()
                    val newMeta = surviving.firstOrNull()?.metadata
                        ?.getTopic(TransactionCoordinator.TRANSACTION_STATE_TOPIC)
                        ?.findPartition(tcPartition)
                    if (newMeta != null && newMeta.leaderId != tcLeader && newMeta.leaderEpoch >= 1) newMeta else null
                }

                // commitTransaction() on producer retries EndTxn transparently onto the new TC leader and succeeds!
                withTimeout(15_000L) {
                    while (!commitFuture.isCompleted) {
                        delay(50L)
                    }
                    commitFuture.await()
                }
            } finally {
                runCatching { txnProducer.close(Duration.ofSeconds(1)) }
            }

            val survivingBootstrap = nodes.keys.joinToString(",") { "127.0.0.1:${nodePorts.getValue(it)}" }
            checker.stopSampling()
            val report = checker.auditFinalInvariants(
                scenario = "S2-CrashBetweenPrepareAndCompleteCommit",
                bootstrapServers = survivingBootstrap,
                readCommittedTopics = setOf("chaos-eos-out"),
            )
            println(report.format())
            assertTrue(report.violations.isEmpty(), "Expected 0 invariant violations:\n${report.format()}")
            assertEquals(5, report.readCommittedVerifiedCount)
        } finally {
            checker.stopSampling()
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    @Test
    fun `chaos scenario 3 - failover during TxnOffsetCommit completes consume-transform-produce with zero offset loss or duplication`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val transport = FaultInjectingRpcTransport(seed = FIXED_SEED + 2L)
        val nodes = ConcurrentHashMap<Int, BrokerRuntime>()
        val nodePorts = LinkedHashMap<Int, Int>()

        val checker = ClusterInvariantChecker(
            nodesProvider = { nodes.toMap() },
            watchedTopics = setOf("chaos-ctp-out"),
            transport = transport,
        )

        try {
            bootThreeNodeCluster(tempDir.resolve("s3"), transport, nodes, nodePorts)
            awaitQuorumConverged(nodes)
            val bootstrap = nodePorts.values.joinToString(",") { "127.0.0.1:$it" }

            AdminClient.create(Properties().apply { put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap) }).use { admin ->
                admin.createTopics(
                    listOf(
                        NewTopic("chaos-ctp-in", 1, 3.toShort()),
                        NewTopic("chaos-ctp-out", 3, 3.toShort()),
                    ),
                ).all().get(10, TimeUnit.SECONDS)
            }
            val offsetsTopic = assertNotNull(nodes.getValue(0).groupCoordinator.ensureOffsetsTopicExists())
            val txnTopic = assertNotNull(nodes.getValue(0).transactionCoordinator.ensureTransactionStateTopicExists())
            awaitTopicsReady(
                nodes,
                setOf(
                    "chaos-ctp-in",
                    "chaos-ctp-out",
                    GroupCoordinator.CONSUMER_OFFSETS_TOPIC.value,
                    TransactionCoordinator.TRANSACTION_STATE_TOPIC.value,
                ),
            )

            // Pin TC, GC, and output partition on 3 distinct brokers so killing GC leaves TC alive!
            val outPart = assertNotNull(nodes.getValue(0).metadata.getTopic(TopicName("chaos-ctp-out"))).partitions.first()
            val dataLeader = outPart.leaderId
            val outPartIdx = outPart.partitionId.value

            val txnId = (0 until 100).map { "chaos-ctp-txn-$it" }.first { id ->
                val p = TransactionCoordinator.partitionForTransactionalId(TransactionalId(id), txnTopic.partitions.size)
                val leader = txnTopic.findPartition(p)?.leaderId ?: -1
                leader >= 0 && leader != dataLeader
            }
            val tcLeader = assertNotNull(
                txnTopic.findPartition(
                    TransactionCoordinator.partitionForTransactionalId(TransactionalId(txnId), txnTopic.partitions.size),
                ),
            ).leaderId

            val groupId = (0 until 100).map { "chaos-ctp-cg-$it" }.first { gid ->
                val p = GroupCoordinator.partitionForGroup(GroupId(gid), offsetsTopic.partitions.size)
                val leader = offsetsTopic.findPartition(p)?.leaderId ?: -1
                leader >= 0 && leader != dataLeader && leader != tcLeader
            }
            val gcPartition = GroupCoordinator.partitionForGroup(GroupId(groupId), offsetsTopic.partitions.size)
            val gcLeader = assertNotNull(offsetsTopic.findPartition(gcPartition)).leaderId

            assertEquals(3, setOf(tcLeader, gcLeader, dataLeader).size)

            checker.startSampling(this, intervalMs = 20L)

            // Seed 6 input records
            KafkaProducer<String, String>(
                Properties().apply {
                    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.ACKS_CONFIG, "all")
                },
            ).use { rawProd ->
                for (i in 0 until 6) {
                    rawProd.send(ProducerRecord("chaos-ctp-in", 0, "in-$i", "v-$i")).get(10, TimeUnit.SECONDS)
                }
            }

            val txnProducer = KafkaProducer<String, String>(
                Properties().apply {
                    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, txnId)
                    put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
                    put(ProducerConfig.ACKS_CONFIG, "all")
                    put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 25_000)
                    put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 30_000)
                },
            )
            val consumer = KafkaConsumer<String, String>(
                Properties().apply {
                    put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
                    put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
                    put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")
                    put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed")
                },
            )

            try {
                txnProducer.initTransactions()
                subscribeWithInitialZeroSeek(consumer, "chaos-ctp-in")
                val inputBatch = ArrayList<org.apache.kafka.clients.consumer.ConsumerRecord<String, String>>(6)
                withTimeout(12_000L) {
                    while (inputBatch.size < 6) {
                        consumer.poll(Duration.ofMillis(100)).forEach { inputBatch.add(it) }
                    }
                }

                txnProducer.beginTransaction()
                for (rec in inputBatch) {
                    val outKey = "ctp-${rec.key()}"
                    val outVal = "ok-${rec.value()}"
                    val meta = txnProducer.send(ProducerRecord("chaos-ctp-out", outPartIdx, outKey, outVal)).get(10, TimeUnit.SECONDS)
                    checker.recordAcksAllWrite("chaos-ctp-out", meta.partition(), meta.offset(), outKey, outVal)
                    checker.recordCommittedExpectation(outKey, outVal)
                }

                val offsetsToCommit = mapOf(
                    TopicPartition("chaos-ctp-in", 0) to OffsetAndMetadata(inputBatch.last().offset() + 1L),
                )

                // Launch sendOffsetsToTransaction (AddOffsetsToTxn + TxnOffsetCommit) and kill gcLeader mid-flight!
                val groupMeta = consumer.groupMetadata()
                val killerJob = launch(Dispatchers.Default) {
                    awaitCondition(timeoutMs = 5_000L, pollMs = 2L) {
                        val gcNode = nodes[gcLeader] ?: return@awaitCondition Unit
                        val txnCommits = gcNode.metrics.snapshot().redByApi[ApiKey.TXN_OFFSET_COMMIT]?.requests ?: 0L
                        val addOffsets = nodes[tcLeader]?.metrics?.snapshot()?.redByApi?.get(ApiKey.ADD_OFFSETS_TO_TXN)?.requests ?: 0L
                        if (txnCommits >= 1L || addOffsets >= 1L) Unit else null
                    }
                    val killedGc = nodes.remove(gcLeader)
                    if (killedGc != null) {
                        transport.unregisterEndpoint(killedGc.boundPort)
                        killedGc.shutdown()
                    }
                }

                withTimeout(30_000L) {
                    withContext(Dispatchers.IO) {
                        txnProducer.sendOffsetsToTransaction(offsetsToCommit, groupMeta)
                        killerJob.join()
                        txnProducer.commitTransaction()
                    }
                }
            } finally {
                runCatching { consumer.close(Duration.ofMillis(200)) }
                runCatching { txnProducer.close(Duration.ofSeconds(1)) }
            }

            // Verify surviving cluster has committed offset == 6 and READ_COMMITTED output has all 6 records
            val survivingBootstrap = nodes.keys.joinToString(",") { "127.0.0.1:${nodePorts.getValue(it)}" }
            KafkaConsumer<String, String>(
                Properties().apply {
                    put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, survivingBootstrap)
                    put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
                    put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
                    put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")
                },
            ).use { verifierConsumer ->
                val committed = verifierConsumer.committed(setOf(TopicPartition("chaos-ctp-in", 0)))
                assertEquals(6L, committed[TopicPartition("chaos-ctp-in", 0)]?.offset())
            }

            checker.stopSampling()
            val report = checker.auditFinalInvariants(
                scenario = "S3-FailoverDuringTxnOffsetCommit",
                bootstrapServers = survivingBootstrap,
                readCommittedTopics = setOf("chaos-ctp-out"),
            )
            println(report.format())
            assertTrue(report.violations.isEmpty(), "Expected 0 invariant violations:\n${report.format()}")
            assertEquals(6, report.readCommittedVerifiedCount)
        } finally {
            checker.stopSampling()
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    @Test
    fun `chaos scenario 4 - random torn writes with follower restart auto-truncates corrupt tail rejoins ISR and loses zero acks-all records`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val transport = FaultInjectingRpcTransport(seed = FIXED_SEED + 3L)
        val rng = Random(FIXED_SEED + 4L)
        val nodes = ConcurrentHashMap<Int, BrokerRuntime>()
        val nodePorts = LinkedHashMap<Int, Int>()
        val clusterDir = tempDir.resolve("s4")

        val checker = ClusterInvariantChecker(
            nodesProvider = { nodes.toMap() },
            watchedTopics = setOf("chaos-torn-topic"),
            transport = transport,
        )

        try {
            bootThreeNodeCluster(clusterDir, transport, nodes, nodePorts)
            awaitQuorumConverged(nodes)
            val bootstrap = nodePorts.values.joinToString(",") { "127.0.0.1:$it" }

            AdminClient.create(Properties().apply { put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap) }).use { admin ->
                admin.createTopics(listOf(NewTopic("chaos-torn-topic", 1, 3.toShort()))).all().get(10, TimeUnit.SECONDS)
            }
            awaitTopicsReady(nodes, setOf("chaos-torn-topic"))

            checker.startSampling(this, intervalMs = 20L)

            val producer = KafkaProducer<String, String>(
                Properties().apply {
                    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.ACKS_CONFIG, "all")
                    put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
                },
            )

            try {
                // Phase A: produce committed baseline records
                for (i in 0 until 20) {
                    val meta = producer.send(ProducerRecord("chaos-torn-topic", 0, "base-$i", "v-$i")).get(10, TimeUnit.SECONDS)
                    checker.recordAcksAllWrite("chaos-torn-topic", meta.partition(), meta.offset(), "base-$i", "v-$i")
                }

                // Wait for all 3 replicas to sync baseline
                val topicMeta = assertNotNull(nodes.getValue(0).metadata.getTopic(TopicName("chaos-torn-topic")))
                val leaderId = topicMeta.findPartition(PartitionId(0))!!.leaderId
                val victimId = (0..2).first { it != leaderId }

                awaitCondition(timeoutMs = 5_000L) {
                    val leo = nodes.getValue(victimId).logStore.nextOffset(TopicName("chaos-torn-topic"), PartitionId(0)).value
                    if (leo >= 20L) leo else null
                }

                // Phase B: stop victim follower and append random partial/corrupt torn-write tail bytes
                val victimNode = assertNotNull(nodes.remove(victimId))
                transport.unregisterEndpoint(victimNode.boundPort)
                victimNode.shutdown()

                val victimLogFile = clusterDir.resolve("node-$victimId")
                    .resolve("chaos-torn-topic-0")
                    .resolve("00000000000000000000.log")
                assertTrue(Files.exists(victimLogFile))
                val tornLen = 17 + rng.nextInt(45) // deterministic partial frame / corrupt CRC tail
                val tornBytes = ByteArray(tornLen).also { rng.nextBytes(it) }
                Files.write(victimLogFile, tornBytes, StandardOpenOption.APPEND)

                // Phase C: produce more acks=all records while victim is down (quorum of 2/3 remains healthy)
                for (i in 20 until 30) {
                    val meta = producer.send(ProducerRecord("chaos-torn-topic", 0, "mid-$i", "v-$i")).get(10, TimeUnit.SECONDS)
                    checker.recordAcksAllWrite("chaos-torn-topic", meta.partition(), meta.offset(), "mid-$i", "v-$i")
                }

                // Phase D: restart victim broker on its existing data dir & port; must auto-truncate torn tail and rejoin ISR
                val restarted = BrokerRuntime.bootstrap(
                    args = arrayOf(
                        "--node-id=$victimId",
                        "--host=127.0.0.1",
                        "--port=${nodePorts.getValue(victimId)}",
                        "--log-dir=${clusterDir.resolve("node-$victimId")}",
                        "--flush-mode=immediate",
                        "--offsets-topic-num-partitions=6",
                        "--offsets-topic-replication-factor=3",
                        "--transaction-state-log-num-partitions=6",
                        "--transaction-state-log-replication-factor=3",
                        "--log-cleanup-interval-ms=0",
                        "--metrics-interval-ms=0",
                    ),
                    env = emptyMap(),
                    electionTimeoutRangeMs = 160L..250L,
                    heartbeatIntervalMs = 35L,
                    brokerHeartbeatIntervalMs = 50L,
                    brokerSessionTimeoutMs = 450L,
                    replicaLagTimeMaxMs = 350L,
                    rpcInterceptor = transport,
                )
                restarted.start()
                nodes[victimId] = restarted
                transport.registerEndpoint(victimId, restarted.boundPort)
                val voters = nodePorts.entries.map { (id, port) ->
                    QuorumVoter(nodeId = id, host = "127.0.0.1", port = port)
                }
                restarted.joinQuorum(voters)

                assertTrue(
                    restarted.metrics.snapshot().truncatedTornBatches >= 1L,
                    "Expected restarted follower to auto-truncate the injected torn batch tail",
                )

                // Wait for victim to rejoin ISR and catch up
                awaitCondition(timeoutMs = 8_000L) {
                    val part = nodes.getValue(leaderId).metadata.getTopic(TopicName("chaos-torn-topic"))
                        ?.findPartition(PartitionId(0))
                    val victimLeo = restarted.logStore.nextOffset(TopicName("chaos-torn-topic"), PartitionId(0)).value
                    if (part != null && victimId in part.isr && part.isr.size == 3 && victimLeo >= 30L) part else null
                }

                // Produce final batch across recovered 3-node ISR
                for (i in 30 until 35) {
                    val meta = producer.send(ProducerRecord("chaos-torn-topic", 0, "post-$i", "v-$i")).get(10, TimeUnit.SECONDS)
                    checker.recordAcksAllWrite("chaos-torn-topic", meta.partition(), meta.offset(), "post-$i", "v-$i")
                }
            } finally {
                producer.close()
            }

            checker.stopSampling()
            val report = checker.auditFinalInvariants(
                scenario = "S4-RandomTornWritesWithRestart",
                bootstrapServers = bootstrap,
            )
            println(report.format())
            assertTrue(report.violations.isEmpty(), "Expected 0 invariant violations:\n${report.format()}")
            assertEquals(35, report.acksAllVerifiedCount)
        } finally {
            checker.stopSampling()
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    @Test
    fun `chaos scenario 5 - SASL SCRAM broker trips DiskSpaceMonitor without breaking reads or control plane`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val usageRef = AtomicReference(DiskUsageSnapshot(totalBytes = 1000L, usableBytes = 500L))
        val rt = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--node-id=0",
                "--host=127.0.0.1",
                "--port=0",
                "--log-dir=${tempDir.resolve("s5-disk-sasl")}",
                "--security-protocol=SASL_PLAINTEXT",
                "--sasl-enabled-mechanisms=SCRAM-SHA-256",
                "--sasl-users=ops=ops-secret",
                "--disk-circuit-breaker-pct=90.0",
                "--offsets-topic-num-partitions=1",
                "--offsets-topic-replication-factor=1",
                "--log-cleanup-interval-ms=0",
                "--metrics-interval-ms=0",
            ),
            env = emptyMap(),
            diskUsageProvider = { usageRef.get() },
        )
        rt.start()
        try {
            val bootstrap = "127.0.0.1:${rt.boundPort}"
            val saslProps = Properties().apply {
                put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                put("security.protocol", "SASL_PLAINTEXT")
                put(SaslConfigs.SASL_MECHANISM, "SCRAM-SHA-256")
                put(
                    SaslConfigs.SASL_JAAS_CONFIG,
                    "org.apache.kafka.common.security.scram.ScramLoginModule required username=\"ops\" password=\"ops-secret\";",
                )
            }

            AdminClient.create(saslProps).use { admin ->
                admin.createTopics(listOf(NewTopic("s5-topic", 1, 1.toShort()))).all().get(10, TimeUnit.SECONDS)
            }

            val producer = KafkaProducer<String, String>(
                Properties().apply {
                    putAll(saslProps)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.RETRIES_CONFIG, 0)
                },
            )
            try {
                val ok = producer.send(ProducerRecord("s5-topic", 0, "k0", "v0")).get(10, TimeUnit.SECONDS)
                assertEquals(0L, ok.offset())

                // Trip disk circuit breaker at 95% usage
                usageRef.set(DiskUsageSnapshot(totalBytes = 1000L, usableBytes = 50L))
                rt.diskSpaceMonitor.refreshNow()

                val ex = assertFailsWith<ExecutionException> {
                    producer.send(ProducerRecord("s5-topic", 0, "k1", "blocked")).get(10, TimeUnit.SECONDS)
                }
                assertTrue(ex.cause is KafkaStorageException, "Expected KafkaStorageException, got ${ex.cause}")

                // Reads & offset commits keep working under circuit breaker
                KafkaConsumer<String, String>(
                    Properties().apply {
                        putAll(saslProps)
                        put(ConsumerConfig.GROUP_ID_CONFIG, "s5-cg")
                        put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                        put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                        put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
                    },
                ).use { consumer ->
                    val tp = TopicPartition("s5-topic", 0)
                    consumer.assign(listOf(tp))
                    consumer.seek(tp, 0L)
                    val recs = consumer.poll(Duration.ofSeconds(3))
                    assertEquals(1, recs.count())
                    assertEquals("v0", recs.first().value())
                    consumer.commitSync(mapOf(tp to OffsetAndMetadata(1L)))
                }

                // Recover disk pressure and verify writes resume
                usageRef.set(DiskUsageSnapshot(totalBytes = 1000L, usableBytes = 400L))
                rt.diskSpaceMonitor.refreshNow()
                val recovered = producer.send(ProducerRecord("s5-topic", 0, "k2", "ok-after-heal")).get(10, TimeUnit.SECONDS)
                assertEquals(1L, recovered.offset())
                assertTrue(rt.metrics.snapshot().use.diskCircuitBreakerRejections >= 1L)
            } finally {
                producer.close()
            }
        } finally {
            rt.shutdown()
        }
    }

    private suspend fun bootThreeNodeCluster(
        dir: Path,
        transport: FaultInjectingRpcTransport,
        nodes: ConcurrentHashMap<Int, BrokerRuntime>,
        nodePorts: MutableMap<Int, Int>,
    ) {
        for (nodeId in 0..2) {
            val rt = BrokerRuntime.bootstrap(
                args = arrayOf(
                    "--node-id=$nodeId",
                    "--host=127.0.0.1",
                    "--port=0",
                    "--log-dir=${dir.resolve("node-$nodeId")}",
                    "--flush-mode=immediate",
                    "--offsets-topic-num-partitions=6",
                    "--offsets-topic-replication-factor=3",
                    "--transaction-state-log-num-partitions=6",
                    "--transaction-state-log-replication-factor=3",
                    "--log-cleanup-interval-ms=0",
                    "--metrics-interval-ms=0",
                ),
                env = emptyMap(),
                electionTimeoutRangeMs = 160L..250L,
                heartbeatIntervalMs = 35L,
                brokerHeartbeatIntervalMs = 50L,
                brokerSessionTimeoutMs = 450L,
                replicaLagTimeMaxMs = 350L,
                rpcInterceptor = transport,
            )
            rt.start()
            nodes[nodeId] = rt
            nodePorts[nodeId] = rt.boundPort
            transport.registerEndpoint(nodeId, rt.boundPort)
        }

        val voters = nodes.entries.map { (id, rt) ->
            QuorumVoter(nodeId = id, host = "127.0.0.1", port = rt.boundPort)
        }
        nodes.values.forEach { it.joinQuorum(voters) }
    }

    private suspend fun awaitQuorumConverged(nodes: Map<Int, BrokerRuntime>): Int =
        awaitCondition(timeoutMs = 8_000L) {
            val leader = nodes.values.singleOrNull { it.kraftController.currentStatus().role == RaftRole.LEADER }
                ?: return@awaitCondition null
            val lid = leader.config.nodeId
            val allLive = nodes.values.all {
                it.kraftController.currentLeaderId() == lid &&
                    it.metadata.currentSnapshot().liveBrokers().size == 3
            }
            if (allLive) lid else null
        }

    private suspend fun awaitTopicsReady(nodes: Map<Int, BrokerRuntime>, topicNames: Set<String>) {
        awaitCondition(timeoutMs = 6_000L) {
            val ready = nodes.values.all { rt ->
                topicNames.all { name ->
                    val t = rt.metadata.getTopic(TopicName(name))
                    t != null && t.partitions.all { it.isr.size == 3 }
                }
            }
            if (ready) Unit else null
        }
    }

    private fun subscribeWithInitialZeroSeek(consumer: KafkaConsumer<String, String>, topicName: String) {
        consumer.subscribe(
            listOf(topicName),
            object : ConsumerRebalanceListener {
                override fun onPartitionsRevoked(partitions: MutableCollection<TopicPartition>) = Unit
                override fun onPartitionsAssigned(partitions: MutableCollection<TopicPartition>) {
                    if (partitions.isEmpty()) return
                    val committedMap = consumer.committed(partitions.toSet())
                    for (tp in partitions) {
                        if (committedMap[tp] == null) {
                            consumer.seek(tp, 0L)
                        }
                    }
                }
            },
        )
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

    companion object {
        private const val FIXED_SEED: Long = FaultInjectingRpcTransport.DEFAULT_SEED
    }
}
