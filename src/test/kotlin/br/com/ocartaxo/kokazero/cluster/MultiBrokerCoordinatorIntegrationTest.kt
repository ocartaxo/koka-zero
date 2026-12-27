package br.com.ocartaxo.kokazero.cluster

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.config.QuorumVoter
import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.raft.RaftRole
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Duration
import java.util.Properties
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class MultiBrokerCoordinatorIntegrationTest {

    @Test
    fun `kafka-clients commits offsets on 3-node cluster survives immediate __consumer_offsets leader kill and resumes with zero offset loss`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val nodes = LinkedHashMap<Int, BrokerRuntime>()
        val nodePorts = LinkedHashMap<Int, Int>()

        try {
            for (nodeId in 0..2) {
                val rt = BrokerRuntime.bootstrap(
                    args = arrayOf(
                        "--node-id=$nodeId",
                        "--host=127.0.0.1",
                        "--port=0",
                        "--log-dir=${tempDir.resolve("cg-node-$nodeId")}",
                        "--flush-mode=immediate",
                        "--offsets-topic-num-partitions=6",
                        "--offsets-topic-replication-factor=3",
                        "--log-cleanup-interval-ms=0",
                        "--metrics-interval-ms=0",
                    ),
                    env = emptyMap(),
                    electionTimeoutRangeMs = 160L..280L,
                    heartbeatIntervalMs = 35L,
                    brokerHeartbeatIntervalMs = 50L,
                    brokerSessionTimeoutMs = 450L,
                    replicaLagTimeMaxMs = 350L,
                )
                rt.start()
                nodes[nodeId] = rt
                nodePorts[nodeId] = rt.boundPort
            }

            val voters = nodes.entries.map { (id, rt) ->
                QuorumVoter(nodeId = id, host = "127.0.0.1", port = rt.boundPort)
            }
            nodes.values.forEach { it.joinQuorum(voters) }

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

            // Lazy creation check: __consumer_offsets must NOT exist yet before any coordinator lookup
            assertNull(nodes.getValue(0).metadata.getTopic(GroupCoordinator.CONSUMER_OFFSETS_TOPIC))

            val bootstrapAll = nodePorts.values.joinToString(",") { "127.0.0.1:$it" }
            val topicName = "orders-cg"
            val groupId = "cg-failover-proof"

            AdminClient.create(Properties().apply { put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapAll) }).use { admin ->
                admin.createTopics(listOf(NewTopic(topicName, 3, 3.toShort()))).all().get(10, TimeUnit.SECONDS)
            }

            awaitCondition(timeoutMs = 5_000L) {
                val ready = nodes.values.all { rt ->
                    val t = rt.metadata.getTopic(br.com.ocartaxo.kokazero.storage.TopicName(topicName))
                    t != null && t.partitions.size == 3 && t.partitions.all { it.isr.size == 3 }
                }
                if (ready) Unit else null
            }

            KafkaProducer<String, String>(
                Properties().apply {
                    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapAll)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.ACKS_CONFIG, "all")
                    put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
                },
            ).use { producer ->
                for (i in 0 until 30) {
                    producer.send(ProducerRecord(topicName, i % 3, "k-$i", "v-$i")).get(10, TimeUnit.SECONDS)
                }
            }

            val consumer1 = createOfficialConsumer(bootstrapAll, groupId)
            val consumedBatch1 = LinkedHashMap<String, String>()
            try {
                subscribeWithSafeInitialSeek(consumer1, topicName)
                withTimeout(15_000L) {
                    while (consumedBatch1.size < 30) {
                        val records = consumer1.poll(Duration.ofMillis(100))
                        for (rec in records) {
                            consumedBatch1[rec.key()] = rec.value()
                        }
                    }
                }
                assertEquals(30, consumedBatch1.size)

                // Commit offsets synchronously with acks=-1 replication in __consumer_offsets
                consumer1.commitSync()

                // Verify __consumer_offsets was lazily created with RF=3 and identify the coordinator leader
                val offsetsTopic = awaitCondition(timeoutMs = 4_000L) {
                    val t = nodes.values.first().metadata.getTopic(GroupCoordinator.CONSUMER_OFFSETS_TOPIC)
                    if (t != null && t.partitions.all { it.isr.size == 3 }) t else null
                }
                assertEquals(6, offsetsTopic.partitions.size)
                assertTrue(offsetsTopic.partitions.all { it.replicas.size == 3 })

                val coordPartition = GroupCoordinator.partitionForGroup(GroupId(groupId), offsetsTopic.partitions.size)
                val initialCoordLeader = assertNotNull(offsetsTopic.findPartition(coordPartition)).leaderId

                // Immediately kill the leader of __consumer_offsets-<coordPartition> right after commitSync()!
                val killedRuntime = assertNotNull(nodes.remove(initialCoordLeader))
                killedRuntime.shutdown()

                // Wait for surviving 2 brokers to elect a new leader for __consumer_offsets-<coordPartition>
                val newCoordMeta = awaitCondition(timeoutMs = 8_000L) {
                    val surviving = nodes.values.toList()
                    val allUpdated = surviving.all { rt ->
                        val p = rt.metadata.getTopic(GroupCoordinator.CONSUMER_OFFSETS_TOPIC)?.findPartition(coordPartition)
                        p != null &&
                            p.leaderId != initialCoordLeader &&
                            p.leaderId in nodes.keys &&
                            p.leaderEpoch >= 1 &&
                            initialCoordLeader !in p.isr
                    }
                    if (!allUpdated) return@awaitCondition null
                    surviving.first().metadata
                        .getTopic(GroupCoordinator.CONSUMER_OFFSETS_TOPIC)
                        ?.findPartition(coordPartition)
                }
                assertNotEquals(initialCoordLeader, newCoordMeta.leaderId)
            } finally {
                runCatching { consumer1.close(Duration.ofMillis(200)) }
            }

            // Produce 15 more records across the 2 surviving brokers
            val survivingBootstrap = nodes.keys.joinToString(",") { "127.0.0.1:${nodePorts.getValue(it)}" }
            KafkaProducer<String, String>(
                Properties().apply {
                    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, survivingBootstrap)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.ACKS_CONFIG, "all")
                    put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
                },
            ).use { producer ->
                for (i in 30 until 45) {
                    producer.send(ProducerRecord(topicName, i % 3, "k-$i", "v-$i")).get(10, TimeUnit.SECONDS)
                }
            }

            // Open a new official KafkaConsumer in the same group against surviving brokers:
            // must recover exact committed offsets (total 30) and consume only the 15 new records!
            createOfficialConsumer(survivingBootstrap, groupId).use { consumer2 ->
                val expectedPartitions = (0..2).map { TopicPartition(topicName, it) }.toSet()
                val recoveredCommitted = awaitCondition(timeoutMs = 8_000L) {
                    val map = runCatching { consumer2.committed(expectedPartitions, Duration.ofSeconds(2)) }.getOrNull()
                        ?: return@awaitCondition null
                    if (map.values.all { it != null } && map.values.sumOf { it!!.offset() } == 30L) map else null
                }
                assertEquals(30L, recoveredCommitted.values.sumOf { it!!.offset() })

                subscribeWithSafeInitialSeek(consumer2, topicName)
                val consumedBatch2 = LinkedHashMap<String, String>()
                withTimeout(15_000L) {
                    while (consumedBatch2.size < 15) {
                        val records = consumer2.poll(Duration.ofMillis(100))
                        for (rec in records) {
                            assertTrue(rec.key() !in consumedBatch1, "Duplicate delivery of ${rec.key()} after coordinator failover!")
                            consumedBatch2[rec.key()] = rec.value()
                        }
                    }
                }
                delay(250L)
                val extra = consumer2.poll(Duration.ofMillis(100))
                assertTrue(extra.isEmpty, "Expected no extra records after consuming 15 post-failover messages")
                assertEquals((30 until 45).map { "k-$it" }.toSet(), consumedBatch2.keys)
            }
        } finally {
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    @Test
    fun `returns NOT_COORDINATOR on follower and COORDINATOR_LOAD_IN_PROGRESS during async partition replay`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val nodes = LinkedHashMap<Int, BrokerRuntime>()
        val nodePorts = LinkedHashMap<Int, Int>()

        try {
            for (nodeId in 0..2) {
                val rt = BrokerRuntime.bootstrap(
                    args = arrayOf(
                        "--node-id=$nodeId",
                        "--host=127.0.0.1",
                        "--port=0",
                        "--log-dir=${tempDir.resolve("err-node-$nodeId")}",
                        "--flush-mode=immediate",
                        "--offsets-topic-num-partitions=3",
                        "--offsets-topic-replication-factor=3",
                        "--log-cleanup-interval-ms=0",
                        "--metrics-interval-ms=0",
                    ),
                    env = emptyMap(),
                    electionTimeoutRangeMs = 160L..280L,
                    heartbeatIntervalMs = 35L,
                    brokerHeartbeatIntervalMs = 50L,
                    brokerSessionTimeoutMs = 450L,
                    replicaLagTimeMaxMs = 350L,
                )
                rt.start()
                nodes[nodeId] = rt
                nodePorts[nodeId] = rt.boundPort
            }

            val voters = nodes.entries.map { (id, rt) ->
                QuorumVoter(nodeId = id, host = "127.0.0.1", port = rt.boundPort)
            }
            nodes.values.forEach { it.joinQuorum(voters) }

            awaitCondition(timeoutMs = 8_000L) {
                val leader = nodes.values.singleOrNull { it.kraftController.currentStatus().role == RaftRole.LEADER }
                    ?: return@awaitCondition null
                val lid = leader.config.nodeId
                val ready = nodes.values.all {
                    it.kraftController.currentLeaderId() == lid &&
                        it.metadata.currentSnapshot().liveBrokers().size == 3
                }
                if (ready) lid else null
            }

            val groupName = "probe-errors-group"
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                val anyPort = nodePorts.getValue(0)
                val coordNodeId = aSocket(selector).tcp().connect("127.0.0.1", anyPort).use { sock ->
                    val input = sock.openReadChannel()
                    val output = sock.openWriteChannel(autoFlush = true)
                    sendFindCoordinator(input, output, correlationId = 1, key = groupName, keyType = 0)
                }
                assertTrue(coordNodeId in 0..2)

                val offsetsTopic = awaitCondition(timeoutMs = 4_000L) {
                    val t = nodes.getValue(0).metadata.getTopic(GroupCoordinator.CONSUMER_OFFSETS_TOPIC)
                    if (t != null && t.partitions.all { it.isr.size == 3 }) t else null
                }
                val partId = GroupCoordinator.partitionForGroup(GroupId(groupName), offsetsTopic.partitions.size)
                val partMeta = assertNotNull(offsetsTopic.findPartition(partId))
                assertEquals(partMeta.leaderId, coordNodeId)

                val followerId = (0..2).first { it != coordNodeId }
                // 1. OffsetFetch sent to follower must return NOT_COORDINATOR (16)
                aSocket(selector).tcp().connect("127.0.0.1", nodePorts.getValue(followerId)).use { folSock ->
                    val input = folSock.openReadChannel()
                    val output = folSock.openWriteChannel(autoFlush = true)
                    val fetchErr = sendOffsetFetch(input, output, correlationId = 2, groupId = groupName)
                    assertEquals(ErrorCode.NOT_COORDINATOR.code, fetchErr)
                }

                // 2. Configure artificial load delay on surviving nodes to deterministically observe COORDINATOR_LOAD_IN_PROGRESS (14)
                nodes.values.filter { it.config.nodeId != coordNodeId }.forEach {
                    it.groupCoordinator.partitionLoadDelayMs = 450L
                }
                val killed = assertNotNull(nodes.remove(coordNodeId))
                killed.shutdown()

                // Wait until metadata promotes a surviving node to new leader of partId while still in LOADING state
                val newLeaderId = awaitCondition(timeoutMs = 6_000L) {
                    val promoted = nodes.values.firstOrNull { rt ->
                        val p = rt.metadata.getTopic(GroupCoordinator.CONSUMER_OFFSETS_TOPIC)?.findPartition(partId)
                        p != null && p.leaderId == rt.config.nodeId && p.leaderEpoch >= 1
                    }
                    promoted?.config?.nodeId
                }

                aSocket(selector).tcp().connect("127.0.0.1", nodePorts.getValue(newLeaderId)).use { newSock ->
                    val input = newSock.openReadChannel()
                    val output = newSock.openWriteChannel(autoFlush = true)
                    val loadingErr = sendOffsetFetch(input, output, correlationId = 3, groupId = groupName)
                    assertEquals(ErrorCode.COORDINATOR_LOAD_IN_PROGRESS.code, loadingErr)

                    // Once async replay finishes, OffsetFetch returns NONE (0)
                    awaitCondition(timeoutMs = 4_000L) {
                        val errAfter = sendOffsetFetch(input, output, correlationId = 4, groupId = groupName)
                        if (errAfter == ErrorCode.NONE.code) Unit else null
                    }
                }
            }
        } finally {
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    private fun createOfficialConsumer(bootstrap: String, groupId: String): KafkaConsumer<String, String> =
        KafkaConsumer(
            Properties().apply {
                put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
                put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
                put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")
                put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "6000")
                put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "500")
            },
        )

    private fun subscribeWithSafeInitialSeek(consumer: KafkaConsumer<String, String>, topicName: String) {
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

    private suspend fun sendFindCoordinator(
        input: io.ktor.utils.io.ByteReadChannel,
        output: io.ktor.utils.io.ByteWriteChannel,
        correlationId: Int,
        key: String,
        keyType: Byte,
    ): Int {
        val frame = BinaryWriter().apply {
            writeSizePrefixed {
                RequestHeader(ApiKey.FIND_COORDINATOR.code, 4, CorrelationId(correlationId), "cg-probe").writeV2(this)
                writeInt8(keyType)
                writeCompactArray(listOf(key)) { writeCompactString(it) }
                writeEmptyTagBuffer()
            }
        }.toByteArray()
        output.writeFully(frame, 0, frame.size)
        val lenBuf = ByteArray(4)
        input.readFully(lenBuf, 0, 4)
        val respBuf = ByteArray(BinaryReader(lenBuf).readInt32())
        input.readFully(respBuf, 0, respBuf.size)
        val r = BinaryReader(respBuf)
        ResponseHeader.readV1(r)
        r.readInt32() // throttle
        val entry = r.readCompactArray {
            readCompactString()
            val nodeId = readInt32()
            readCompactString()
            readInt32()
            val err = readInt16()
            readCompactNullableString()
            skipTagBuffer()
            err to nodeId
        }.single()
        r.skipTagBuffer()
        assertEquals(ErrorCode.NONE.code, entry.first)
        return entry.second
    }

    private suspend fun sendOffsetFetch(
        input: io.ktor.utils.io.ByteReadChannel,
        output: io.ktor.utils.io.ByteWriteChannel,
        correlationId: Int,
        groupId: String,
    ): Short {
        val frame = BinaryWriter().apply {
            writeSizePrefixed {
                RequestHeader(ApiKey.OFFSET_FETCH.code, 8, CorrelationId(correlationId), "cg-probe").writeV2(this)
                writeCompactArray(listOf(groupId)) { gid ->
                    writeCompactString(gid)
                    writeCompactNullableArray(null as List<Unit>?) {}
                    writeEmptyTagBuffer()
                }
                writeBoolean(false)
                writeEmptyTagBuffer()
            }
        }.toByteArray()
        output.writeFully(frame, 0, frame.size)
        val lenBuf = ByteArray(4)
        input.readFully(lenBuf, 0, 4)
        val respBuf = ByteArray(BinaryReader(lenBuf).readInt32())
        input.readFully(respBuf, 0, respBuf.size)
        val r = BinaryReader(respBuf)
        ResponseHeader.readV1(r)
        r.readInt32() // throttle
        val err = r.readCompactArray {
            readCompactString()
            readCompactArray {
                readCompactString()
                readCompactArray {
                    readInt32(); readInt64(); readInt32(); readCompactNullableString(); readInt16(); skipTagBuffer()
                }
                skipTagBuffer()
            }
            val gErr = readInt16()
            skipTagBuffer()
            gErr
        }.single()
        r.skipTagBuffer()
        return err
    }

    private suspend fun <T : Any> awaitCondition(
        timeoutMs: Long,
        pollMs: Long = 35L,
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
