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
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator
import br.com.ocartaxo.kokazero.transaction.TransactionalId
import br.com.ocartaxo.kokazero.transaction.WriteTxnMarkerEntryWire
import br.com.ocartaxo.kokazero.transaction.WriteTxnMarkerTopicWire
import br.com.ocartaxo.kokazero.transaction.WriteTxnMarkersRequestData
import br.com.ocartaxo.kokazero.transaction.WriteTxnMarkersResponseData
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
import org.apache.kafka.clients.consumer.OffsetAndMetadata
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
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class MultiBrokerEosIntegrationTest {

    @Test
    fun `executes black-box kafka-clients consume-transform-produce across 3 distinct coordinator and data brokers with READ_COMMITTED`(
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
                        "--log-dir=${tempDir.resolve("eos-node-$nodeId")}",
                        "--flush-mode=immediate",
                        "--offsets-topic-num-partitions=6",
                        "--offsets-topic-replication-factor=3",
                        "--transaction-state-log-num-partitions=6",
                        "--transaction-state-log-replication-factor=3",
                        "--log-cleanup-interval-ms=0",
                        "--metrics-interval-ms=0",
                    ),
                    env = emptyMap(),
                    electionTimeoutRangeMs = 160L..280L,
                    heartbeatIntervalMs = 35L,
                    brokerHeartbeatIntervalMs = 50L,
                    brokerSessionTimeoutMs = 500L,
                    replicaLagTimeMaxMs = 400L,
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

            val bootstrap = nodePorts.values.joinToString(",") { "127.0.0.1:$it" }

            // 1. Verify ApiVersions advertises 24 APIs including 25, 27, 28
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", nodePorts.getValue(0)).use { sock ->
                    val input = sock.openReadChannel()
                    val output = sock.openWriteChannel(autoFlush = true)
                    val verFrame = BinaryWriter().apply {
                        writeSizePrefixed {
                            RequestHeader(ApiKey.API_VERSIONS.code, 4, CorrelationId(1), "eos-probe").writeV2(this)
                            writeCompactString("koka-eos-test")
                            writeCompactString("1.0")
                            writeEmptyTagBuffer()
                        }
                    }.toByteArray()
                    output.writeFully(verFrame, 0, verFrame.size)
                    val lenBuf = ByteArray(4)
                    input.readFully(lenBuf, 0, 4)
                    val bodyBuf = ByteArray(BinaryReader(lenBuf).readInt32())
                    input.readFully(bodyBuf, 0, bodyBuf.size)
                    val reader = BinaryReader(bodyBuf)
                    ResponseHeader.readV0(reader)
                    assertEquals(ErrorCode.NONE.code, reader.readInt16())
                    val advertisedKeys = reader.readCompactArray {
                        val k = readInt16()
                        readInt16()
                        readInt16()
                        skipTagBuffer()
                        k
                    }.toSet()
                    assertEquals(26, advertisedKeys.size)
                    assertTrue(ApiKey.SASL_HANDSHAKE.code in advertisedKeys)
                    assertTrue(ApiKey.SASL_AUTHENTICATE.code in advertisedKeys)
                    assertTrue(ApiKey.ADD_OFFSETS_TO_TXN.code in advertisedKeys)
                    assertTrue(ApiKey.WRITE_TXN_MARKERS.code in advertisedKeys)
                    assertTrue(ApiKey.TXN_OFFSET_COMMIT.code in advertisedKeys)
                }
            }

            // 2. Create eos-input (1 partition, RF=3) and eos-output (3 partitions, RF=3)
            AdminClient.create(Properties().apply { put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap) }).use { admin ->
                admin.createTopics(
                    listOf(
                        NewTopic("eos-input", 1, 3.toShort()),
                        NewTopic("eos-output", 3, 3.toShort()),
                    ),
                ).all().get(10, TimeUnit.SECONDS)
            }

            // Ensure lazy internal topics exist so we can pin TC, GC, and data partition on 3 DISTINCT brokers!
            val refNode = nodes.getValue(0)
            val offsetsTopic = assertNotNull(refNode.groupCoordinator.ensureOffsetsTopicExists())
            val txnTopic = assertNotNull(refNode.transactionCoordinator.ensureTransactionStateTopicExists())
            awaitCondition(timeoutMs = 5_000L) {
                val ready = nodes.values.all { rt ->
                    val inMeta = rt.metadata.getTopic(TopicName("eos-input"))
                    val outMeta = rt.metadata.getTopic(TopicName("eos-output"))
                    val offMeta = rt.metadata.getTopic(GroupCoordinator.CONSUMER_OFFSETS_TOPIC)
                    val txMeta = rt.metadata.getTopic(TransactionCoordinator.TRANSACTION_STATE_TOPIC)
                    inMeta != null && inMeta.partitions.all { it.isr.size == 3 } &&
                        outMeta != null && outMeta.partitions.all { it.isr.size == 3 } &&
                        offMeta != null && offMeta.partitions.all { it.isr.size == 3 } &&
                        txMeta != null && txMeta.partitions.all { it.isr.size == 3 }
                }
                if (ready) Unit else null
            }

            val outputMeta = assertNotNull(refNode.metadata.getTopic(TopicName("eos-output")))
            val targetOutputPart = outputMeta.partitions.first()
            val dataLeader = targetOutputPart.leaderId
            val outputPartIdx = targetOutputPart.partitionId.value

            val transactionalId = (0 until 100)
                .map { "eos-txn-$it" }
                .first { id ->
                    val p = TransactionCoordinator.partitionForTransactionalId(TransactionalId(id), txnTopic.partitions.size)
                    val leader = txnTopic.findPartition(p)?.leaderId ?: -1
                    leader >= 0 && leader != dataLeader
                }
            val tcLeader = assertNotNull(
                txnTopic.findPartition(
                    TransactionCoordinator.partitionForTransactionalId(TransactionalId(transactionalId), txnTopic.partitions.size),
                ),
            ).leaderId

            val groupId = (0 until 100)
                .map { "eos-group-$it" }
                .first { gid ->
                    val p = GroupCoordinator.partitionForGroup(GroupId(gid), offsetsTopic.partitions.size)
                    val leader = offsetsTopic.findPartition(p)?.leaderId ?: -1
                    leader >= 0 && leader != dataLeader && leader != tcLeader
                }
            val gcLeader = assertNotNull(
                offsetsTopic.findPartition(
                    GroupCoordinator.partitionForGroup(GroupId(groupId), offsetsTopic.partitions.size),
                ),
            ).leaderId

            assertEquals(
                3,
                setOf(tcLeader, gcLeader, dataLeader).size,
                "Expected TransactionCoordinator ($tcLeader), GroupCoordinator ($gcLeader), and data leader ($dataLeader) on 3 distinct brokers",
            )

            // 3. Produce batch 1 (4 input events)
            KafkaProducer<String, String>(
                Properties().apply {
                    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.ACKS_CONFIG, "all")
                },
            ).use { rawProducer ->
                for (i in 0 until 4) {
                    rawProducer.send(ProducerRecord("eos-input", 0, "in-$i", "val-$i")).get(10, TimeUnit.SECONDS)
                }

                // Transaction 1 (COMMIT): consume batch 1 -> transform to eos-output -> sendOffsetsToTransaction -> commit
                val txnProducer = createTxnProducer(bootstrap, transactionalId)
                txnProducer.initTransactions()

                val consumer1 = createGroupConsumer(bootstrap, groupId)
                try {
                    subscribeWithInitialZeroSeek(consumer1, "eos-input")
                    val batch1 = pollExactRecords(consumer1, expectedCount = 4)
                    val offsets1 = mapOf(
                        TopicPartition("eos-input", 0) to OffsetAndMetadata(batch1.last().offset() + 1L),
                    )

                    txnProducer.beginTransaction()
                    for (rec in batch1) {
                        txnProducer.send(ProducerRecord("eos-output", outputPartIdx, "out-${rec.key()}", "committed-${rec.value()}"))
                    }
                    txnProducer.sendOffsetsToTransaction(offsets1, consumer1.groupMetadata())
                    txnProducer.commitTransaction()
                } finally {
                    consumer1.close(Duration.ofSeconds(2))
                }

                // Produce batch 2 (4 more input events)
                for (i in 4 until 8) {
                    rawProducer.send(ProducerRecord("eos-input", 0, "in-$i", "val-$i")).get(10, TimeUnit.SECONDS)
                }

                // Transaction 2 (ABORT): consume batch 2 -> write poison records -> sendOffsetsToTransaction -> abort
                val consumer2 = createGroupConsumer(bootstrap, groupId)
                try {
                    subscribeWithInitialZeroSeek(consumer2, "eos-input")
                    val batch2 = pollExactRecords(consumer2, expectedCount = 4)
                    assertEquals(4L, batch2.first().offset())
                    val offsets2 = mapOf(
                        TopicPartition("eos-input", 0) to OffsetAndMetadata(batch2.last().offset() + 1L),
                    )

                    txnProducer.beginTransaction()
                    for (rec in batch2) {
                        txnProducer.send(ProducerRecord("eos-output", outputPartIdx, "poison-${rec.key()}", "ABORTED-${rec.value()}"))
                    }
                    txnProducer.sendOffsetsToTransaction(offsets2, consumer2.groupMetadata())
                    txnProducer.abortTransaction()
                } finally {
                    consumer2.close(Duration.ofSeconds(2))
                }

                // Transaction 3 (COMMIT): new consumer in same group MUST re-read offset 4 (aborted offset commit didn't advance!)
                val consumer3 = createGroupConsumer(bootstrap, groupId)
                try {
                    subscribeWithInitialZeroSeek(consumer3, "eos-input")
                    val batch2Retry = pollExactRecords(consumer3, expectedCount = 4)
                    assertEquals(4L, batch2Retry.first().offset())
                    assertEquals(7L, batch2Retry.last().offset())
                    val offsets3 = mapOf(
                        TopicPartition("eos-input", 0) to OffsetAndMetadata(batch2Retry.last().offset() + 1L),
                    )

                    txnProducer.beginTransaction()
                    for (rec in batch2Retry) {
                        txnProducer.send(ProducerRecord("eos-output", outputPartIdx, "out-${rec.key()}", "committed-${rec.value()}"))
                    }
                    txnProducer.sendOffsetsToTransaction(offsets3, consumer3.groupMetadata())
                    txnProducer.commitTransaction()

                    val finalCommitted = consumer3.committed(setOf(TopicPartition("eos-input", 0)))
                    assertEquals(8L, finalCommitted[TopicPartition("eos-input", 0)]?.offset())
                } finally {
                    consumer3.close(Duration.ofSeconds(2))
                    txnProducer.close()
                }
            }

            // 4. Verify output with official KafkaConsumer using isolation.level = read_committed
            KafkaConsumer<String, String>(
                Properties().apply {
                    put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ConsumerConfig.GROUP_ID_CONFIG, "eos-verifier-reader")
                    put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed")
                    put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
                    put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")
                },
            ).use { readCommittedConsumer ->
                val outTp = TopicPartition("eos-output", outputPartIdx)
                readCommittedConsumer.assign(listOf(outTp))
                readCommittedConsumer.seek(outTp, 0L)

                val visible = ArrayList<Pair<String, String>>()
                withTimeout(10_000L) {
                    while (visible.size < 8) {
                        val recs = readCommittedConsumer.poll(Duration.ofMillis(100))
                        for (r in recs) {
                            visible.add(r.key() to r.value())
                        }
                    }
                }
                delay(200L)
                assertTrue(readCommittedConsumer.poll(Duration.ofMillis(100)).isEmpty)

                val expected = (0 until 8).map { "out-in-$it" to "committed-val-$it" }
                assertEquals(expected, visible)
            }
        } finally {
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    @Test
    fun `WriteTxnMarkers fences stale coordinator_epoch with TRANSACTION_COORDINATOR_FENCED 52`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val rt = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--node-id=0",
                "--host=127.0.0.1",
                "--port=0",
                "--log-dir=$tempDir",
                "--flush-mode=immediate",
                "--metrics-interval-ms=0",
            ),
            env = emptyMap(),
        )
        rt.start()

        try {
            val bootstrap = "127.0.0.1:${rt.boundPort}"
            AdminClient.create(Properties().apply { put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap) }).use { admin ->
                admin.createTopics(listOf(NewTopic("fence-topic", 1, 1.toShort()))).all().get(10, TimeUnit.SECONDS)
            }

            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", rt.boundPort).use { sock ->
                    val input = sock.openReadChannel()
                    val output = sock.openWriteChannel(autoFlush = true)

                    // First marker at coordinator_epoch = 5 succeeds
                    val resp1 = sendWriteTxnMarkersRpc(
                        input = input,
                        output = output,
                        correlationId = 10,
                        producerId = 77L,
                        producerEpoch = 0,
                        isCommit = true,
                        topicName = "fence-topic",
                        partitionIndex = 0,
                        coordinatorEpoch = 5,
                    )
                    assertEquals(ErrorCode.NONE, resp1)

                    // Stale marker at coordinator_epoch = 4 must be fenced with TRANSACTION_COORDINATOR_FENCED (52)
                    val resp2 = sendWriteTxnMarkersRpc(
                        input = input,
                        output = output,
                        correlationId = 11,
                        producerId = 77L,
                        producerEpoch = 0,
                        isCommit = false,
                        topicName = "fence-topic",
                        partitionIndex = 0,
                        coordinatorEpoch = 4,
                    )
                    assertEquals(ErrorCode.TRANSACTION_COORDINATOR_FENCED, resp2)
                }
            }
        } finally {
            rt.shutdown()
        }
    }

    private suspend fun sendWriteTxnMarkersRpc(
        input: io.ktor.utils.io.ByteReadChannel,
        output: io.ktor.utils.io.ByteWriteChannel,
        correlationId: Int,
        producerId: Long,
        producerEpoch: Short,
        isCommit: Boolean,
        topicName: String,
        partitionIndex: Int,
        coordinatorEpoch: Int,
    ): ErrorCode {
        val req = WriteTxnMarkersRequestData(
            markers = listOf(
                WriteTxnMarkerEntryWire(
                    producerId = producerId,
                    producerEpoch = producerEpoch,
                    transactionResult = isCommit,
                    topics = listOf(WriteTxnMarkerTopicWire(topicName, listOf(partitionIndex))),
                    coordinatorEpoch = coordinatorEpoch,
                ),
            ),
        )
        val frame = BinaryWriter().apply {
            writeSizePrefixed {
                RequestHeader(ApiKey.WRITE_TXN_MARKERS.code, 1, CorrelationId(correlationId), "fence-test").writeV2(this)
                req.writeTo(this)
            }
        }.toByteArray()
        output.writeFully(frame, 0, frame.size)
        val lenBuf = ByteArray(4)
        input.readFully(lenBuf, 0, 4)
        val respBuf = ByteArray(BinaryReader(lenBuf).readInt32())
        input.readFully(respBuf, 0, respBuf.size)
        val reader = BinaryReader(respBuf)
        ResponseHeader.readV1(reader)
        val resp = WriteTxnMarkersResponseData.readFrom(reader)
        return resp.markers.single().topics.single().partitions.single().errorCode
    }

    private fun createTxnProducer(bootstrap: String, transactionalId: String): KafkaProducer<String, String> =
        KafkaProducer(
            Properties().apply {
                put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId)
                put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
                put(ProducerConfig.ACKS_CONFIG, "all")
            },
        )

    private fun createGroupConsumer(bootstrap: String, groupId: String): KafkaConsumer<String, String> =
        KafkaConsumer(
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

    private suspend fun pollExactRecords(
        consumer: KafkaConsumer<String, String>,
        expectedCount: Int,
    ): List<org.apache.kafka.clients.consumer.ConsumerRecord<String, String>> {
        val collected = ArrayList<org.apache.kafka.clients.consumer.ConsumerRecord<String, String>>(expectedCount)
        withTimeout(12_000L) {
            while (collected.size < expectedCount) {
                val polled = consumer.poll(Duration.ofMillis(100))
                for (rec in polled) {
                    collected.add(rec)
                }
            }
        }
        return collected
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
