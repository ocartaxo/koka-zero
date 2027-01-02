package br.com.ocartaxo.kokazero.admin

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.config.QuorumVoter
import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.raft.RaftRole
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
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
import java.net.ServerSocket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Path
import java.util.Properties
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class AdminHttpServerTest {

    private val httpClient = HttpClient.newHttpClient()

    @Test
    fun `exposes healthz, Prometheus metrics with consumer_group_lag, and KEDA endpoint`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val adminPort = pickFreePort()
        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--node-id=0",
                "--host=127.0.0.1",
                "--port=0",
                "--admin-host=127.0.0.1",
                "--admin-port=$adminPort",
                "--log-dir=${tempDir.resolve("single-admin")}",
                "--offsets-topic-num-partitions=1",
                "--offsets-topic-replication-factor=1",
                "--log-cleanup-interval-ms=0",
                "--metrics-interval-ms=0",
            ),
            env = emptyMap(),
        )
        runtime.start()
        try {
            val bootstrap = "127.0.0.1:${runtime.boundPort}"
            AdminClient.create(Properties().apply { put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap) }).use { admin ->
                admin.createTopics(listOf(NewTopic("keda-events", 1, 1.toShort()))).all().get(10, TimeUnit.SECONDS)
            }
            KafkaProducer<String, String>(
                Properties().apply {
                    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                },
            ).use { producer ->
                repeat(5) { i ->
                    producer.send(ProducerRecord("keda-events", 0, "k-$i", "v-$i")).get(10, TimeUnit.SECONDS)
                }
            }
            KafkaConsumer<String, String>(
                Properties().apply {
                    put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ConsumerConfig.GROUP_ID_CONFIG, "keda-workers")
                    put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
                },
            ).use { consumer ->
                consumer.commitSync(mapOf(TopicPartition("keda-events", 0) to OffsetAndMetadata(2L)))
            }

            val health = httpGet("http://127.0.0.1:$adminPort/healthz")
            assertEquals(200, health.statusCode())
            assertTrue(health.body().contains("\"status\":\"ok\""))

            val metrics = httpGet("http://127.0.0.1:$adminPort/metrics")
            assertEquals(200, metrics.statusCode())
            val body = metrics.body()
            assertTrue(body.contains("koka_api_requests_total{api=\"PRODUCE\"}"))
            assertTrue(body.contains("koka_kraft_term"))
            assertTrue(body.contains("koka_under_replicated_partitions"))
            assertTrue(body.contains("koka_batch_cache_used_bytes"))
            assertTrue(body.contains("consumer_group_lag{group=\"keda-workers\",topic=\"keda-events\",partition=\"0\"} 3"))

            val keda = httpGet("http://127.0.0.1:$adminPort/keda/groups/keda-workers")
            assertEquals(200, keda.statusCode())
            assertTrue(keda.body().contains("\"coordinatorState\":\"ACTIVE\""))
            assertTrue(keda.body().contains("\"totalLag\":3"))

            val kedaFiltered = httpGet("http://127.0.0.1:$adminPort/keda/groups/keda-workers?topic=other-topic")
            assertEquals(200, kedaFiltered.statusCode())
            assertTrue(kedaFiltered.body().contains("\"totalLag\":0"))

            val missing = httpGet("http://127.0.0.1:$adminPort/nonexistent")
            assertEquals(404, missing.statusCode())
        } finally {
            runtime.shutdown()
        }
    }

    @Test
    fun `KEDA endpoint returns HTTP 503 when coordinator is unavailable or not owned by broker`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val nodes = LinkedHashMap<Int, BrokerRuntime>()
        val adminPorts = LinkedHashMap<Int, Int>()
        val brokerPorts = (0..2).associateWith { pickFreePort() }
        val votersArg = (0..2).joinToString(",") { id -> "$id@127.0.0.1:${brokerPorts.getValue(id)}" }

        try {
            // Boot node 0 alone with a 3-voter quorum configured: no leader can be elected yet -> HTTP 503!
            val aPort0 = pickFreePort()
            val node0 = BrokerRuntime.bootstrap(
                args = arrayOf(
                    "--node-id=0",
                    "--host=127.0.0.1",
                    "--port=${brokerPorts.getValue(0)}",
                    "--admin-host=127.0.0.1",
                    "--admin-port=$aPort0",
                    "--log-dir=${tempDir.resolve("node-0")}",
                    "--controller-quorum-voters=$votersArg",
                    "--offsets-topic-num-partitions=3",
                    "--offsets-topic-replication-factor=3",
                    "--log-cleanup-interval-ms=0",
                    "--metrics-interval-ms=0",
                ),
                env = emptyMap(),
                electionTimeoutRangeMs = 150L..240L,
                heartbeatIntervalMs = 35L,
            )
            node0.start()
            nodes[0] = node0
            adminPorts[0] = aPort0

            val preQuorum = httpGet("http://127.0.0.1:$aPort0/keda/groups/keda-ha")
            assertEquals(503, preQuorum.statusCode())
            assertTrue(preQuorum.body().contains("\"coordinatorState\":\"UNAVAILABLE\""))

            for (nodeId in 1..2) {
                val aPort = pickFreePort()
                val rt = BrokerRuntime.bootstrap(
                    args = arrayOf(
                        "--node-id=$nodeId",
                        "--host=127.0.0.1",
                        "--port=${brokerPorts.getValue(nodeId)}",
                        "--admin-host=127.0.0.1",
                        "--admin-port=$aPort",
                        "--log-dir=${tempDir.resolve("node-$nodeId")}",
                        "--controller-quorum-voters=$votersArg",
                        "--offsets-topic-num-partitions=3",
                        "--offsets-topic-replication-factor=3",
                        "--log-cleanup-interval-ms=0",
                        "--metrics-interval-ms=0",
                    ),
                    env = emptyMap(),
                    electionTimeoutRangeMs = 150L..240L,
                    heartbeatIntervalMs = 35L,
                )
                rt.start()
                nodes[nodeId] = rt
                adminPorts[nodeId] = aPort
            }

            withTimeout(8_000L) {
                while (nodes.values.none { it.kraftController.currentStatus().role == RaftRole.LEADER }) {
                    delay(25L)
                }
            }

            val bootstrap = brokerPorts.values.joinToString(",") { "127.0.0.1:$it" }
            AdminClient.create(Properties().apply { put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap) }).use { admin ->
                admin.createTopics(listOf(NewTopic("keda-ha-topic", 1, 3.toShort()))).all().get(10, TimeUnit.SECONDS)
            }
            withTimeout(5_000L) {
                while (nodes.values.any { it.metadata.getTopic(br.com.ocartaxo.kokazero.storage.TopicName("keda-ha-topic")) == null }) {
                    delay(25L)
                }
            }

            KafkaProducer<String, String>(
                Properties().apply {
                    put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.ACKS_CONFIG, "all")
                },
            ).use { producer ->
                repeat(4) { i ->
                    producer.send(ProducerRecord("keda-ha-topic", 0, "k-$i", "v-$i")).get(10, TimeUnit.SECONDS)
                }
            }
            KafkaConsumer<String, String>(
                Properties().apply {
                    put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                    put(ConsumerConfig.GROUP_ID_CONFIG, "keda-ha")
                    put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
                },
            ).use { consumer ->
                consumer.commitSync(mapOf(TopicPartition("keda-ha-topic", 0) to OffsetAndMetadata(1L)))
            }

            val offsetsMeta = nodes.getValue(0).groupCoordinator.ensureOffsetsTopicExists()!!
            val part = GroupCoordinator.partitionForGroup(GroupId("keda-ha"), offsetsMeta.partitions.size)
            val ownerId = offsetsMeta.findPartition(part)!!.leaderId
            val nonOwnerId = (0..2).first { it != ownerId }

            withTimeout(5_000L) {
                while (true) {
                    val resp = httpGet("http://127.0.0.1:${adminPorts.getValue(ownerId)}/keda/groups/keda-ha")
                    if (resp.statusCode() == 200 && resp.body().contains("\"totalLag\":3")) break
                    delay(30L)
                }
            }

            val ownerResp = httpGet("http://127.0.0.1:${adminPorts.getValue(ownerId)}/keda/groups/keda-ha")
            assertEquals(200, ownerResp.statusCode())
            assertTrue(ownerResp.body().contains("\"coordinatorState\":\"ACTIVE\""))
            assertTrue(ownerResp.body().contains("\"totalLag\":3"))

            val nonOwnerResp = httpGet("http://127.0.0.1:${adminPorts.getValue(nonOwnerId)}/keda/groups/keda-ha")
            assertEquals(503, nonOwnerResp.statusCode())
            assertTrue(nonOwnerResp.body().contains("\"coordinatorState\":\"NOT_OWNER\""))
            assertTrue(nonOwnerResp.body().contains("\"leaderBrokerId\":$ownerId"))

            // Stop majority (2 nodes) -> surviving node loses KRaft leader and must return 503 UNAVAILABLE
            val toStop = nodes.keys.filter { it != nonOwnerId }
            toStop.forEach { id -> nodes.remove(id)?.shutdown() }
            withTimeout(5_000L) {
                while (httpGet("http://127.0.0.1:${adminPorts.getValue(nonOwnerId)}/keda/groups/keda-ha").let {
                        it.statusCode() != 503 || !it.body().contains("\"coordinatorState\":\"UNAVAILABLE\"")
                    }
                ) {
                    delay(30L)
                }
            }
            val quorumLostResp = httpGet("http://127.0.0.1:${adminPorts.getValue(nonOwnerId)}/keda/groups/keda-ha")
            assertEquals(503, quorumLostResp.statusCode())
            assertTrue(quorumLostResp.body().contains("\"coordinatorState\":\"UNAVAILABLE\""))
        } finally {
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    private fun httpGet(url: String): HttpResponse<String> {
        val req = HttpRequest.newBuilder(URI.create(url)).GET().build()
        return httpClient.send(req, HttpResponse.BodyHandlers.ofString())
    }

    private fun pickFreePort(): Int = ServerSocket(0).use { it.localPort }
}
