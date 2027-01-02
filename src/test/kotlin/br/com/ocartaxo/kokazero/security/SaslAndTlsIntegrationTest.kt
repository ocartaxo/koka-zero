package br.com.ocartaxo.kokazero.security

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.config.QuorumVoter
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.raft.RaftRole
import br.com.ocartaxo.kokazero.storage.TopicName
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.config.SaslConfigs
import org.apache.kafka.common.config.SslConfigs
import org.apache.kafka.common.errors.ClusterAuthorizationException
import org.apache.kafka.common.errors.SaslAuthenticationException
import org.apache.kafka.common.errors.TopicAuthorizationException
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.DataInputStream
import java.io.DataOutputStream
import java.net.Socket
import java.nio.file.Path
import java.time.Duration
import java.util.Properties
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class SaslAndTlsIntegrationTest {

    @Test
    fun `official kafka-clients authenticate via SASL PLAIN and enforce ACLs`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--node-id=0",
                "--host=127.0.0.1",
                "--port=0",
                "--log-dir=${tempDir.resolve("broker-plain")}",
                "--security-protocol=SASL_PLAINTEXT",
                "--sasl-enabled-mechanisms=PLAIN,SCRAM-SHA-256",
                "--sasl-users=admin=admin-pw,alice=alice-pw",
                "--acl-super-users=User:admin",
                "--acl-rules=ALLOW:User:alice:TOPIC:orders:WRITE,ALLOW:User:alice:TOPIC:orders:DESCRIBE,ALLOW:User:alice:TOPIC:orders:READ,ALLOW:User:alice:TOPIC:read-only:DESCRIBE,ALLOW:User:alice:TOPIC:read-only:READ",
                "--acl-allow-everyone-if-no-acl-found=false",
                "--log-cleanup-interval-ms=0",
                "--metrics-interval-ms=0",
            ),
            env = emptyMap(),
        )
        runtime.start()
        try {
            val bootstrap = "127.0.0.1:${runtime.boundPort}"

            // 1. Pre-auth Produce must be rejected with ILLEGAL_SASL_STATE (34)
            Socket("127.0.0.1", runtime.boundPort).use { sock ->
                sock.soTimeout = 3_000
                val out = DataOutputStream(sock.getOutputStream())
                val inp = DataInputStream(sock.getInputStream())
                val frame = BinaryWriter().apply {
                    writeSizePrefixed {
                        RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(7), "unauth").writeV2(this)
                        writeCompactNullableString(null)
                        writeInt16(-1)
                        writeInt32(1000)
                        writeCompactArray(listOf("orders")) { topicName ->
                            writeCompactString(topicName)
                            writeCompactArray(listOf(0)) { pIdx ->
                                writeInt32(pIdx)
                                writeCompactNullableBytes(null)
                                writeEmptyTagBuffer()
                            }
                            writeEmptyTagBuffer()
                        }
                        writeEmptyTagBuffer()
                    }
                }.toByteArray()
                out.write(frame)
                out.flush()
                val respLen = inp.readInt()
                val resp = ByteArray(respLen)
                inp.readFully(resp)
                val r = BinaryReader(resp)
                val hdr = ResponseHeader.readV1(r)
                assertEquals(7, hdr.correlationId.value)
                val topicCount = r.readUnsignedVarint().toInt() - 1
                assertEquals(1, topicCount)
                assertEquals("orders", r.readCompactString())
                val partCount = r.readUnsignedVarint().toInt() - 1
                assertEquals(1, partCount)
                assertEquals(0, r.readInt32())
                assertEquals(ErrorCode.ILLEGAL_SASL_STATE.code, r.readInt16())
            }

            // 2. Admin creates allowed & forbidden topics
            AdminClient.create(saslProps(bootstrap, "PLAIN", "admin", "admin-pw")).use { admin ->
                admin.createTopics(
                    listOf(
                        NewTopic("orders", 1, 1.toShort()),
                        NewTopic("read-only", 1, 1.toShort()),
                        NewTopic("secret", 1, 1.toShort()),
                    ),
                ).all().get(10, TimeUnit.SECONDS)
            }

            // 3. Alice cannot create topics without TOPIC CREATE ACL
            AdminClient.create(saslProps(bootstrap, "PLAIN", "alice", "alice-pw")).use { aliceAdmin ->
                val ex = assertFailsWith<ExecutionException> {
                    aliceAdmin.createTopics(listOf(NewTopic("alice-topic", 1, 1.toShort()))).all().get(10, TimeUnit.SECONDS)
                }
                assertTrue(ex.cause is TopicAuthorizationException, "Expected TopicAuthorizationException, got ${ex.cause}")
            }

            // 4. Alice produces & consumes on allowed topic `orders`, denied on `read-only` (DESCRIBE ok, WRITE denied) and `secret`
            KafkaProducer<String, String>(
                saslProps(bootstrap, "PLAIN", "alice", "alice-pw").apply {
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                },
            ).use { producer ->
                val meta = producer.send(ProducerRecord("orders", 0, "k1", "v1")).get(10, TimeUnit.SECONDS)
                assertEquals(0L, meta.offset())

                val roEx = assertFailsWith<ExecutionException> {
                    producer.send(ProducerRecord("read-only", 0, "k2", "v2")).get(10, TimeUnit.SECONDS)
                }
                assertTrue(roEx.cause is TopicAuthorizationException, "Expected TopicAuthorizationException, got ${roEx.cause}")

                val ex = assertFailsWith<ExecutionException> {
                    producer.send(ProducerRecord("secret", 0, "k3", "v3")).get(10, TimeUnit.SECONDS)
                }
                assertTrue(ex.cause is TopicAuthorizationException, "Expected TopicAuthorizationException, got ${ex.cause}")
            }

            KafkaConsumer<String, String>(
                saslProps(bootstrap, "PLAIN", "alice", "alice-pw").apply {
                    put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
                },
            ).use { consumer ->
                val tp = TopicPartition("orders", 0)
                consumer.assign(listOf(tp))
                consumer.seek(tp, 0L)
                val polled = consumer.poll(Duration.ofSeconds(3))
                assertEquals(1, polled.count())
                assertEquals("v1", polled.first().value())
            }

            // 4. Wrong password fails SASL auth
            AdminClient.create(saslProps(bootstrap, "PLAIN", "alice", "wrong-pw")).use { badAdmin ->
                val ex = assertFailsWith<ExecutionException> {
                    badAdmin.describeCluster().clusterId().get(10, TimeUnit.SECONDS)
                }
                assertTrue(ex.cause is SaslAuthenticationException, "Expected SaslAuthenticationException, got ${ex.cause}")
            }

            val use = runtime.metrics.snapshot().use
            assertTrue(use.saslAuthSuccesses >= 3L)
            assertTrue(use.saslAuthFailures >= 1L)
            assertTrue(use.aclDenials >= 1L)
            assertTrue(runtime.credentialStore.authCache.size() >= 2)
        } finally {
            runtime.shutdown()
        }
    }

    @Test
    fun `official kafka-clients authenticate over SASL_SSL with SCRAM-SHA-256`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val keystorePath = tempDir.resolve("broker.p12")
        val truststorePath = tempDir.resolve("client-trust.p12")
        generateSelfSignedPkcs12(keystorePath, truststorePath, password = "changeit")

        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--node-id=0",
                "--host=127.0.0.1",
                "--port=0",
                "--log-dir=${tempDir.resolve("broker-scram-ssl")}",
                "--security-protocol=SASL_SSL",
                "--sasl-enabled-mechanisms=SCRAM-SHA-256",
                "--sasl-users=scramuser=scram-secret",
                "--ssl-keystore-location=$keystorePath",
                "--ssl-keystore-password=changeit",
                "--ssl-key-password=changeit",
                "--ssl-keystore-type=PKCS12",
                "--log-cleanup-interval-ms=0",
                "--metrics-interval-ms=0",
            ),
            env = emptyMap(),
        )
        runtime.start()
        try {
            val bootstrap = "127.0.0.1:${runtime.boundPort}"
            val props = saslProps(bootstrap, "SCRAM-SHA-256", "scramuser", "scram-secret").apply {
                put("security.protocol", "SASL_SSL")
                put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststorePath.toString())
                put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "changeit")
                put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PKCS12")
                put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "")
            }

            AdminClient.create(props).use { admin ->
                admin.createTopics(listOf(NewTopic("secure-events", 1, 1.toShort()))).all().get(10, TimeUnit.SECONDS)
            }

            KafkaProducer<String, String>(
                Properties().apply {
                    putAll(props)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                },
            ).use { producer ->
                val meta = producer.send(ProducerRecord("secure-events", 0, "k-ssl", "v-scram-ssl"))
                    .get(10, TimeUnit.SECONDS)
                assertEquals(0L, meta.offset())
            }

            KafkaConsumer<String, String>(
                Properties().apply {
                    putAll(props)
                    put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                },
            ).use { consumer ->
                val tp = TopicPartition("secure-events", 0)
                consumer.assign(listOf(tp))
                consumer.seek(tp, 0L)
                val recs = consumer.poll(Duration.ofSeconds(3))
                assertEquals(1, recs.count())
                assertEquals("v-scram-ssl", recs.first().value())
            }

            assertTrue(runtime.metrics.snapshot().use.saslAuthSuccesses >= 3L)
        } finally {
            runtime.shutdown()
        }
    }

    @Test
    fun `3-node KRaft cluster communicates over SASL_SSL with SCRAM-SHA-256 and enforces ACLs`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val keystorePath = tempDir.resolve("cluster.p12")
        val truststorePath = tempDir.resolve("cluster-trust.p12")
        generateSelfSignedPkcs12(keystorePath, truststorePath, password = "changeit")

        val nodes = LinkedHashMap<Int, BrokerRuntime>()
        try {
            for (nodeId in 0..2) {
                val rt = BrokerRuntime.bootstrap(
                    args = arrayOf(
                        "--node-id=$nodeId",
                        "--host=127.0.0.1",
                        "--port=0",
                        "--log-dir=${tempDir.resolve("cluster-node-$nodeId")}",
                        "--security-protocol=SASL_SSL",
                        "--sasl-enabled-mechanisms=SCRAM-SHA-256",
                        "--sasl-inter-broker-mechanism=SCRAM-SHA-256",
                        "--sasl-users=broker=broker-pw,app=app-pw",
                        "--sasl-inter-broker-username=broker",
                        "--sasl-inter-broker-password=broker-pw",
                        "--ssl-keystore-location=$keystorePath",
                        "--ssl-keystore-password=changeit",
                        "--ssl-key-password=changeit",
                        "--ssl-keystore-type=PKCS12",
                        "--ssl-truststore-location=$truststorePath",
                        "--ssl-truststore-password=changeit",
                        "--ssl-truststore-type=PKCS12",
                        "--acl-super-users=User:broker",
                        "--acl-rules=ALLOW:User:app:TOPIC:secure-cluster:CREATE,ALLOW:User:app:TOPIC:secure-cluster:DESCRIBE,ALLOW:User:app:TOPIC:secure-cluster:WRITE,ALLOW:User:app:TOPIC:secure-cluster:READ",
                        "--acl-allow-everyone-if-no-acl-found=false",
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
            }

            val voters = nodes.entries.map { (id, rt) -> QuorumVoter(id, "127.0.0.1", rt.boundPort) }
            nodes.values.forEach { it.joinQuorum(voters) }

            withTimeout(8_000L) {
                while (nodes.values.none { it.kraftController.currentStatus().role == RaftRole.LEADER }) {
                    delay(25L)
                }
            }
            withTimeout(5_000L) {
                while (nodes.values.any { it.metadata.currentSnapshot().liveBrokers().size < 3 }) {
                    delay(25L)
                }
            }

            val bootstrap = nodes.values.joinToString(",") { "127.0.0.1:${it.boundPort}" }
            val appProps = saslProps(bootstrap, "SCRAM-SHA-256", "app", "app-pw").apply {
                put("security.protocol", "SASL_SSL")
                put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststorePath.toString())
                put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "changeit")
                put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, "PKCS12")
                put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "")
            }

            AdminClient.create(appProps).use { admin ->
                admin.createTopics(listOf(NewTopic("secure-cluster", 1, 3.toShort()))).all().get(10, TimeUnit.SECONDS)
                val deniedEx = assertFailsWith<ExecutionException> {
                    admin.createTopics(listOf(NewTopic("forbidden-cluster", 1, 3.toShort()))).all().get(10, TimeUnit.SECONDS)
                }
                assertTrue(
                    deniedEx.cause is TopicAuthorizationException || deniedEx.cause is ClusterAuthorizationException,
                    "Expected authorization exception, got ${deniedEx.cause}",
                )
            }

            withTimeout(5_000L) {
                while (nodes.values.any { it.metadata.getTopic(TopicName("secure-cluster")) == null }) {
                    delay(25L)
                }
            }

            KafkaProducer<String, String>(
                Properties().apply {
                    putAll(appProps)
                    put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                    put(ProducerConfig.ACKS_CONFIG, "all")
                },
            ).use { producer ->
                repeat(5) { i ->
                    val meta = producer.send(ProducerRecord("secure-cluster", 0, "k-$i", "v-$i")).get(10, TimeUnit.SECONDS)
                    assertEquals(i.toLong(), meta.offset())
                }
            }

            KafkaConsumer<String, String>(
                Properties().apply {
                    putAll(appProps)
                    put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                },
            ).use { consumer ->
                val tp = TopicPartition("secure-cluster", 0)
                consumer.assign(listOf(tp))
                consumer.seek(tp, 0L)
                val recs = consumer.poll(Duration.ofSeconds(3))
                assertEquals(5, recs.count())
                assertEquals((0 until 5).map { "v-$it" }, recs.map { it.value() })
            }
        } finally {
            nodes.values.forEach { runCatching { it.shutdown() } }
        }
    }

    private fun saslProps(
        bootstrap: String,
        mechanism: String,
        username: String,
        password: String,
    ): Properties = Properties().apply {
        put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
        put("security.protocol", "SASL_PLAINTEXT")
        put(SaslConfigs.SASL_MECHANISM, mechanism)
        val loginModule = if (mechanism == "PLAIN") {
            "org.apache.kafka.common.security.plain.PlainLoginModule"
        } else {
            "org.apache.kafka.common.security.scram.ScramLoginModule"
        }
        put(
            SaslConfigs.SASL_JAAS_CONFIG,
            "$loginModule required username=\"$username\" password=\"$password\";",
        )
        put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000")
        put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "5000")
    }

    private fun generateSelfSignedPkcs12(keystorePath: Path, truststorePath: Path, password: String) {
        val certPath = keystorePath.parent.resolve("broker.cer")
        val keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString()
        runCmd(
            keytool, "-genkeypair",
            "-alias", "koka-broker",
            "-keyalg", "RSA",
            "-keysize", "2048",
            "-validity", "30",
            "-storetype", "PKCS12",
            "-keystore", keystorePath.toString(),
            "-storepass", password,
            "-keypass", password,
            "-dname", "CN=localhost,OU=KoKa,O=KoKaZero,C=BR",
            "-ext", "SAN=DNS:localhost,IP:127.0.0.1",
        )
        runCmd(
            keytool, "-exportcert",
            "-alias", "koka-broker",
            "-keystore", keystorePath.toString(),
            "-storepass", password,
            "-file", certPath.toString(),
        )
        runCmd(
            keytool, "-importcert",
            "-noprompt",
            "-alias", "koka-broker",
            "-file", certPath.toString(),
            "-storetype", "PKCS12",
            "-keystore", truststorePath.toString(),
            "-storepass", password,
        )
    }

    private fun runCmd(vararg cmd: String) {
        val proc = ProcessBuilder(*cmd).redirectErrorStream(true).start()
        val out = proc.inputStream.bufferedReader().readText()
        val rc = proc.waitFor()
        check(rc == 0) { "Command failed ($rc): ${cmd.joinToString(" ")}\n$out" }
    }
}
