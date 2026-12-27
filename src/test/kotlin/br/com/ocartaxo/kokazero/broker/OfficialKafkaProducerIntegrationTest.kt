package br.com.ocartaxo.kokazero.broker

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import kotlinx.coroutines.runBlocking
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.Properties
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals

class OfficialKafkaProducerIntegrationTest {

    @Test
    fun `delivers 10000 idempotent pipelined messages with max in-flight 5 and zero sequence errors`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--broker-id=0",
                "--host=127.0.0.1",
                "--port=0",
                "--log-dirs=$tempDir",
                "--flush-mode=group",
                "--flush-group-max-batches=256",
                "--flush-group-linger-ms=0",
            ),
            env = emptyMap(),
        )
        runtime.start()

        val topicName = "idempotent-10k"
        val messageCount = 10_000
        val bootstrap = "127.0.0.1:${runtime.boundPort}"

        try {
            AdminClient.create(
                Properties().apply {
                    put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                },
            ).use { admin ->
                admin.createTopics(listOf(NewTopic(topicName, 1, 1.toShort()))).all().get(10, TimeUnit.SECONDS)
            }

            val producerProps = Properties().apply {
                put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap)
                put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
                put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
                put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5")
                put(ProducerConfig.ACKS_CONFIG, "all")
                put(ProducerConfig.BATCH_SIZE_CONFIG, "1024")
                put(ProducerConfig.LINGER_MS_CONFIG, "0")
            }

            val futures = ArrayList<Future<RecordMetadata>>(messageCount)
            val wallStart = System.nanoTime()
            KafkaProducer<String, String>(producerProps).use { producer ->
                for (i in 0 until messageCount) {
                    futures.add(producer.send(ProducerRecord(topicName, "k-$i", "payload-$i")))
                }
                producer.flush()
            }
            val wallMs = (System.nanoTime() - wallStart) / 1_000_000L

            for (i in 0 until messageCount) {
                val meta = futures[i].get(10, TimeUnit.SECONDS)
                assertEquals(0, meta.partition())
                assertEquals(i.toLong(), meta.offset(), "Offset mismatch at message $i")
            }

            val snap = runtime.metrics.snapshot()
            val produceRed = snap.redByApi.getValue(ApiKey.PRODUCE)
            val leo = runtime.logStore.nextOffset(TopicName(topicName), PartitionId(0)).value

            println(
                "[T2.3-KAFKA-CLIENTS-10K] messages=$messageCount wallMs=$wallMs " +
                    "produceRequests=${produceRed.requests} produceErrors=${produceRed.errors} " +
                    "storageFlushes=${snap.use.storageFlushes} leo=$leo",
            )

            assertEquals(0L, produceRed.errors, "Expected zero PRODUCE errors (zero OUT_OF_ORDER_SEQUENCE_NUMBER)")
            assertEquals(messageCount.toLong(), leo)
        } finally {
            runtime.shutdown()
        }
    }
}
