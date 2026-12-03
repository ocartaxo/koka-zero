package br.com.ocartaxo.kokazero.metadata

import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RecordEntry
import br.com.ocartaxo.kokazero.storage.TopicName
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ClusterMetadataTest {

    @Test
    fun `initializes empty snapshot when __cluster_metadata log does not exist`(@TempDir tempDir: Path) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir)
        val metadata = ClusterMetadata(logStore = logStore)

        metadata.initialize()

        assertTrue(metadata.currentSnapshot().topicsByName.isEmpty())
        assertTrue(metadata.allTopics().isEmpty())
        assertNull(metadata.getTopic(TopicName("non-existent")))
    }

    @Test
    fun `persists TOPIC_RECORD and PARTITION_RECORDs in __cluster_metadata-0 and replays on restart`(
        @TempDir tempDir: Path,
    ) = runTest {
        val ordersId = UUID.fromString("11111111-2222-3333-4444-555555555555")
        val paymentsId = UUID.fromString("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")

        val initialStore = PartitionLogStore(logDir = tempDir, flushOnProduce = true)
        val initialMetadata = ClusterMetadata(logStore = initialStore)
        initialMetadata.initialize()

        initialMetadata.registerTopic(
            name = TopicName("orders"),
            topicId = ordersId,
            partitions = listOf(
                PartitionMetadata(
                    partitionId = PartitionId(0),
                    topicId = ordersId,
                    leaderId = 0,
                    leaderEpoch = 0,
                    replicas = listOf(0),
                    isr = listOf(0),
                ),
                PartitionMetadata(
                    partitionId = PartitionId(1),
                    topicId = ordersId,
                    leaderId = 0,
                    leaderEpoch = 0,
                    replicas = listOf(0),
                    isr = listOf(0),
                ),
            ),
        )
        initialMetadata.registerTopic(
            name = TopicName("payments"),
            topicId = paymentsId,
            partitions = listOf(
                PartitionMetadata(
                    partitionId = PartitionId(0),
                    topicId = paymentsId,
                    leaderId = 1,
                    leaderEpoch = 2,
                    replicas = listOf(1),
                    isr = listOf(1),
                ),
            ),
        )

        val metadataLogPath = tempDir
            .resolve("__cluster_metadata-0")
            .resolve("00000000000000000000.log")
        assertTrue(Files.isRegularFile(metadataLogPath))

        // Simulate full broker restart over same disk directory
        val restartedStore = PartitionLogStore(logDir = tempDir, flushOnProduce = true)
        val restartedMetadata = ClusterMetadata(logStore = restartedStore)
        restartedMetadata.initialize()

        val orders = assertNotNull(restartedMetadata.getTopic(TopicName("orders")))
        assertEquals(ordersId, orders.topicId)
        assertEquals(listOf(PartitionId(0), PartitionId(1)), orders.partitions.map { it.partitionId })
        assertEquals(orders, restartedMetadata.getTopicById(ordersId))

        val payments = assertNotNull(restartedMetadata.getTopic(TopicName("payments")))
        assertEquals(paymentsId, payments.topicId)
        assertEquals(1, payments.partitions.size)
        assertEquals(1, payments.partitions[0].leaderId)
        assertEquals(2, payments.partitions[0].leaderEpoch)
    }

    @Test
    fun `replays external KRaft metadata log containing FeatureLevelRecord and PartitionRecord v1 with directories`(
        @TempDir tempDir: Path,
    ) = runTest {
        val logStore = PartitionLogStore(logDir = tempDir, flushOnProduce = true)
        val topicUuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
        val dirUuid = UUID.fromString("fedcba98-7654-3210-0123-456789abcdef")

        // 1. Unknown KRaft FeatureLevelRecord (frameVersion=1, type=12, version=0)
        val featureLevelValue = BinaryWriter().apply {
            writeUnsignedVarint(1u)
            writeUnsignedVarint(12u)
            writeUnsignedVarint(0u)
            writeCompactString("metadata.version")
            writeInt16(19)
            writeEmptyTagBuffer()
        }.toByteArray()

        // 2. KRaft TopicRecord (frameVersion=1, type=2, version=0)
        val topicRecordValue = BinaryWriter().apply {
            writeUnsignedVarint(1u)
            writeUnsignedVarint(2u)
            writeUnsignedVarint(0u)
            writeCompactString("kraft-native")
            writeUuid(topicUuid)
            writeEmptyTagBuffer()
        }.toByteArray()

        // 3. KRaft PartitionRecord v1 (frameVersion=1, type=3, version=1 -> includes directories UUID array)
        val partitionV1Value = BinaryWriter().apply {
            writeUnsignedVarint(1u)
            writeUnsignedVarint(3u)
            writeUnsignedVarint(1u)
            writeInt32(0) // partitionId
            writeUuid(topicUuid)
            writeCompactArray(listOf(0)) { writeInt32(it) } // replicas
            writeCompactArray(listOf(0)) { writeInt32(it) } // isr
            writeCompactArray(emptyList<Int>()) { writeInt32(it) } // removingReplicas
            writeCompactArray(emptyList<Int>()) { writeInt32(it) } // addingReplicas
            writeInt32(0) // leader
            writeInt32(0) // leaderEpoch
            writeInt32(0) // partitionEpoch
            writeCompactArray(listOf(dirUuid)) { writeUuid(it) } // directories (KRaft v1)
            writeEmptyTagBuffer()
        }.toByteArray()

        val rawBatch = RecordBatchCodec.encodeBatch(
            records = listOf(
                RecordEntry(key = null, value = featureLevelValue),
                RecordEntry(key = null, value = topicRecordValue),
                RecordEntry(key = null, value = partitionV1Value),
            ),
        )
        logStore.append(ClusterMetadata.METADATA_TOPIC, ClusterMetadata.METADATA_PARTITION, rawBatch)

        val metadata = ClusterMetadata(logStore = logStore)
        metadata.initialize()

        val loaded = assertNotNull(metadata.getTopic(TopicName("kraft-native")))
        assertEquals(topicUuid, loaded.topicId)
        assertEquals(1, loaded.partitions.size)
        assertEquals(PartitionId(0), loaded.partitions[0].partitionId)
        assertEquals(LogOffset(3L), logStore.nextOffset(ClusterMetadata.METADATA_TOPIC, ClusterMetadata.METADATA_PARTITION))
    }

    @Test
    fun `supports concurrent topic registrations and lock-free snapshot reads`(@TempDir tempDir: Path) = runBlocking {
        val logStore = PartitionLogStore(logDir = tempDir)
        val metadata = ClusterMetadata(logStore = logStore)
        metadata.initialize()

        val writers = (1..20).map { idx ->
            async(Dispatchers.Default) {
                val id = UUID.randomUUID()
                val name = TopicName("topic-$idx")
                metadata.registerTopic(
                    name = name,
                    topicId = id,
                    partitions = listOf(
                        PartitionMetadata(
                            partitionId = PartitionId(0),
                            topicId = id,
                            leaderId = 0,
                            leaderEpoch = 0,
                            replicas = listOf(0),
                            isr = listOf(0),
                        ),
                    ),
                )
            }
        }

        val readers = (1..20).map {
            async(Dispatchers.Default) {
                repeat(25) {
                    val snap = metadata.currentSnapshot()
                    assertEquals(snap.topicsByName.size, snap.topicsById.size)
                }
            }
        }

        writers.awaitAll()
        readers.awaitAll()

        assertEquals(20, metadata.allTopics().size)
    }
}
