package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.protocol.Crc32c
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class PartitionLogStoreTest {

    @Test
    fun `appends single and multi-record batches assigning sequential baseOffsets in canonical log path`(
        @TempDir tempDir: Path,
    ) = runTest {
        val store = PartitionLogStore(logDir = tempDir, flushOnProduce = true)
        val topic = TopicName("orders")
        val partition = PartitionId(0)

        val batch1 = TestLogFixtures.singleRecordBatch(key = "k1", value = "order-1", baseOffset = 999L)
        val batch2 = TestLogFixtures.multiRecordBatch(
            messages = listOf("k2" to "order-2", "k3" to "order-3", null to "order-4"),
            baseOffset = 555L,
        )
        val batch3 = TestLogFixtures.singleRecordBatch(key = "k5", value = "order-5")

        val res1 = store.append(topic, partition, batch1)
        val res2 = store.append(topic, partition, batch2)
        val res3 = store.append(topic, partition, batch3)

        assertEquals(LogOffset(0L), res1.baseOffset)
        assertEquals(LogOffset(1L), res1.nextOffset)

        assertEquals(LogOffset(1L), res2.baseOffset)
        assertEquals(LogOffset(4L), res2.nextOffset)

        assertEquals(LogOffset(4L), res3.baseOffset)
        assertEquals(LogOffset(5L), res3.nextOffset)
        assertEquals(LogOffset(5L), store.nextOffset(topic, partition))

        val expectedLogFile = tempDir.resolve("orders-0").resolve("00000000000000000000.log")
        assertTrue(Files.isRegularFile(expectedLogFile))

        val fullRead = store.read(topic, partition, fetchOffset = LogOffset(0L), maxBytes = 1_048_576)
        assertEquals(LogOffset(5L), fullRead.highWatermark)
        assertContentEquals(Files.readAllBytes(expectedLogFile), fullRead.recordsBytes)

        val decoded = RecordBatchCodec.decodeAllBatches(fullRead.recordsBytes)
        assertEquals(3, decoded.size)
        assertEquals(0L, decoded[0].baseOffset)
        assertEquals(listOf("order-1"), decoded[0].records.map { it.value?.decodeToString() })
        assertEquals(1L, decoded[1].baseOffset)
        assertEquals(
            listOf("order-2", "order-3", "order-4"),
            decoded[1].records.map { it.value?.decodeToString() },
        )
        assertEquals(4L, decoded[2].baseOffset)
        assertEquals(listOf("order-5"), decoded[2].records.map { it.value?.decodeToString() })
    }

    @Test
    fun `recalculates CRC32C when needed and detects disk corruption upon recovery`(@TempDir tempDir: Path) = runTest {
        val topic = TopicName("payments")
        val partition = PartitionId(1)
        val store = PartitionLogStore(logDir = tempDir, flushOnProduce = false)

        val zeroCrcBatch = TestLogFixtures.batchWithZeroedCrc("payment-approved")
        store.append(topic, partition, zeroCrcBatch)

        val persistedBytes = Files.readAllBytes(
            tempDir.resolve("payments-1").resolve("00000000000000000000.log"),
        )
        assertTrue(RecordBatchCodec.verifyBatchCrc(persistedBytes))

        val storedCrc = RecordBatchCodec.readBatchCrc(persistedBytes)
        val expectedCrc = Crc32c.computeInt(
            persistedBytes,
            offset = RecordBatchCodec.ATTRIBUTES_OFFSET,
            length = persistedBytes.size - RecordBatchCodec.ATTRIBUTES_OFFSET,
        )
        assertEquals(expectedCrc, storedCrc)

        // Flip a payload bit on disk and verify a new store instance detects corruption on recovery
        persistedBytes[persistedBytes.lastIndex] = (persistedBytes.last().toInt() xor 0xFF).toByte()
        Files.write(tempDir.resolve("payments-1").resolve("00000000000000000000.log"), persistedBytes)

        val restartedStore = PartitionLogStore(logDir = tempDir, flushOnProduce = false)
        assertFailsWith<CorruptRecordBatchException> {
            restartedStore.nextOffset(topic, partition)
        }
    }

    @Test
    fun `reads batches from intermediate fetchOffset and strictly honors maxBytes limit`(
        @TempDir tempDir: Path,
    ) = runTest {
        val store = PartitionLogStore(logDir = tempDir)
        val topic = TopicName("events")
        val partition = PartitionId(0)

        // Reading unknown partition returns empty bytes and highWatermark 0
        val emptyBeforeCreate = store.read(topic, partition, fetchOffset = LogOffset(0L), maxBytes = 4096)
        assertEquals(0, emptyBeforeCreate.recordsBytes.size)
        assertEquals(LogOffset(0L), emptyBeforeCreate.highWatermark)

        val b0 = TestLogFixtures.singleRecordBatch(value = "event-0") // offset 0
        val b1 = TestLogFixtures.multiRecordBatch(listOf(null to "event-1", null to "event-2")) // offsets 1..2
        val b2 = TestLogFixtures.singleRecordBatch(value = "event-3") // offset 3

        store.append(topic, partition, b0)
        store.append(topic, partition, b1)
        store.append(topic, partition, b2)

        // Fetch starting at offset 2 falls inside b1 (offsets 1..2), so b1 and b2 are eligible
        val fromOffset2 = store.read(topic, partition, fetchOffset = LogOffset(2L), maxBytes = 65_536)
        val batchesFrom2 = RecordBatchCodec.decodeAllBatches(fromOffset2.recordsBytes)
        assertEquals(listOf(1L, 3L), batchesFrom2.map { it.baseOffset })

        // Limit maxBytes to fit ONLY b1 (exclude b2)
        val cappedRead = store.read(topic, partition, fetchOffset = LogOffset(1L), maxBytes = b1.size)
        assertEquals(b1.size, cappedRead.recordsBytes.size)
        val cappedBatches = RecordBatchCodec.decodeAllBatches(cappedRead.recordsBytes)
        assertEquals(listOf(1L), cappedBatches.map { it.baseOffset })

        // Fetch at or beyond highWatermark (offset 4) returns empty bytes
        val atEnd = store.read(topic, partition, fetchOffset = LogOffset(4L), maxBytes = 4096)
        assertEquals(0, atEnd.recordsBytes.size)
        assertEquals(LogOffset(4L), atEnd.highWatermark)
    }

    @Test
    fun `handles concurrent coroutine appends on same and multiple partitions without offset collisions`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val store = PartitionLogStore(logDir = tempDir, flushOnProduce = false)
        val topic = TopicName("telemetry")
        val coroutinesPerPartition = 25
        val partitions = listOf(PartitionId(0), PartitionId(1), PartitionId(2))

        val resultsByPartition = partitions.flatMap { partitionId ->
            (1..coroutinesPerPartition).map { worker ->
                async(Dispatchers.Default) {
                    val batch = TestLogFixtures.multiRecordBatch(
                        messages = listOf(
                            "w-$worker" to "p${partitionId.value}-m1",
                            "w-$worker" to "p${partitionId.value}-m2",
                        ),
                    )
                    partitionId to store.append(topic, partitionId, batch)
                }
            }
        }.awaitAll().groupBy({ it.first }, { it.second })

        for (partitionId in partitions) {
            val appendResults = resultsByPartition.getValue(partitionId)
            val assignedBaseOffsets = appendResults.map { it.baseOffset.value }.sorted()
            // Each batch has 2 records -> expected baseOffsets: 0, 2, 4, ..., 48
            val expectedBaseOffsets = (0 until coroutinesPerPartition).map { it * 2L }
            assertEquals(expectedBaseOffsets, assignedBaseOffsets)
            assertEquals(LogOffset(coroutinesPerPartition * 2L), store.nextOffset(topic, partitionId))

            val readAll = store.read(topic, partitionId, LogOffset(0L), maxBytes = 10_000_000)
            val decoded = RecordBatchCodec.decodeAllBatches(readAll.recordsBytes)
            assertEquals(coroutinesPerPartition, decoded.size)
            assertEquals(expectedBaseOffsets, decoded.map { it.baseOffset })
        }
    }

    @Test
    fun `recovers nextOffset and preserves all batches across broker restart`(@TempDir tempDir: Path) = runTest {
        val topic = TopicName("__cluster_metadata")
        val partition = PartitionId(0)

        val initialStore = PartitionLogStore(logDir = tempDir, flushOnProduce = true)
        initialStore.append(topic, partition, TestLogFixtures.singleRecordBatch(value = "topic-record"))
        initialStore.append(
            topic,
            partition,
            TestLogFixtures.multiRecordBatch(listOf(null to "p0-record", null to "p1-record")),
        )
        assertEquals(LogOffset(3L), initialStore.nextOffset(topic, partition))

        // Simulate broker restart with a brand new PartitionLogStore instance over the same directory
        val recoveredStore = PartitionLogStore(logDir = tempDir, flushOnProduce = true)
        assertEquals(LogOffset(3L), recoveredStore.nextOffset(topic, partition))

        val postRestartAppend = recoveredStore.append(
            topic,
            partition,
            TestLogFixtures.singleRecordBatch(value = "p2-record"),
        )
        assertEquals(LogOffset(3L), postRestartAppend.baseOffset)
        assertEquals(LogOffset(4L), postRestartAppend.nextOffset)

        val allRecords = RecordBatchCodec.decodeAllBatches(
            recoveredStore.read(topic, partition, LogOffset(0L), maxBytes = 1_048_576).recordsBytes,
        ).flatMap { batch -> batch.records.map { it.value?.decodeToString() } }

        assertEquals(listOf("topic-record", "p0-record", "p1-record", "p2-record"), allRecords)
    }

    @Test
    fun `rejects path traversal invalid topic or partition identifiers and malformed batches`(
        @TempDir tempDir: Path,
    ) = runTest {
        val store = PartitionLogStore(logDir = tempDir)
        val validBatch = TestLogFixtures.singleRecordBatch(value = "ok")

        val traversalCandidates = listOf(
            "..",
            ".",
            "../escape",
            "nested/topic",
            "nested\\topic",
            "",
            "   ",
            "bad topic!",
            "a".repeat(250),
        )
        for (maliciousName in traversalCandidates) {
            assertFailsWith<InvalidTopicPartitionException>("Expected rejection for topic '$maliciousName'") {
                store.append(TopicName(maliciousName), PartitionId(0), validBatch)
            }
        }

        assertFailsWith<InvalidTopicPartitionException> {
            store.append(TopicName("valid-topic"), PartitionId(-1), validBatch)
        }

        assertFailsWith<CorruptRecordBatchException> {
            store.append(TopicName("valid-topic"), PartitionId(0), TestLogFixtures.batchWithInvalidMagic())
        }

        assertFailsWith<CorruptRecordBatchException> {
            store.append(TopicName("valid-topic"), PartitionId(0), TestLogFixtures.truncatedBatchBytes())
        }
    }
}
