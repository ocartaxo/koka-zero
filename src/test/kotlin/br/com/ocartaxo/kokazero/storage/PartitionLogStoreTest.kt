package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.CleanupPolicy
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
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
import java.nio.file.StandardOpenOption
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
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
    fun `recalculates CRC32C when needed and detects mid-file disk corruption upon recovery`(
        @TempDir tempDir: Path,
    ) = runTest {
        val topic = TopicName("payments")
        val partition = PartitionId(1)
        val store = PartitionLogStore(logDir = tempDir, flushOnProduce = false)

        val zeroCrcBatch = TestLogFixtures.batchWithZeroedCrc("payment-approved")
        store.append(topic, partition, zeroCrcBatch)

        val logPath = tempDir.resolve("payments-1").resolve("00000000000000000000.log")
        val firstBatchBytes = Files.readAllBytes(logPath)
        assertTrue(RecordBatchCodec.verifyBatchCrc(firstBatchBytes))

        val storedCrc = RecordBatchCodec.readBatchCrc(firstBatchBytes)
        val expectedCrc = Crc32c.computeInt(
            firstBatchBytes,
            offset = RecordBatchCodec.ATTRIBUTES_OFFSET,
            length = firstBatchBytes.size - RecordBatchCodec.ATTRIBUTES_OFFSET,
        )
        assertEquals(expectedCrc, storedCrc)

        // Append a second valid batch so the first batch lies in the middle of the segment
        store.append(topic, partition, TestLogFixtures.singleRecordBatch(value = "payment-settled"))
        val persistedBytes = Files.readAllBytes(logPath)

        // Flip a payload bit inside the FIRST batch (mid-file corruption, NOT a tail torn write)
        val firstBatchPayloadEnd = firstBatchBytes.lastIndex
        persistedBytes[firstBatchPayloadEnd] = (persistedBytes[firstBatchPayloadEnd].toInt() xor 0xFF).toByte()
        Files.write(logPath, persistedBytes)

        val restartedStore = PartitionLogStore(logDir = tempDir, flushOnProduce = false)
        assertFailsWith<CorruptRecordBatchException> {
            restartedStore.nextOffset(topic, partition)
        }
    }

    @Test
    fun `auto-truncates torn writes at active segment tail while failing fast on closed segment corruption`(
        @TempDir tempDir: Path,
    ) = runTest {
        val sampleBatch = TestLogFixtures.singleRecordBatch(key = "k-0", value = "val-0000")
        val segmentBytes = sampleBatch.size * 2 + 8
        val topic = TopicName("orders-torn")
        val partition = PartitionId(0)

        // Append 3 batches -> closed segment 0 (offsets 0..1) + active segment 2 (offset 2)
        val initialStore = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = 0,
        )
        repeat(3) { idx ->
            initialStore.append(
                topic,
                partition,
                TestLogFixtures.singleRecordBatch(
                    key = "k-$idx",
                    value = "val-${"%04d".format(idx)}",
                    baseTimestamp = 10_000L + idx * 100L,
                ),
            )
        }
        assertEquals(LogOffset(3L), initialStore.nextOffset(topic, partition))

        val partDir = tempDir.resolve("orders-torn-0")
        val closedSeg0Log = partDir.resolve("${SegmentFileNames.formatBaseOffset(0L)}.log")
        val activeSeg2Log = partDir.resolve("${SegmentFileNames.formatBaseOffset(2L)}.log")
        val cleanActiveBytes = Files.readAllBytes(activeSeg2Log)

        // 1. Partial header (< 61 bytes) appended at active segment tail -> auto-truncated
        Files.write(activeSeg2Log, ByteArray(19) { 0x5A }, StandardOpenOption.APPEND)
        val metrics1 = BrokerMetrics()
        val storeAfterPartialHeader = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = 0,
            metrics = metrics1,
        )
        storeAfterPartialHeader.initialize()
        assertEquals(1L, metrics1.snapshot().truncatedTornBatches)
        assertEquals(cleanActiveBytes.size.toLong(), Files.size(activeSeg2Log))
        assertEquals(LogOffset(3L), storeAfterPartialHeader.nextOffset(topic, partition))

        // 2. Incomplete batch payload (full 61B header + half payload) at active segment tail -> auto-truncated
        val extraBatch = TestLogFixtures.singleRecordBatch(key = "k-3", value = "incomplete-tail-payload")
        val halfBatch = extraBatch.copyOf(RecordBatchCodec.HEADER_SIZE_BYTES + 4)
        Files.write(activeSeg2Log, halfBatch, StandardOpenOption.APPEND)
        val metrics2 = BrokerMetrics()
        val storeAfterIncompleteBatch = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = 0,
            metrics = metrics2,
        )
        storeAfterIncompleteBatch.initialize()
        assertEquals(1L, metrics2.snapshot().truncatedTornBatches)
        assertEquals(cleanActiveBytes.size.toLong(), Files.size(activeSeg2Log))
        assertEquals(LogOffset(3L), storeAfterIncompleteBatch.nextOffset(topic, partition))

        // 3. Invalid CRC32C on the trailing batch of the active segment -> auto-truncated to 0 bytes (offset 2), indices rebuilt
        val corruptedTrailingActive = cleanActiveBytes.copyOf()
        corruptedTrailingActive[corruptedTrailingActive.lastIndex] =
            (corruptedTrailingActive.last().toInt() xor 0xFF).toByte()
        Files.write(activeSeg2Log, corruptedTrailingActive, StandardOpenOption.TRUNCATE_EXISTING)

        val metrics3 = BrokerMetrics()
        val storeAfterTrailingCrc = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = 0,
            metrics = metrics3,
        )
        storeAfterTrailingCrc.initialize()
        assertEquals(1L, metrics3.snapshot().truncatedTornBatches)
        assertEquals(0L, Files.size(activeSeg2Log))
        assertEquals(0L, Files.size(partDir.resolve("${SegmentFileNames.formatBaseOffset(2L)}.index")))
        assertEquals(0L, Files.size(partDir.resolve("${SegmentFileNames.formatBaseOffset(2L)}.timeindex")))
        assertEquals(LogOffset(2L), storeAfterTrailingCrc.nextOffset(topic, partition))

        // Subsequent append assigns offset 2 cleanly without gaps
        val reappended = storeAfterTrailingCrc.append(
            topic,
            partition,
            TestLogFixtures.singleRecordBatch(key = "k-2-re", value = "val-0002-recovered", baseTimestamp = 10_250L),
        )
        assertEquals(LogOffset(2L), reappended.baseOffset)
        assertEquals(LogOffset(3L), reappended.nextOffset)

        // 4. Corruption inside CLOSED segment 0 MUST NEVER auto-truncate — must fail with CorruptRecordBatchException
        Files.deleteIfExists(partDir.resolve("${SegmentFileNames.formatBaseOffset(0L)}.sum"))
        val closedBytes = Files.readAllBytes(closedSeg0Log)
        closedBytes[closedBytes.lastIndex] = (closedBytes.last().toInt() xor 0xFF).toByte()
        Files.write(closedSeg0Log, closedBytes, StandardOpenOption.TRUNCATE_EXISTING)

        val storeWithCorruptClosed = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = 0,
        )
        assertFailsWith<CorruptRecordBatchException> {
            storeWithCorruptClosed.initialize()
        }
    }

    @Test
    fun `truncateFromOffset truncates boundary segment in-place and deletes trailing segments without copying prefix`(
        @TempDir tempDir: Path,
    ) = runTest {
        val sampleBatch = TestLogFixtures.singleRecordBatch(key = "k-00", value = "val-0000")
        val segmentBytes = sampleBatch.size * 3 + 8
        val store = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = sampleBatch.size,
        )
        val topic = TopicName("in-place-truncate")
        val partition = PartitionId(0)

        // 10 batches -> 4 segments with baseOffsets [0, 3, 6, 9]
        repeat(10) { idx ->
            store.append(
                topic,
                partition,
                TestLogFixtures.singleRecordBatch(
                    key = "k-$idx",
                    value = "val-$idx",
                    baseTimestamp = 50_000L + idx * 100L,
                ),
            )
        }
        assertEquals(listOf(0L, 3L, 6L, 9L), store.listSegments(topic, partition).map { it.baseOffset.value })

        val partDir = tempDir.resolve("in-place-truncate-0")
        val seg0Log = partDir.resolve("${SegmentFileNames.formatBaseOffset(0L)}.log")
        val seg0BeforeBytes = Files.readAllBytes(seg0Log)

        // Truncate from offset 5 -> keeps segment 0 [0,1,2] untouched, truncates segment 3 to [3,4], deletes segments 6 and 9
        store.truncateFromOffset(topic, partition, LogOffset(5L))

        assertEquals(LogOffset(5L), store.nextOffset(topic, partition))
        assertEquals(listOf(0L, 3L), store.listSegments(topic, partition).map { it.baseOffset.value })
        assertContentEquals(seg0BeforeBytes, Files.readAllBytes(seg0Log))
        assertFalse(Files.exists(partDir.resolve("${SegmentFileNames.formatBaseOffset(6L)}.log")))
        assertFalse(Files.exists(partDir.resolve("${SegmentFileNames.formatBaseOffset(9L)}.log")))

        // Append new batch at offset 5 and verify seamless read & timestamp lookup
        val nextAppend = store.append(
            topic,
            partition,
            TestLogFixtures.singleRecordBatch(key = "k-5-new", value = "val-5-new", baseTimestamp = 50_500L),
        )
        assertEquals(LogOffset(5L), nextAppend.baseOffset)
        assertEquals(LogOffset(6L), nextAppend.nextOffset)

        val readAll = store.read(topic, partition, LogOffset(0L), maxBytes = 1_048_576)
        val values = RecordBatchCodec.decodeAllBatches(readAll.recordsBytes)
            .flatMap { b -> b.records.map { it.value?.decodeToString() } }
        assertEquals(listOf("val-0", "val-1", "val-2", "val-3", "val-4", "val-5-new"), values)

        val tsLookup = store.findOffsetByTimestamp(topic, partition, 50_400L)
        assertEquals(TimestampedOffset(LogOffset(4L), 50_400L), tsLookup)

        // Full reset truncation at offset 0 deletes all segments cleanly
        store.truncateFromOffset(topic, partition, LogOffset(0L))
        assertEquals(LogOffset(0L), store.nextOffset(topic, partition))
        assertTrue(store.listSegments(topic, partition).isEmpty())
    }

    @Test
    fun `writes KZSS segment summaries on rotation and compaction skips closed log reads on O(1) boot and self-heals corrupt sum`(
        @TempDir tempDir: Path,
    ) = runTest {
        val sampleBatch = TestLogFixtures.singleRecordBatch(key = "k-00", value = "val-0000")
        val segmentBytes = sampleBatch.size * 3 + 8
        val topic = TopicName("summary-boot")
        val partition = PartitionId(0)

        val writerStore = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = sampleBatch.size,
        )
        // 10 batches -> closed segments [0, 3, 6] + active segment [9]
        repeat(10) { idx ->
            writerStore.append(
                topic,
                partition,
                TestLogFixtures.singleRecordBatch(
                    key = "k-${idx % 4}",
                    value = "val-$idx",
                    baseTimestamp = 80_000L + idx * 50L,
                ),
            )
        }

        val partDir = tempDir.resolve("summary-boot-0")
        for (closedBase in listOf(0L, 3L, 6L)) {
            val sumFile = partDir.resolve(SegmentFileNames.summaryFileName(closedBase))
            assertTrue(Files.isRegularFile(sumFile), "Expected .sum file for closed segment $closedBase")
            val decodedSum = SegmentSummaryStore.readAndValidateOrNull(sumFile)
            assertEquals(closedBase, decodedSum?.baseOffset)
            assertEquals(closedBase + 3L, decodedSum?.nextOffset)
        }
        // Active segment [9] must not have a .sum file
        assertFalse(Files.exists(partDir.resolve(SegmentFileNames.summaryFileName(9L))))

        // Restart 1: all 3 closed segments must load via O(1) .sum fast-path without reading closed .log files
        val fastBootStore = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = sampleBatch.size,
        )
        fastBootStore.initialize()
        assertEquals(3L, fastBootStore.fastPathSummaryLoadsCount())
        assertEquals(LogOffset(10L), fastBootStore.nextOffset(topic, partition))

        // Corrupt 0.sum (flip bit -> CRC32C failure) and delete 3.sum -> Startup must self-heal and regenerate both!
        val sum0 = partDir.resolve(SegmentFileNames.summaryFileName(0L))
        val sum3 = partDir.resolve(SegmentFileNames.summaryFileName(3L))
        val corruptedSum0 = Files.readAllBytes(sum0)
        corruptedSum0[corruptedSum0.lastIndex] = (corruptedSum0.last().toInt() xor 0xFF).toByte()
        Files.write(sum0, corruptedSum0, StandardOpenOption.TRUNCATE_EXISTING)
        Files.delete(sum3)

        val healingStore = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = sampleBatch.size,
        )
        healingStore.initialize()
        // Only segment 6 used fast-path; segments 0 and 3 scanned .log and regenerated valid .sum files
        assertEquals(1L, healingStore.fastPathSummaryLoadsCount())
        assertTrue(SegmentSummaryStore.readAndValidateOrNull(sum0) != null)
        assertTrue(SegmentSummaryStore.readAndValidateOrNull(sum3) != null)

        // Compact closed segments -> updated .sum files remain valid and subsequent boot uses O(1) fast-path
        val cleaner = LogCleaner(
            logStore = healingStore,
            retentionMs = -1L,
            retentionBytes = -1L,
            cleanupIntervalMs = 0L,
            cleanupPolicy = CleanupPolicy.COMPACT,
        )
        val cleanupSummary = cleaner.runOnce()
        assertTrue(cleanupSummary.compactedSegments >= 1)

        val postCompactStore = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = sampleBatch.size,
        )
        postCompactStore.initialize()
        val survivingClosedCount = (postCompactStore.listSegments(topic, partition).size - 1).coerceAtLeast(0).toLong()
        assertEquals(survivingClosedCount, postCompactStore.fastPathSummaryLoadsCount())
        assertEquals(LogOffset(10L), postCompactStore.nextOffset(topic, partition))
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
