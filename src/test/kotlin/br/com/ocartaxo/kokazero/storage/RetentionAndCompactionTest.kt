package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.api.FetchApi
import br.com.ocartaxo.kokazero.api.FetchApiTest
import br.com.ocartaxo.kokazero.config.CleanupPolicy
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import kotlin.streams.asSequence
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class RetentionAndCompactionTest {

    private class MutableClock(
        initialMillis: Long,
        private val zone: ZoneId = ZoneOffset.UTC,
    ) : Clock() {
        private val currentMillis = AtomicLong(initialMillis)

        fun advanceBy(duration: Duration) {
            currentMillis.addAndGet(duration.toMillis())
        }

        fun setMillis(millis: Long) {
            currentMillis.set(millis)
        }

        override fun getZone(): ZoneId = zone
        override fun withZone(zone: ZoneId): Clock = MutableClock(currentMillis.get(), zone)
        override fun instant(): Instant = Instant.ofEpochMilli(currentMillis.get())
        override fun millis(): Long = currentMillis.get()
    }

    @Test
    fun `deletes closed segments exceeding retentionMs via injectable Clock while never deleting active segment or metadata`(
        @TempDir tempDir: Path,
    ) = runTest {
        val clock = MutableClock(initialMillis = 1_000_000L)
        val sampleBatch = TestLogFixtures.singleRecordBatch(key = "k-00", value = "val-00")
        // 2 batches per segment
        val store = PartitionLogStore(
            logDir = tempDir,
            segmentBytes = sampleBatch.size * 2 + 4,
            indexIntervalBytes = 0,
            clock = clock,
        )
        val metadata = ClusterMetadata(store).also { it.initialize() }
        val topic = TopicName("events-ttl")
        val partition = PartitionId(0)
        val topicId = UUID.randomUUID()
        metadata.registerTopic(
            name = topic,
            topicId = topicId,
            partitions = listOf(PartitionMetadata(partition, topicId, 0, 0, 0, listOf(0), listOf(0))),
        )

        // Segment 0 (offsets 0..1) at t = 1_000_000
        repeat(2) { i ->
            store.append(
                topic,
                partition,
                TestLogFixtures.singleRecordBatch(
                    key = "k-0$i",
                    value = "val-0$i",
                    baseTimestamp = clock.millis(),
                ),
            )
        }

        // Advance 30s -> Segment 1 (offsets 2..3) at t = 1_030_000
        clock.advanceBy(Duration.ofSeconds(30))
        repeat(2) { i ->
            store.append(
                topic,
                partition,
                TestLogFixtures.singleRecordBatch(
                    key = "k-1$i",
                    value = "val-1$i",
                    baseTimestamp = clock.millis(),
                ),
            )
        }

        // Advance 30s -> Active Segment 2 (offset 4) at t = 1_060_000
        clock.advanceBy(Duration.ofSeconds(30))
        store.append(
            topic,
            partition,
            TestLogFixtures.singleRecordBatch(
                key = "k-20",
                value = "val-20",
                baseTimestamp = clock.millis(),
            ),
        )

        assertEquals(listOf(0L, 2L, 4L), store.listSegments(topic, partition).map { it.baseOffset.value })
        assertEquals(LogOffset(0L), store.logStartOffset(topic, partition))

        val cleaner = LogCleaner(
            logStore = store,
            retentionMs = 45_000L, // 45s retention
            retentionBytes = -1L,
            cleanupIntervalMs = 0L,
            cleanupPolicy = CleanupPolicy.DELETE,
            clock = clock,
        )

        // At t = 1_060_000: Segment 0 age is 60s (>= 45s -> expired), Segment 1 age is 30s (< 45s -> kept)
        val pass1 = cleaner.runOnce()
        assertEquals(1, pass1.deletedSegments)
        assertEquals(listOf(2L, 4L), store.listSegments(topic, partition).map { it.baseOffset.value })
        assertEquals(LogOffset(2L), store.logStartOffset(topic, partition))

        val partDir = tempDir.resolve("events-ttl-0")
        assertFalse(Files.exists(partDir.resolve("${SegmentFileNames.formatBaseOffset(0L)}.log")))
        assertFalse(Files.exists(partDir.resolve("${SegmentFileNames.formatBaseOffset(0L)}.index")))
        assertFalse(Files.exists(partDir.resolve("${SegmentFileNames.formatBaseOffset(0L)}.timeindex")))

        // Advance 10 minutes -> both Segment 1 (closed) and Segment 2 (active) exceed 45s,
        // but active Segment 2 MUST NEVER be deleted, and __cluster_metadata-0 MUST remain intact!
        clock.advanceBy(Duration.ofMinutes(10))
        val pass2 = cleaner.runOnce()
        assertEquals(1, pass2.deletedSegments)
        assertEquals(listOf(4L), store.listSegments(topic, partition).map { it.baseOffset.value })
        assertEquals(LogOffset(4L), store.logStartOffset(topic, partition))

        val remainingRead = store.read(topic, partition, LogOffset(0L), maxBytes = 65_536)
        assertEquals(LogOffset(4L), remainingRead.logStartOffset)
        assertEquals(LogOffset(5L), remainingRead.highWatermark)
        val remainingBatches = RecordBatchCodec.decodeAllBatches(remainingRead.recordsBytes)
        assertEquals(listOf(4L), remainingBatches.map { it.baseOffset })

        // Verify __cluster_metadata-0 was not touched by retention
        val reloadedMetadata = ClusterMetadata(store).also { it.initialize() }
        assertNotNull(reloadedMetadata.getTopic(topic))
    }

    @Test
    fun `deletes oldest closed segments when partition size exceeds retentionBytes`(
        @TempDir tempDir: Path,
    ) = runTest {
        val sampleBatch = TestLogFixtures.singleRecordBatch(key = "k-00", value = "payload-00")
        val batchSize = sampleBatch.size
        // 2 batches per segment -> each closed segment is 2 * batchSize bytes
        val store = PartitionLogStore(
            logDir = tempDir,
            segmentBytes = batchSize * 2 + 4,
            indexIntervalBytes = batchSize,
        )
        val topic = TopicName("metrics-sized")
        val partition = PartitionId(0)

        // Append 7 batches -> Segments: [0..1] (2*B), [2..3] (2*B), [4..5] (2*B), active [6] (1*B) -> total = 7*B
        repeat(7) { idx ->
            store.append(
                topic,
                partition,
                TestLogFixtures.singleRecordBatch(
                    key = "k-${"%02d".format(idx)}",
                    value = "payload-${"%02d".format(idx)}",
                ),
            )
        }
        assertEquals(listOf(0L, 2L, 4L, 6L), store.listSegments(topic, partition).map { it.baseOffset.value })

        // Cap total retained bytes to 3 * batchSize -> must delete [0..1] and [2..3], keeping [4..5] + active [6] (3*B)
        val cleaner = LogCleaner(
            logStore = store,
            retentionMs = -1L,
            retentionBytes = (batchSize * 3).toLong(),
            cleanupIntervalMs = 0L,
            cleanupPolicy = CleanupPolicy.DELETE,
        )
        val summary = cleaner.runOnce()
        assertEquals(2, summary.deletedSegments)
        assertEquals(listOf(4L, 6L), store.listSegments(topic, partition).map { it.baseOffset.value })
        assertEquals(LogOffset(4L), store.logStartOffset(topic, partition))

        // Even with retentionBytes = 0, active segment [6] must never be deleted
        val zeroCapCleaner = LogCleaner(
            logStore = store,
            retentionMs = -1L,
            retentionBytes = 0L,
            cleanupIntervalMs = 0L,
            cleanupPolicy = CleanupPolicy.DELETE,
        )
        val summaryZero = zeroCapCleaner.runOnce()
        assertEquals(1, summaryZero.deletedSegments)
        assertEquals(listOf(6L), store.listSegments(topic, partition).map { it.baseOffset.value })
        assertEquals(LogOffset(6L), store.logStartOffset(topic, partition))
    }

    @Test
    fun `compacts closed segments keeping only latest value per key preserving tombstones offsets and active segment`(
        @TempDir tempDir: Path,
    ) = runTest {
        val sampleBatch = TestLogFixtures.singleRecordBatch(key = "user-1", value = "state-v1")
        // 3 single-record batches per segment
        val store = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = sampleBatch.size * 3 + 16,
            indexIntervalBytes = 0,
        )
        val topic = TopicName("user-profiles")
        val partition = PartitionId(0)

        // Closed Segment 0 (offsets 0, 1, 2):
        // 0: user-1 -> state-v1 (superseded in seg 1)
        // 1: user-2 -> state-v1 (unique latest in closed segments -> MUST SURVIVE at offset 1)
        // 2: user-3 -> state-v1 (superseded by tombstone in seg 1)
        store.append(topic, partition, TestLogFixtures.singleRecordBatch(key = "user-1", value = "state-v1", baseTimestamp = 1_000L))
        store.append(topic, partition, TestLogFixtures.singleRecordBatch(key = "user-2", value = "state-v1", baseTimestamp = 1_010L))
        store.append(topic, partition, TestLogFixtures.singleRecordBatch(key = "user-3", value = "state-v1", baseTimestamp = 1_020L))

        // Closed Segment 1 (offsets 3, 4, 5):
        // 3: user-1 -> state-v2 (superseded at offset 4)
        // 4: user-1 -> state-v3 (latest in closed segments -> MUST SURVIVE at offset 4)
        // 5: user-3 -> null (tombstone -> MUST SURVIVE at offset 5)
        store.append(topic, partition, TestLogFixtures.singleRecordBatch(key = "user-1", value = "state-v2", baseTimestamp = 2_000L))
        store.append(topic, partition, TestLogFixtures.singleRecordBatch(key = "user-1", value = "state-v3", baseTimestamp = 2_010L))
        store.append(topic, partition, TestLogFixtures.tombstoneBatch(key = "user-3", baseTimestamp = 2_020L))

        // Active Segment 2 (offsets 6, 7):
        // 6: user-2 -> state-active-uncompacted (in active segment -> untouched, so offset 1 in seg 0 also stays until seg 2 closes!)
        // 7: user-2 -> state-active-v2
        store.append(topic, partition, TestLogFixtures.singleRecordBatch(key = "user-2", value = "state-active-1", baseTimestamp = 3_000L))
        store.append(topic, partition, TestLogFixtures.singleRecordBatch(key = "user-2", value = "state-active-2", baseTimestamp = 3_010L))

        assertEquals(listOf(0L, 3L, 6L), store.listSegments(topic, partition).map { it.baseOffset.value })

        val cleaner = LogCleaner(
            logStore = store,
            retentionMs = -1L,
            retentionBytes = -1L,
            cleanupIntervalMs = 0L,
            cleanupPolicy = CleanupPolicy.COMPACT,
        )

        val summary = cleaner.runOnce()
        assertEquals(2, summary.compactedSegments)

        // Ensure no temporary .cleaned or .tmp files remain in the partition directory
        val partDir = tempDir.resolve("user-profiles-0")
        val lingeringTemps = Files.list(partDir).use { s ->
            s.asSequence()
                .map { it.fileName.toString() }
                .filter { it.endsWith(".cleaned") || it.endsWith(".tmp") }
                .toList()
        }
        assertTrue(lingeringTemps.isEmpty(), "Unexpected temp files: $lingeringTemps")

        // Read entire log and inspect surviving records + original offsets
        val readAll = store.read(topic, partition, LogOffset(0L), maxBytes = 1_048_576)
        assertEquals(LogOffset(8L), readAll.highWatermark)
        val batches = RecordBatchCodec.decodeAllBatches(readAll.recordsBytes)
        val recordsWithOffsets = batches.flatMap { batch ->
            batch.records.map { rec ->
                Triple(
                    batch.baseOffset + rec.offsetDelta.toLong(),
                    rec.key?.decodeToString(),
                    rec.value?.decodeToString(),
                )
            }
        }

        assertEquals(
            listOf(
                Triple(1L, "user-2", "state-v1"),
                Triple(4L, "user-1", "state-v3"),
                Triple(5L, "user-3", null), // tombstone preserved!
                Triple(6L, "user-2", "state-active-1"), // active segment untouched!
                Triple(7L, "user-2", "state-active-2"),
            ),
            recordsWithOffsets,
        )

        // Restart store over compacted directory and verify clean recovery & timestamp lookup
        val restartedStore = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = sampleBatch.size * 3 + 16,
            indexIntervalBytes = 0,
        )
        restartedStore.initialize()
        assertEquals(LogOffset(8L), restartedStore.nextOffset(topic, partition))
        val tsHit = restartedStore.findOffsetByTimestamp(topic, partition, targetTimestamp = 2_015L)
        assertEquals(TimestampedOffset(offset = LogOffset(5L), timestamp = 2_020L), tsHit)
        assertNull(restartedStore.findOffsetByTimestamp(topic, partition, targetTimestamp = 9_999L))
    }

    @Test
    fun `maintains CRC32C and framing integrity under concurrent Produce Fetch and background LogCleaner`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--port=0",
                "--log-dirs=$tempDir",
                "--segment-bytes=256",
                "--index-interval-bytes=64",
                "--cleanup-policy=delete,compact",
                "--retention-bytes=2048",
                "--log-cleanup-interval-ms=15",
                "--metrics-interval-ms=0",
            ),
        )
        runtime.start()

        try {
            val topic = TopicName("concurrent-clean")
            val partition = PartitionId(0)
            val topicId = UUID.randomUUID()
            runtime.metadata.registerTopic(
                name = topic,
                topicId = topicId,
                partitions = listOf(PartitionMetadata(partition, topicId, 0, 0, 0, listOf(0), listOf(0))),
            )

            val fetchApi = FetchApi(clusterMetadata = runtime.metadata, logStore = runtime.logStore)
            val stopReaders = AtomicBoolean(false)

            // Launch 6 concurrent Fetch coroutines hammering the partition while segments roll, compact, and expire
            val readerJobs = (1..6).map { readerId ->
                async(Dispatchers.Default) {
                    var cursor = 0L
                    var fetches = 0
                    while (!stopReaders.get() || fetches < 15) {
                        val reqBytes = FetchApiTest.buildFetchRequestBody(
                            apiVersion = 16,
                            maxWaitMs = 25,
                            topics = listOf(
                                FetchApiTest.Companion.TopicFetchSpec(
                                    topicId = topicId,
                                    partitions = listOf(
                                        FetchApiTest.Companion.PartitionFetchSpec(
                                            partitionIndex = 0,
                                            fetchOffset = cursor,
                                            partitionMaxBytes = 4096,
                                        ),
                                    ),
                                ),
                            ),
                        )
                        val resp = fetchApi.handle(
                            RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(readerId * 10_000 + fetches), "reader-$readerId"),
                            BinaryReader(reqBytes),
                        )
                        val decoded = FetchApiTest.decodeFetchResponse(readerId * 10_000 + fetches, resp)
                        val partResp = decoded.responses.single().partitions.single()
                        assertEquals(ErrorCode.NONE.code, partResp.errorCode)
                        assertTrue(partResp.logStartOffset >= 0L)

                        val payload = assertNotNull(partResp.recordsBytes)
                        if (payload.isNotEmpty()) {
                            // decodeAllBatches strictly verifies magic == 2 and hardware CRC32C of every returned batch
                            val batches = RecordBatchCodec.decodeAllBatches(payload)
                            assertTrue(batches.isNotEmpty())
                            val lastBatch = batches.last()
                            cursor = lastBatch.baseOffset + lastBatch.lastOffsetDelta.toLong() + 1L
                        } else if (cursor < partResp.logStartOffset) {
                            cursor = partResp.logStartOffset
                        }
                        fetches += 1
                        delay(2)
                    }
                    fetches
                }
            }

            // Concurrently append 80 batches with hot keys + tombstones causing frequent rolls, compactions, and deletions
            val writerJob = async(Dispatchers.Default) {
                repeat(80) { i ->
                    val key = "hot-key-${i % 8}"
                    val batch = if (i % 13 == 0) {
                        TestLogFixtures.tombstoneBatch(key = key, baseTimestamp = 100_000L + i)
                    } else {
                        TestLogFixtures.singleRecordBatch(
                            key = key,
                            value = "val-$i",
                            baseTimestamp = 100_000L + i,
                        )
                    }
                    runtime.logStore.append(topic, partition, batch)
                    if (i % 5 == 0) {
                        delay(3)
                    }
                }
            }

            writerJob.await()
            delay(40) // allow at least 2 scheduled background LogCleaner passes after writes finish
            stopReaders.set(true)
            val totalFetches = readerJobs.awaitAll().sum()
            assertTrue(totalFetches >= 90)
            assertEquals(LogOffset(80L), runtime.logStore.nextOffset(topic, partition))
            assertTrue(runtime.logStore.logStartOffset(topic, partition).value > 0L)
        } finally {
            runtime.shutdown()
            assertFalse(runtime.isActive)
        }
    }
}
