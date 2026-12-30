package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.FlushMode
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.storage.compression.CompressionType
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class HotBatchCacheTest {

    @Test
    fun `enforces strict byte budget, LRU eviction, hit promotion, and oversized batch skip`() {
        val metrics = BrokerMetrics()
        val cache = HotBatchCache(maxBytes = 250L, metrics = metrics)
        val tp = TopicPartition(TopicName("cache-unit"), PartitionId(0))

        val b0 = ByteArray(100) { 1 }
        val b1 = ByteArray(100) { 2 }
        val b2 = ByteArray(100) { 3 }
        val oversized = ByteArray(300) { 9 }

        assertTrue(cache.put(tp, 0L, 0L, 0L, b0))
        assertTrue(cache.put(tp, 0L, 1L, 1L, b1))
        assertEquals(200L, cache.usedBytes())
        assertEquals(2, cache.entryCount())

        // Touch b0 so b1 becomes LRU
        val hit0 = cache.readSequential(tp, 0L, fetchOffset = 0L, maxOffsetExclusive = 1L, maxBytes = 100)
        assertNotNull(hit0)
        assertContentEquals(b0, hit0)

        // Inserting b2 evicts b1 (LRU), preserving b0 and keeping usedBytes <= maxBytes
        assertTrue(cache.put(tp, 0L, 2L, 2L, b2))
        assertTrue(cache.usedBytes() <= 250L)
        assertEquals(200L, cache.usedBytes())
        assertEquals(1L, cache.evictionCount())

        assertNull(cache.readSequential(tp, 0L, fetchOffset = 1L, maxOffsetExclusive = 2L, maxBytes = 100))
        assertNotNull(cache.readSequential(tp, 0L, fetchOffset = 0L, maxOffsetExclusive = 1L, maxBytes = 100))
        assertNotNull(cache.readSequential(tp, 0L, fetchOffset = 2L, maxOffsetExclusive = 3L, maxBytes = 100))

        // Oversized batch is skipped without evicting existing valid entries
        assertEquals(false, cache.put(tp, 0L, 3L, 3L, oversized))
        assertEquals(200L, cache.usedBytes())
        assertEquals(2, cache.entryCount())

        // Disabling cache with maxBytes = 0
        val disabled = HotBatchCache(maxBytes = 0L)
        assertEquals(false, disabled.put(tp, 0L, 0L, 0L, b0))
        assertEquals(0L, disabled.usedBytes())
    }

    @Test
    fun `tail reads and compressed batches are served from HotBatchCache with zero FileChannel reads`(@TempDir tempDir: Path) = runBlocking {
        val metrics = BrokerMetrics()
        val store = PartitionLogStore(
            logDir = tempDir,
            flushMode = FlushMode.GROUP,
            metrics = metrics,
            logBatchCacheBytes = 1024L * 1024L,
        )

        try {
            val topic = TopicName("hot-tail")
            val partition = PartitionId(0)

            val plainBatch = TestLogFixtures.multiRecordBatch(
                listOf("k1" to "v1", "k2" to "v2"),
            )
            val compressedBatch = RecordBatchCodec.encodeBatch(
                records = listOf(
                    RecordEntry(key = "ck1".encodeToByteArray(), value = "compressed-payload-1".encodeToByteArray()),
                    RecordEntry(key = "ck2".encodeToByteArray(), value = "compressed-payload-2".encodeToByteArray()),
                ),
                compressionType = CompressionType.LZ4,
            )

            val r1 = store.append(topic, partition, plainBatch)
            val r2 = store.append(topic, partition, compressedBatch)
            assertEquals(0L, r1.baseOffset.value)
            assertEquals(2L, r2.baseOffset.value)
            assertEquals(4L, r2.nextOffset.value)

            val diskReadsBefore = store.diskBatchReadsCount()

            // Consumer tail read + follower ISR read must both hit HotBatchCache with 0 disk batch reads
            val readAll = store.read(topic, partition, fetchOffset = LogOffset(0L), maxBytes = 65_536)
            val readFrom2 = store.read(topic, partition, fetchOffset = LogOffset(2L), maxBytes = 65_536)

            assertEquals(diskReadsBefore, store.diskBatchReadsCount())
            assertEquals(2L, metrics.snapshot().use.batchCacheHits)
            assertTrue(metrics.snapshot().use.batchCacheHitBytes > 0L)

            val decodedAll = RecordBatchCodec.decodeAllBatches(readAll.recordsBytes)
            assertEquals(2, decodedAll.size)
            assertEquals(CompressionType.NONE, decodedAll[0].compressionType)
            assertEquals(CompressionType.LZ4, decodedAll[1].compressionType)
            assertEquals(listOf("v1", "v2", "compressed-payload-1", "compressed-payload-2"), decodedAll.flatMap { b ->
                b.records.map { it.value?.decodeToString() }
            })

            val decodedFrom2 = RecordBatchCodec.decodeAllBatches(readFrom2.recordsBytes)
            assertEquals(1, decodedFrom2.size)
            assertEquals(CompressionType.LZ4, decodedFrom2[0].compressionType)
        } finally {
            store.close()
        }
    }

    @Test
    fun `partial cache eviction falls back to disk seamlessly and truncateFromOffset invalidates via seqlock`(@TempDir tempDir: Path) = runBlocking {
        val metrics = BrokerMetrics()
        val singleBatchSize = TestLogFixtures.singleRecordBatch(value = "msg-000").size
        // Budget fits ~2 batches, so appending 4 batches evicts the oldest 2
        val store = PartitionLogStore(
            logDir = tempDir,
            metrics = metrics,
            logBatchCacheBytes = (singleBatchSize * 2 + 16).toLong(),
        )

        try {
            val topic = TopicName("evict-and-truncate")
            val partition = PartitionId(0)

            repeat(4) { i ->
                store.append(
                    topic,
                    partition,
                    TestLogFixtures.singleRecordBatch(value = "msg-00$i"),
                )
            }
            assertTrue(store.hotBatchCache.usedBytes() <= (singleBatchSize * 2 + 16).toLong())
            assertTrue(metrics.snapshot().use.batchCacheEvictions >= 2L)

            // Reading from offset 0 (evicted) must miss cache and read all 4 records from disk
            val fullRead = store.read(topic, partition, fetchOffset = LogOffset(0L), maxBytes = 65_536)
            assertTrue(store.diskBatchReadsCount() >= 4L)
            assertEquals(
                listOf("msg-000", "msg-001", "msg-002", "msg-003"),
                RecordBatchCodec.decodeAllBatches(fullRead.recordsBytes).flatMap { b ->
                    b.records.map { it.value?.decodeToString() }
                },
            )

            // Reading from offset 2 (still cached) hits HotBatchCache
            val diskReadsBeforeTail = store.diskBatchReadsCount()
            val tailRead = store.read(topic, partition, fetchOffset = LogOffset(2L), maxBytes = 65_536)
            assertEquals(diskReadsBeforeTail, store.diskBatchReadsCount())
            assertEquals(2, RecordBatchCodec.decodeAllBatches(tailRead.recordsBytes).size)

            // Truncating from offset 3 invalidates HotBatchCache instantaneously (zero stale reads!)
            store.truncateFromOffset(topic, partition, LogOffset(3L))
            assertEquals(3L, store.nextOffset(topic, partition).value)
            assertEquals(0L, store.hotBatchCache.usedBytes())

            // Re-reading from offset 2 must not return truncated offset 3
            val afterTruncate = store.read(topic, partition, fetchOffset = LogOffset(2L), maxBytes = 65_536)
            val remainingValues = RecordBatchCodec.decodeAllBatches(afterTruncate.recordsBytes)
                .flatMap { b -> b.records.map { it.value?.decodeToString() } }
            assertEquals(listOf("msg-002"), remainingValues)
        } finally {
            store.close()
        }
    }
}
