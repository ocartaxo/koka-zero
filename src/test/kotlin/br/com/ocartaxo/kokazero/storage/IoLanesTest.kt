package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.CleanupPolicy
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.time.Clock
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@OptIn(ExperimentalCoroutinesApi::class)
class IoLanesTest {

    @Test
    fun `historical lane saturation does not block concurrent writes or tail reads`() = runBlocking {
        val metrics = BrokerMetrics()
        val ioLanes = IoLanes(
            baseIoDispatcher = Dispatchers.IO,
            writeParallelism = 2,
            tailReadConcurrency = 4,
            historicalReadConcurrency = 1,
            metrics = metrics,
        )

        val historicalEntered = CompletableDeferred<Unit>()
        val releaseHistorical = CompletableDeferred<Unit>()
        val maxHistoricalObserved = AtomicInteger(0)

        val blockedHistorical = launch {
            ioLanes.withHistoricalReadLane {
                maxHistoricalObserved.accumulateAndGet(ioLanes.activeHistoricalReads(), ::maxOf)
                historicalEntered.complete(Unit)
                releaseHistorical.await()
            }
        }
        val queuedHistorical = launch {
            ioLanes.withHistoricalReadLane {
                maxHistoricalObserved.accumulateAndGet(ioLanes.activeHistoricalReads(), ::maxOf)
            }
        }

        historicalEntered.await()
        assertEquals(1, ioLanes.activeHistoricalReads())

        // Write and tail-read lanes must complete immediately while historical lane is 100% saturated
        withTimeout(2_000L) {
            val writeResult = async {
                ioLanes.withWriteLane { "wrote" }
            }
            val tailResult = async {
                ioLanes.withTailReadLane { "tailed" }
            }
            assertEquals("wrote", writeResult.await())
            assertEquals("tailed", tailResult.await())
        }

        releaseHistorical.complete(Unit)
        blockedHistorical.join()
        queuedHistorical.join()

        assertEquals(1, maxHistoricalObserved.get())
        assertEquals(0, ioLanes.activeHistoricalReads())
        assertEquals(0, ioLanes.activeTailReads())

        val snap = metrics.snapshot()
        assertEquals(1L, snap.use.writeLaneOps)
        assertEquals(1L, snap.use.tailReadLaneOps)
        assertEquals(2L, snap.use.historicalReadLaneOps)
    }

    @Test
    fun `cooperative historical bandwidth limiter throttles deterministically and supports cancellation`() = runTest {
        val metrics = BrokerMetrics()
        val mutableClock = MutableClock(1_000_000L)
        val ioLanes = IoLanes(
            baseIoDispatcher = Dispatchers.Default,
            historicalIoMaxMbps = 1.0, // 1 MiB/s -> burst capped at ~102.4 KiB (100ms)
            metrics = metrics,
            clock = mutableClock,
        )

        // First burst within 100ms window passes without delay
        ioLanes.throttleHistoricalBytes(65_536L)
        assertEquals(0L, metrics.snapshot().use.historicalIoThrottledOps)

        // Consuming 512 KiB exceeds remaining burst and suspends cooperatively
        val throttledJob = launch {
            ioLanes.throttleHistoricalBytes(524_288L)
        }
        runCurrent()
        assertTrue(throttledJob.isActive)
        assertEquals(1L, metrics.snapshot().use.historicalIoThrottledOps)
        assertTrue(metrics.snapshot().use.historicalIoThrottleWaitMs > 0L)

        mutableClock.advanceMs(1_000L)
        advanceTimeBy(1_000L)
        runCurrent()
        assertTrue(throttledJob.isCompleted)

        // Cancellation of a waiting throttled coroutine is clean
        val cancelledJob = launch {
            ioLanes.throttleHistoricalBytes(1_048_576L)
        }
        runCurrent()
        assertTrue(cancelledJob.isActive)
        cancelledJob.cancelAndJoin()
        assertTrue(cancelledJob.isCancelled)
    }

    @Test
    fun `PartitionLogStore routes tail reads, historical reads, and LogCleaner compaction through IoLanes`(@TempDir tempDir: Path) = runBlocking {
        val metrics = BrokerMetrics()
        val store = PartitionLogStore(
            logDir = tempDir,
            segmentBytes = 200,
            indexIntervalBytes = 0,
            metrics = metrics,
            historicalIoMaxMbps = 1.0, // triggers cooperative throttling across historical reads + compaction
            logBatchCacheBytes = 0L, // force disk reads so lanes are exercised
        )

        try {
            val topic = TopicName("lanes-topic")
            val partition = PartitionId(0)
            // Append enough batches to roll multiple closed segments
            repeat(12) { idx ->
                store.append(
                    topic = topic,
                    partition = partition,
                    rawRecordsBytes = TestLogFixtures.singleRecordBatch(
                        key = "k-${idx % 3}",
                        value = "payload-${idx}-" + "x".repeat(64),
                    ),
                )
            }

            val segments = store.listSegments(topic, partition)
            assertTrue(segments.size >= 3, "Expected >= 3 segments, got ${segments.size}")

            // Tail read on active segment -> tailReadLaneOps
            val activeBase = segments.last().baseOffset
            val tailRes = store.read(topic, partition, fetchOffset = activeBase, maxBytes = 65_536)
            assertTrue(tailRes.sizeInBytes > 0)
            val afterTailSnap = metrics.snapshot()
            assertTrue(afterTailSnap.use.tailReadLaneOps >= 1L)
            assertEquals(0L, afterTailSnap.use.historicalReadLaneOps)

            // Historical read on closed segment 0 -> historicalReadLaneOps
            val histRes = store.read(topic, partition, fetchOffset = LogOffset(0L), maxBytes = 256)
            assertTrue(histRes.sizeInBytes > 0)
            val afterHistSnap = metrics.snapshot()
            assertTrue(afterHistSnap.use.historicalReadLaneOps >= 1L)

            // Compaction on closed segments shares Historical Lane and completes cleanly
            val cleaner = LogCleaner(
                logStore = store,
                cleanupIntervalMs = 0L,
                cleanupPolicy = CleanupPolicy.COMPACT,
            )
            val summary = cleaner.runOnce()
            assertTrue(summary.compactedSegments >= 1)

            // Concurrent writes remain responsive
            val writeRes = (0..3).map { w ->
                async {
                    store.append(
                        topic = TopicName("lanes-fg-$w"),
                        partition = PartitionId(0),
                        rawRecordsBytes = TestLogFixtures.singleRecordBatch(value = "fg-$w"),
                    )
                }
            }.awaitAll()
            assertEquals(4, writeRes.size)
            assertTrue(metrics.snapshot().use.writeLaneOps > 0L)
        } finally {
            store.close()
        }
    }

    private class MutableClock(initialMs: Long) : Clock() {
        private var currentMs = initialMs
        fun advanceMs(deltaMs: Long) {
            currentMs += deltaMs
        }
        override fun getZone() = java.time.ZoneOffset.UTC
        override fun withZone(zone: java.time.ZoneId?) = this
        override fun instant(): java.time.Instant = java.time.Instant.ofEpochMilli(currentMs)
    }
}
