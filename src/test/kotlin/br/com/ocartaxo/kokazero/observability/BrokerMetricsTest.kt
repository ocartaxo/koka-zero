package br.com.ocartaxo.kokazero.observability

import br.com.ocartaxo.kokazero.protocol.ApiKey
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.plus
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@OptIn(ExperimentalCoroutinesApi::class)
class BrokerMetricsTest {

    @Test
    fun `tracks RED per-API metrics and USE resource metrics accurately under concurrency`() = runTest {
        val metrics = BrokerMetrics()

        // Concurrent Produce & Fetch metric recordings
        val workers = 20
        (1..workers).map { idx ->
            async {
                metrics.onConnectionOpened()
                metrics.recordBytesRead(128)
                metrics.recordApiCall(
                    apiKey = ApiKey.PRODUCE,
                    durationNanos = 1_000_000L * idx,
                    isError = idx % 5 == 0,
                )
                metrics.recordStorageWrite(64)
                metrics.recordBytesWritten(64)
                metrics.onConnectionClosed()
            }
        }.awaitAll()

        metrics.recordApiCall(apiKey = ApiKey.FETCH, durationNanos = 2_500_000L, isError = false)
        metrics.recordStorageRead(256)
        metrics.recordUnknownApiRequest(durationNanos = 100_000L)
        metrics.recordProtocolError()
        metrics.recordStorageFlush(5)
        metrics.recordSlowlorisTimeout()
        metrics.recordIdleConnectionClosure()
        metrics.recordRejectedConnection()
        metrics.recordWriteLaneOp()
        metrics.recordTailReadLaneOp()
        metrics.recordHistoricalReadLaneOp()
        metrics.recordHistoricalIoThrottle(15L)
        metrics.recordBatchCacheHit(512)
        metrics.recordBatchCacheMiss()
        metrics.recordBatchCacheEviction()
        metrics.recordDiskCircuitBreakerRejection()
        metrics.recordRemoteSegmentOffloaded(4096L)
        metrics.recordRemoteSegmentHydrated(4096L)
        metrics.recordSaslAuthSuccess()
        metrics.recordSaslAuthFailure()
        metrics.recordAclDenial()

        val snap = metrics.snapshot()

        // RED checks
        val produceRed = snap.redByApi.getValue(ApiKey.PRODUCE)
        assertEquals(20L, produceRed.requests)
        assertEquals(4L, produceRed.errors)
        assertEquals(20_000_000L, produceRed.maxLatencyNanos)
        assertTrue(produceRed.avgLatencyMs > 0.0)

        val fetchRed = snap.redByApi.getValue(ApiKey.FETCH)
        assertEquals(1L, fetchRed.requests)
        assertEquals(0L, fetchRed.errors)
        assertEquals(1L, snap.unknownApiRequests)

        // USE checks
        assertEquals(0L, snap.use.activeConnections)
        assertTrue(snap.use.peakConnections >= 1L)
        assertEquals(20L, snap.use.totalConnectionsAccepted)
        assertEquals(20L * 128L, snap.use.bytesRead)
        assertEquals(20L * 64L, snap.use.bytesWritten)
        assertEquals(20L * 64L, snap.use.storageBytesAppended)
        assertEquals(256L, snap.use.storageBytesRead)
        assertEquals(1L, snap.use.protocolErrors)
        assertEquals(1L, snap.use.storageFlushes)
        assertEquals(5L, snap.use.storageFlushedBatches)
        assertEquals(1L, snap.use.slowlorisTimeouts)
        assertEquals(1L, snap.use.idleConnectionClosures)
        assertEquals(1L, snap.use.rejectedConnections)
        assertEquals(1L, snap.use.writeLaneOps)
        assertEquals(1L, snap.use.tailReadLaneOps)
        assertEquals(1L, snap.use.historicalReadLaneOps)
        assertEquals(1L, snap.use.historicalIoThrottledOps)
        assertEquals(15L, snap.use.historicalIoThrottleWaitMs)
        assertEquals(1L, snap.use.batchCacheHits)
        assertEquals(1L, snap.use.batchCacheMisses)
        assertEquals(512L, snap.use.batchCacheHitBytes)
        assertEquals(1L, snap.use.batchCacheEvictions)
        assertEquals(1L, snap.use.diskCircuitBreakerRejections)
        assertEquals(1L, snap.use.remoteSegmentsOffloaded)
        assertEquals(1L, snap.use.remoteSegmentsHydrated)
        assertEquals(4096L, snap.use.remoteBytesOffloaded)
        assertEquals(4096L, snap.use.remoteBytesHydrated)
        assertEquals(1L, snap.use.saslAuthSuccesses)
        assertEquals(1L, snap.use.saslAuthFailures)
        assertEquals(1L, snap.use.aclDenials)

        val formatted = snap.formatSummary(brokerId = 0)
        assertTrue(formatted.contains("brokerId=0"))
        assertTrue(formatted.contains("PRODUCE"))
        assertTrue(formatted.contains("FETCH"))
        assertTrue(formatted.contains("slowlorisTimeout=1"))
        assertTrue(formatted.contains("idleClose=1"))
        assertTrue(formatted.contains("rejectedConn=1"))
        assertTrue(formatted.contains("ioLanes(w=1,tail=1,hist=1,throttled=1/15ms)"))
        assertTrue(formatted.contains("batchCache(hits=1,misses=1,hitBytes=512B,evict=1)"))
        assertTrue(formatted.contains("diskBreakerRej=1"))
        assertTrue(formatted.contains("tiering(offload=1/4096B,hydrate=1/4096B)"))
        assertTrue(formatted.contains("security(saslOk=1,saslFail=1,aclDeny=1)"))
    }

    @Test
    fun `periodic MetricsReporter emits snapshots on schedule and cancels cleanly with parent scope`() = runTest {
        val metrics = BrokerMetrics()
        metrics.recordApiCall(ApiKey.API_VERSIONS, durationNanos = 500_000L, isError = false)

        val emitted = mutableListOf<BrokerMetricsSnapshot>()
        val childJob = SupervisorJob()
        val reporterScope = this + childJob

        val reporterJob = MetricsReporter(
            brokerId = 3,
            metrics = metrics,
            intervalMs = 1_000L,
            onReport = { emitted.add(it) },
        ).launchIn(reporterScope)

        advanceTimeBy(3_500L)
        runCurrent()
        assertEquals(3, emitted.size)
        assertEquals(1L, emitted.last().redByApi.getValue(ApiKey.API_VERSIONS).requests)

        // Cancelling the parent job stops the periodic coroutine deterministically with zero further emissions
        childJob.cancelAndJoin()
        assertTrue(reporterJob.isCancelled || reporterJob.isCompleted)

        advanceTimeBy(5_000L)
        runCurrent()
        assertEquals(3, emitted.size)
    }
}
