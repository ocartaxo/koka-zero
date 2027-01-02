package br.com.ocartaxo.kokazero.observability

import br.com.ocartaxo.kokazero.protocol.ApiKey
import java.util.EnumMap
import java.util.Locale
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.LongAdder

/**
 * Immutable point-in-time RED (Rate, Errors, Duration) metrics snapshot for a single [ApiKey].
 */
data class ApiRedSnapshot(
    val apiKey: ApiKey,
    val requests: Long,
    val errors: Long,
    val totalLatencyNanos: Long,
    val maxLatencyNanos: Long,
) {
    val avgLatencyMs: Double
        get() = if (requests == 0L) 0.0 else (totalLatencyNanos.toDouble() / requests.toDouble()) / NANOS_PER_MILLI

    val maxLatencyMs: Double
        get() = maxLatencyNanos.toDouble() / NANOS_PER_MILLI

    companion object {
        private const val NANOS_PER_MILLI: Double = 1_000_000.0
    }
}

/**
 * Immutable point-in-time USE (Utilization, Saturation, Errors) metrics snapshot for TCP and disk I/O resources.
 */
data class UseMetricsSnapshot(
    val activeConnections: Long,
    val peakConnections: Long,
    val totalConnectionsAccepted: Long,
    val bytesRead: Long,
    val bytesWritten: Long,
    val protocolErrors: Long,
    val storageBytesAppended: Long,
    val storageBytesRead: Long,
    val truncatedTornBatches: Long = 0L,
    val storageFlushes: Long = 0L,
    val storageFlushedBatches: Long = 0L,
    val slowlorisTimeouts: Long = 0L,
    val idleConnectionClosures: Long = 0L,
    val rejectedConnections: Long = 0L,
    val writeLaneOps: Long = 0L,
    val tailReadLaneOps: Long = 0L,
    val historicalReadLaneOps: Long = 0L,
    val historicalIoThrottledOps: Long = 0L,
    val historicalIoThrottleWaitMs: Long = 0L,
    val batchCacheHits: Long = 0L,
    val batchCacheMisses: Long = 0L,
    val batchCacheHitBytes: Long = 0L,
    val batchCacheEvictions: Long = 0L,
    val diskCircuitBreakerRejections: Long = 0L,
    val remoteSegmentsOffloaded: Long = 0L,
    val remoteSegmentsHydrated: Long = 0L,
    val remoteBytesOffloaded: Long = 0L,
    val remoteBytesHydrated: Long = 0L,
    val saslAuthSuccesses: Long = 0L,
    val saslAuthFailures: Long = 0L,
    val aclDenials: Long = 0L,
)

/**
 * Immutable point-in-time snapshot combining per-API RED metrics and broker-wide USE metrics.
 */
data class BrokerMetricsSnapshot(
    val redByApi: Map<ApiKey, ApiRedSnapshot>,
    val unknownApiRequests: Long,
    val use: UseMetricsSnapshot,
) {
    val truncatedTornBatches: Long
        get() = use.truncatedTornBatches

    fun formatSummary(brokerId: Int): String {
        val activeApis = redByApi.values
            .filter { it.requests > 0L }
            .joinToString(separator = ", ") { api ->
                String.format(
                    Locale.ROOT,
                    "%s(req=%d,err=%d,avgMs=%.2f,maxMs=%.2f)",
                    api.apiKey.name,
                    api.requests,
                    api.errors,
                    api.avgLatencyMs,
                    api.maxLatencyMs,
                )
            }
            .ifEmpty { "idle" }

        return "BrokerMetrics[brokerId=$brokerId | " +
            "USE: activeConn=${use.activeConnections}, peakConn=${use.peakConnections}, " +
            "accepted=${use.totalConnectionsAccepted}, netIn=${use.bytesRead}B, netOut=${use.bytesWritten}B, " +
            "diskWrite=${use.storageBytesAppended}B, diskRead=${use.storageBytesRead}B, " +
            "flushes=${use.storageFlushes}(batches=${use.storageFlushedBatches}), " +
            "slowlorisTimeout=${use.slowlorisTimeouts}, idleClose=${use.idleConnectionClosures}, " +
            "rejectedConn=${use.rejectedConnections}, " +
            "tornTrunc=${use.truncatedTornBatches}, " +
            "ioLanes(w=${use.writeLaneOps},tail=${use.tailReadLaneOps},hist=${use.historicalReadLaneOps},throttled=${use.historicalIoThrottledOps}/${use.historicalIoThrottleWaitMs}ms), " +
            "batchCache(hits=${use.batchCacheHits},misses=${use.batchCacheMisses},hitBytes=${use.batchCacheHitBytes}B,evict=${use.batchCacheEvictions}), " +
            "diskBreakerRej=${use.diskCircuitBreakerRejections}, " +
            "tiering(offload=${use.remoteSegmentsOffloaded}/${use.remoteBytesOffloaded}B,hydrate=${use.remoteSegmentsHydrated}/${use.remoteBytesHydrated}B), " +
            "security(saslOk=${use.saslAuthSuccesses},saslFail=${use.saslAuthFailures},aclDeny=${use.aclDenials}), " +
            "protoErr=${use.protocolErrors} | RED: $activeApis, unknownApiReq=$unknownApiRequests]"
    }
}

/**
 * Lock-free in-memory observability collector implementing **RED** (Rate, Errors, Duration per [ApiKey])
 * and **USE** (TCP connection saturation, network I/O throughput, storage I/O, and protocol errors) metrics.
 */
class BrokerMetrics {

    private val countersByApi: Map<ApiKey, ApiRedCounters> = EnumMap<ApiKey, ApiRedCounters>(ApiKey::class.java).apply {
        for (key in ApiKey.entries) {
            put(key, ApiRedCounters())
        }
    }

    private val unknownApiCounter = LongAdder()
    private val activeConnections = AtomicLong(0L)
    private val peakConnections = AtomicLong(0L)
    private val totalConnectionsAccepted = LongAdder()
    private val bytesRead = LongAdder()
    private val bytesWritten = LongAdder()
    private val protocolErrors = LongAdder()
    private val storageBytesAppended = LongAdder()
    private val storageBytesRead = LongAdder()
    private val truncatedTornBatches = LongAdder()
    private val storageFlushes = LongAdder()
    private val storageFlushedBatches = LongAdder()
    private val slowlorisTimeouts = LongAdder()
    private val idleConnectionClosures = LongAdder()
    private val rejectedConnections = LongAdder()
    private val writeLaneOps = LongAdder()
    private val tailReadLaneOps = LongAdder()
    private val historicalReadLaneOps = LongAdder()
    private val historicalIoThrottledOps = LongAdder()
    private val historicalIoThrottleWaitMs = LongAdder()
    private val batchCacheHits = LongAdder()
    private val batchCacheMisses = LongAdder()
    private val batchCacheHitBytes = LongAdder()
    private val batchCacheEvictions = LongAdder()
    private val diskCircuitBreakerRejections = LongAdder()
    private val remoteSegmentsOffloaded = LongAdder()
    private val remoteSegmentsHydrated = LongAdder()
    private val remoteBytesOffloaded = LongAdder()
    private val remoteBytesHydrated = LongAdder()
    private val saslAuthSuccesses = LongAdder()
    private val saslAuthFailures = LongAdder()
    private val aclDenials = LongAdder()

    fun recordApiCall(apiKey: ApiKey, durationNanos: Long, isError: Boolean) {
        val safeNanos = durationNanos.coerceAtLeast(0L)
        val bucket = countersByApi.getValue(apiKey)
        bucket.requests.increment()
        if (isError) {
            bucket.errors.increment()
        }
        bucket.totalLatencyNanos.add(safeNanos)
        bucket.maxLatencyNanos.accumulateAndGet(safeNanos, ::maxOf)
    }

    fun recordUnknownApiRequest(durationNanos: Long) {
        unknownApiCounter.increment()
        if (durationNanos >= 0L) {
            // Counted as an unsupported-API protocol interaction
        }
    }

    fun onConnectionOpened() {
        totalConnectionsAccepted.increment()
        val current = activeConnections.incrementAndGet()
        peakConnections.accumulateAndGet(current, ::maxOf)
    }

    fun onConnectionClosed() {
        activeConnections.updateAndGet { current -> (current - 1L).coerceAtLeast(0L) }
    }

    fun recordBytesRead(bytes: Int) {
        if (bytes > 0) {
            bytesRead.add(bytes.toLong())
        }
    }

    fun recordBytesWritten(bytes: Int) {
        if (bytes > 0) {
            bytesWritten.add(bytes.toLong())
        }
    }

    fun recordProtocolError() {
        protocolErrors.increment()
    }

    fun recordStorageWrite(bytes: Int) {
        if (bytes > 0) {
            storageBytesAppended.add(bytes.toLong())
        }
    }

    fun recordStorageRead(bytes: Int) {
        if (bytes > 0) {
            storageBytesRead.add(bytes.toLong())
        }
    }

    fun recordTruncatedTornBatch() {
        truncatedTornBatches.increment()
    }

    fun truncatedTornBatchesCount(): Long = truncatedTornBatches.sum()

    fun recordStorageFlush(batchCount: Int) {
        if (batchCount > 0) {
            storageFlushes.increment()
            storageFlushedBatches.add(batchCount.toLong())
        }
    }

    fun storageFlushesCount(): Long = storageFlushes.sum()

    fun recordSlowlorisTimeout() {
        slowlorisTimeouts.increment()
    }

    fun slowlorisTimeoutsCount(): Long = slowlorisTimeouts.sum()

    fun recordIdleConnectionClosure() {
        idleConnectionClosures.increment()
    }

    fun idleConnectionClosuresCount(): Long = idleConnectionClosures.sum()

    fun recordRejectedConnection() {
        rejectedConnections.increment()
    }

    fun rejectedConnectionsCount(): Long = rejectedConnections.sum()

    fun recordWriteLaneOp() {
        writeLaneOps.increment()
    }

    fun recordTailReadLaneOp() {
        tailReadLaneOps.increment()
    }

    fun recordHistoricalReadLaneOp() {
        historicalReadLaneOps.increment()
    }

    fun recordHistoricalIoThrottle(waitMs: Long) {
        if (waitMs > 0L) {
            historicalIoThrottledOps.increment()
            historicalIoThrottleWaitMs.add(waitMs)
        }
    }

    fun recordBatchCacheHit(bytes: Int) {
        batchCacheHits.increment()
        if (bytes > 0) {
            batchCacheHitBytes.add(bytes.toLong())
        }
    }

    fun recordBatchCacheMiss() {
        batchCacheMisses.increment()
    }

    fun recordBatchCacheEviction() {
        batchCacheEvictions.increment()
    }

    fun recordDiskCircuitBreakerRejection() {
        diskCircuitBreakerRejections.increment()
    }

    fun recordRemoteSegmentOffloaded(bytes: Long) {
        remoteSegmentsOffloaded.increment()
        if (bytes > 0L) {
            remoteBytesOffloaded.add(bytes)
        }
    }

    fun recordRemoteSegmentHydrated(bytes: Long) {
        remoteSegmentsHydrated.increment()
        if (bytes > 0L) {
            remoteBytesHydrated.add(bytes)
        }
    }

    fun recordSaslAuthSuccess() {
        saslAuthSuccesses.increment()
    }

    fun recordSaslAuthFailure() {
        saslAuthFailures.increment()
    }

    fun recordAclDenial() {
        aclDenials.increment()
    }

    fun snapshot(): BrokerMetricsSnapshot {
        val redMap = EnumMap<ApiKey, ApiRedSnapshot>(ApiKey::class.java)
        for ((key, counter) in countersByApi) {
            redMap[key] = ApiRedSnapshot(
                apiKey = key,
                requests = counter.requests.sum(),
                errors = counter.errors.sum(),
                totalLatencyNanos = counter.totalLatencyNanos.sum(),
                maxLatencyNanos = counter.maxLatencyNanos.get(),
            )
        }

        return BrokerMetricsSnapshot(
            redByApi = redMap,
            unknownApiRequests = unknownApiCounter.sum(),
            use = UseMetricsSnapshot(
                activeConnections = activeConnections.get(),
                peakConnections = peakConnections.get(),
                totalConnectionsAccepted = totalConnectionsAccepted.sum(),
                bytesRead = bytesRead.sum(),
                bytesWritten = bytesWritten.sum(),
                protocolErrors = protocolErrors.sum(),
                storageBytesAppended = storageBytesAppended.sum(),
                storageBytesRead = storageBytesRead.sum(),
                truncatedTornBatches = truncatedTornBatches.sum(),
                storageFlushes = storageFlushes.sum(),
                storageFlushedBatches = storageFlushedBatches.sum(),
                slowlorisTimeouts = slowlorisTimeouts.sum(),
                idleConnectionClosures = idleConnectionClosures.sum(),
                rejectedConnections = rejectedConnections.sum(),
                writeLaneOps = writeLaneOps.sum(),
                tailReadLaneOps = tailReadLaneOps.sum(),
                historicalReadLaneOps = historicalReadLaneOps.sum(),
                historicalIoThrottledOps = historicalIoThrottledOps.sum(),
                historicalIoThrottleWaitMs = historicalIoThrottleWaitMs.sum(),
                batchCacheHits = batchCacheHits.sum(),
                batchCacheMisses = batchCacheMisses.sum(),
                batchCacheHitBytes = batchCacheHitBytes.sum(),
                batchCacheEvictions = batchCacheEvictions.sum(),
                diskCircuitBreakerRejections = diskCircuitBreakerRejections.sum(),
                remoteSegmentsOffloaded = remoteSegmentsOffloaded.sum(),
                remoteSegmentsHydrated = remoteSegmentsHydrated.sum(),
                remoteBytesOffloaded = remoteBytesOffloaded.sum(),
                remoteBytesHydrated = remoteBytesHydrated.sum(),
                saslAuthSuccesses = saslAuthSuccesses.sum(),
                saslAuthFailures = saslAuthFailures.sum(),
                aclDenials = aclDenials.sum(),
            ),
        )
    }

    private class ApiRedCounters {
        val requests = LongAdder()
        val errors = LongAdder()
        val totalLatencyNanos = LongAdder()
        val maxLatencyNanos = AtomicLong(0L)
    }
}
