package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import java.time.Clock
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.ceil

/**
 * Cooperative disk I/O isolation isolating foreground writes, tail reads, and historical/compaction I/O
 * onto dedicated bounded dispatchers and semaphores with optional token-bucket bandwidth throttling.
 *
 * Guarantees:
 * - No nested lane permits: each `with*Lane` acquires at most one semaphore permit.
 * - Zero OS-thread blocking during throttling: `CooperativeBandwidthLimiter` suspends with `delay(...)`
 *   outside its `synchronized` state lock.
 */
class IoLanes(
    baseIoDispatcher: CoroutineDispatcher = Dispatchers.IO,
    val writeParallelism: Int = DEFAULT_WRITE_PARALLELISM,
    val tailReadConcurrency: Int = DEFAULT_TAIL_READ_CONCURRENCY,
    val historicalReadConcurrency: Int = DEFAULT_HISTORICAL_READ_CONCURRENCY,
    val historicalIoMaxMbps: Double = BrokerConfig.DEFAULT_HISTORICAL_IO_MAX_MBPS,
    private val metrics: BrokerMetrics? = null,
    clock: Clock = Clock.systemUTC(),
) {
    init {
        require(writeParallelism >= 1) { "writeParallelism must be >= 1, got: $writeParallelism" }
        require(tailReadConcurrency >= 1) { "tailReadConcurrency must be >= 1, got: $tailReadConcurrency" }
        require(historicalReadConcurrency >= 1) {
            "historicalReadConcurrency must be >= 1, got: $historicalReadConcurrency"
        }
        require(historicalIoMaxMbps.isFinite() && historicalIoMaxMbps >= 0.0) {
            "historicalIoMaxMbps must be finite and >= 0.0, got: $historicalIoMaxMbps"
        }
    }

    val writeDispatcher: CoroutineDispatcher =
        runCatching { baseIoDispatcher.limitedParallelism(writeParallelism) }.getOrElse { baseIoDispatcher }

    val tailReadDispatcher: CoroutineDispatcher =
        runCatching { baseIoDispatcher.limitedParallelism(tailReadConcurrency) }.getOrElse { baseIoDispatcher }

    val historicalReadDispatcher: CoroutineDispatcher =
        runCatching { baseIoDispatcher.limitedParallelism(historicalReadConcurrency) }.getOrElse { baseIoDispatcher }

    private val tailReadSemaphore = Semaphore(tailReadConcurrency)
    private val historicalReadSemaphore = Semaphore(historicalReadConcurrency)

    private val activeTailReadsCount = AtomicInteger(0)
    private val activeHistoricalReadsCount = AtomicInteger(0)

    private val historicalBandwidthLimiter: CooperativeBandwidthLimiter? =
        if (historicalIoMaxMbps > 0.0) {
            CooperativeBandwidthLimiter(
                maxMbps = historicalIoMaxMbps,
                clock = clock,
                metrics = metrics,
            )
        } else {
            null
        }

    fun activeTailReads(): Int = activeTailReadsCount.get()

    fun activeHistoricalReads(): Int = activeHistoricalReadsCount.get()

    suspend fun <T> withWriteLane(block: suspend () -> T): T {
        metrics?.recordWriteLaneOp()
        return withContext(writeDispatcher) {
            block()
        }
    }

    suspend fun <T> withTailReadLane(block: suspend () -> T): T =
        tailReadSemaphore.withPermit {
            metrics?.recordTailReadLaneOp()
            activeTailReadsCount.incrementAndGet()
            try {
                withContext(tailReadDispatcher) {
                    block()
                }
            } finally {
                activeTailReadsCount.decrementAndGet()
            }
        }

    suspend fun <T> withHistoricalReadLane(block: suspend () -> T): T =
        historicalReadSemaphore.withPermit {
            metrics?.recordHistoricalReadLaneOp()
            activeHistoricalReadsCount.incrementAndGet()
            try {
                withContext(historicalReadDispatcher) {
                    block()
                }
            } finally {
                activeHistoricalReadsCount.decrementAndGet()
            }
        }

    suspend fun throttleHistoricalBytes(bytes: Long) {
        if (bytes <= 0L) return
        historicalBandwidthLimiter?.consume(bytes)
    }

    companion object {
        val DEFAULT_WRITE_PARALLELISM: Int = maxOf(2, Runtime.getRuntime().availableProcessors())
        val DEFAULT_TAIL_READ_CONCURRENCY: Int = maxOf(4, Runtime.getRuntime().availableProcessors() * 2)
        val DEFAULT_HISTORICAL_READ_CONCURRENCY: Int = maxOf(1, Runtime.getRuntime().availableProcessors() / 4)
    }
}

/**
 * Lock-free-suspension cooperative token bucket limiting historical read and compaction I/O throughput.
 */
internal class CooperativeBandwidthLimiter(
    maxMbps: Double,
    private val clock: Clock,
    private val metrics: BrokerMetrics? = null,
) {
    private val lock = Any()
    private val bytesPerMs: Double = (maxMbps * BYTES_PER_MIB) / MILLIS_PER_SECOND
    private val burstBytes: Double = (bytesPerMs * BURST_WINDOW_MS).coerceIn(MIN_BURST_BYTES, MAX_BURST_BYTES)

    private var availableTokens: Double = burstBytes
    private var lastRefillMs: Long = clock.millis()

    suspend fun consume(bytes: Long) {
        if (bytes <= 0L) return
        val waitMs = synchronized(lock) {
            val nowMs = clock.millis()
            val elapsedMs = (nowMs - lastRefillMs).coerceAtLeast(0L)
            if (elapsedMs > 0L) {
                availableTokens = minOf(burstBytes, availableTokens + elapsedMs.toDouble() * bytesPerMs)
                lastRefillMs = nowMs
            }

            availableTokens -= bytes.toDouble()
            if (availableTokens >= 0.0) {
                0L
            } else {
                val deficit = -availableTokens
                ceil(deficit / bytesPerMs).toLong().coerceAtLeast(1L)
            }
        }

        if (waitMs > 0L) {
            metrics?.recordHistoricalIoThrottle(waitMs)
            delay(waitMs)
        }
    }

    companion object {
        private const val BYTES_PER_MIB: Double = 1_048_576.0
        private const val MILLIS_PER_SECOND: Double = 1_000.0
        private const val BURST_WINDOW_MS: Double = 100.0
        private const val MIN_BURST_BYTES: Double = 16_384.0
        private const val MAX_BURST_BYTES: Double = 1_048_576.0
    }
}
