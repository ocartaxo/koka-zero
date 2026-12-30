package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.BrokerConfig
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.nio.file.Files
import java.nio.file.Path
import java.time.Clock
import java.util.Locale

private val logger = KotlinLogging.logger {}

/**
 * Point-in-time filesystem capacity sample for a monitored log directory.
 */
data class DiskUsageSnapshot(
    val totalBytes: Long,
    val usableBytes: Long,
) {
    val usedBytes: Long
        get() = (totalBytes - usableBytes).coerceAtLeast(0L)

    val usedPercent: Double
        get() = if (totalBytes <= 0L) 0.0 else (usedBytes.toDouble() / totalBytes.toDouble()) * 100.0
}

/**
 * Immutable preventive circuit breaker state exposed lock-free to `ProduceApi` and `LogCleaner`.
 */
data class DiskSpaceStatus(
    val totalBytes: Long,
    val usableBytes: Long,
    val usedPercent: Double,
    val thresholdPercent: Double,
    val tripped: Boolean,
    val sampledAtMs: Long,
)

/**
 * Abstraction for sampling disk usage (backed by `Files.getFileStore` in production and injectable in tests).
 */
fun interface DiskUsageProvider {
    fun sample(path: Path): DiskUsageSnapshot
}

object FileStoreDiskUsageProvider : DiskUsageProvider {
    override fun sample(path: Path): DiskUsageSnapshot {
        var current: Path? = path.toAbsolutePath().normalize()
        while (current != null && !Files.exists(current)) {
            current = current.parent
        }
        val existing = current ?: throw IllegalStateException("Cannot resolve existing filesystem ancestor for $path")
        val store = Files.getFileStore(existing)
        return DiskUsageSnapshot(
            totalBytes = store.totalSpace.coerceAtLeast(0L),
            usableBytes = store.usableSpace.coerceAtLeast(0L),
        )
    }
}

/**
 * Periodic cooperative monitor implementing a preventive disk circuit breaker (`disk.circuit.breaker.pct`).
 *
 * When disk usage reaches or exceeds [thresholdPercent], [isTripped] becomes `true` so `ProduceApi`
 * rejects user-topic appends with `KAFKA_STORAGE_ERROR (56)` while preserving internal KRaft/coordinator
 * topics and `LogCleaner` recovery paths.
 */
class DiskSpaceMonitor(
    private val monitoredDir: Path,
    val thresholdPercent: Double = BrokerConfig.DEFAULT_DISK_CIRCUIT_BREAKER_PCT,
    private val checkIntervalMs: Long = DEFAULT_CHECK_INTERVAL_MS,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val usageProvider: DiskUsageProvider = FileStoreDiskUsageProvider,
    private val clock: Clock = Clock.systemUTC(),
) {
    init {
        require(thresholdPercent.isFinite() && thresholdPercent in 0.0..100.0) {
            "thresholdPercent must be in 0.0..100.0, got: $thresholdPercent"
        }
        require(checkIntervalMs >= 0L) {
            "checkIntervalMs must be >= 0, got: $checkIntervalMs"
        }
    }

    private val _status = MutableStateFlow(
        DiskSpaceStatus(
            totalBytes = 0L,
            usableBytes = 0L,
            usedPercent = 0.0,
            thresholdPercent = thresholdPercent,
            tripped = false,
            sampledAtMs = 0L,
        ),
    )
    val status: StateFlow<DiskSpaceStatus> = _status.asStateFlow()

    @Volatile
    private var monitorJob: Job? = null

    fun currentStatus(): DiskSpaceStatus = _status.value

    fun isTripped(): Boolean = _status.value.tripped

    suspend fun refreshNow(): DiskSpaceStatus {
        val sample = withContext(ioDispatcher) {
            usageProvider.sample(monitoredDir)
        }
        val usedPct = sample.usedPercent
        val nowTripped = thresholdPercent > 0.0 && usedPct >= thresholdPercent
        val previousTripped = _status.value.tripped
        val updated = DiskSpaceStatus(
            totalBytes = sample.totalBytes,
            usableBytes = sample.usableBytes,
            usedPercent = usedPct,
            thresholdPercent = thresholdPercent,
            tripped = nowTripped,
            sampledAtMs = clock.millis(),
        )
        _status.value = updated

        if (!previousTripped && nowTripped) {
            logger.warn {
                "Disk circuit breaker TRIPPED on $monitoredDir: " +
                    "used=${"%.2f".format(Locale.ROOT, usedPct)}% >= threshold=${"%.2f".format(Locale.ROOT, thresholdPercent)}% " +
                    "(usable=${sample.usableBytes}B / total=${sample.totalBytes}B)"
            }
        } else if (previousTripped && !nowTripped) {
            logger.info {
                "Disk circuit breaker CLEARED on $monitoredDir: " +
                    "used=${"%.2f".format(Locale.ROOT, usedPct)}% < threshold=${"%.2f".format(Locale.ROOT, thresholdPercent)}%"
            }
        }
        return updated
    }

    fun start(scope: CoroutineScope) {
        if (thresholdPercent <= 0.0 || checkIntervalMs <= 0L) {
            logger.debug {
                "Periodic DiskSpaceMonitor disabled (thresholdPct=$thresholdPercent, intervalMs=$checkIntervalMs)"
            }
            return
        }
        if (monitorJob?.isActive == true) return

        monitorJob = scope.launch(CoroutineName("koka-disk-space-monitor")) {
            while (isActive) {
                try {
                    refreshNow()
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    logger.warn(e) { "Failed to sample disk usage for $monitoredDir: ${e.message}" }
                }
                delay(checkIntervalMs)
            }
        }
    }

    suspend fun stop() {
        val job = monitorJob
        monitorJob = null
        if (job != null) {
            job.cancelAndJoin()
        }
    }

    companion object {
        const val DEFAULT_CHECK_INTERVAL_MS: Long = 10_000L
    }
}
