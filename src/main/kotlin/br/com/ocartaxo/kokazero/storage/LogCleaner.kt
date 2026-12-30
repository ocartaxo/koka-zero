package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.config.CleanupPolicy
import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.time.Clock

private val logger = KotlinLogging.logger {}

/**
 * Immutable summary of a single retention and/or log compaction pass.
 */
data class LogCleanupSummary(
    val inspectedPartitions: Int,
    val deletedSegments: Int,
    val compactedSegments: Int,
    val persistedProducerFloors: Int = 0,
    val offloadedSegments: Int = 0,
)

/**
 * Structured coroutine scheduler managing asynchronous temporal/spatial segment retention (`delete`)
 * and key-based log compaction (`compact`) across closed partition segments.
 */
class LogCleaner(
    private val logStore: PartitionLogStore,
    private val retentionMs: Long = BrokerConfig.DEFAULT_RETENTION_MS,
    private val retentionBytes: Long = BrokerConfig.DEFAULT_RETENTION_BYTES,
    private val cleanupIntervalMs: Long = BrokerConfig.DEFAULT_LOG_CLEANUP_INTERVAL_MS,
    private val cleanupPolicy: CleanupPolicy = BrokerConfig.DEFAULT_CLEANUP_POLICY,
    private val clock: Clock = Clock.systemUTC(),
    private val topicPolicyOverride: (TopicName) -> CleanupPolicy? = ::defaultInternalTopicPolicy,
    private val remoteTierMinAgeMs: Long = BrokerConfig.DEFAULT_REMOTE_STORAGE_MIN_AGE_MS,
    private val diskSpaceMonitor: DiskSpaceMonitor? = null,
) {
    private val runMutex = Mutex()

    @Volatile
    private var scheduledJob: Job? = null

    fun start(scope: CoroutineScope) {
        if (cleanupIntervalMs <= 0L) {
            logger.debug { "Periodic LogCleaner disabled (log.cleanup.interval.ms=$cleanupIntervalMs)" }
            return
        }
        if (scheduledJob?.isActive == true) return

        scheduledJob = scope.launch(CoroutineName("koka-log-cleaner")) {
            logger.info {
                "Started structured LogCleaner (intervalMs=$cleanupIntervalMs, policy=${cleanupPolicy.configValue}, " +
                    "retentionMs=$retentionMs, retentionBytes=$retentionBytes)"
            }
            while (isActive) {
                delay(cleanupIntervalMs)
                try {
                    runOnce()
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    logger.warn(e) { "Unexpected error during background LogCleaner pass: ${e.message}" }
                }
            }
        }
    }

    suspend fun stop() {
        val job = scheduledJob
        scheduledJob = null
        if (job != null) {
            job.cancelAndJoin()
        }
    }

    /**
     * Executes a single deterministic cleanup pass across all user partitions:
     * 1. Time-based retention (`retention.ms`, if policy includes `delete`)
     * 2. Key-based log compaction (if policy includes `compact`)
     * 3. Size-based retention (`retention.bytes`, if policy includes `delete`)
     */
    suspend fun runOnce(): LogCleanupSummary = runMutex.withLock {
        val partitions = logStore.knownTopicPartitions()
        var inspected = 0
        var totalDeleted = 0
        var totalCompacted = 0
        var totalFloorUpdates = 0
        var totalOffloaded = 0
        val nowMs = clock.millis()

        for (tp in partitions) {
            if (tp.topic == ClusterMetadata.METADATA_TOPIC) {
                continue
            }
            inspected += 1
            val effectivePolicy = topicPolicyOverride(tp.topic) ?: cleanupPolicy
            val floorBefore = logStore.loadProducerFloor(tp.topic, tp.partition)

            if (effectivePolicy.isDelete && retentionMs >= 0L) {
                totalDeleted += logStore.deleteTimeExpiredClosedSegments(
                    topic = tp.topic,
                    partition = tp.partition,
                    retentionMs = retentionMs,
                    nowMs = nowMs,
                )
            }

            if (effectivePolicy.isCompact) {
                totalCompacted += logStore.compactClosedSegments(
                    topic = tp.topic,
                    partition = tp.partition,
                )
            }

            if (effectivePolicy.isDelete && retentionBytes >= 0L) {
                totalDeleted += logStore.deleteSizeExceededClosedSegments(
                    topic = tp.topic,
                    partition = tp.partition,
                    retentionBytes = retentionBytes,
                )
            }

            if (logStore.hasRemoteTierStore() && !TransactionCoordinator.isInternalTopic(tp.topic) && !effectivePolicy.isCompact) {
                val effectiveOffloadAgeMs = when {
                    diskSpaceMonitor?.isTripped() == true -> 0L
                    remoteTierMinAgeMs >= 0L -> remoteTierMinAgeMs
                    else -> null
                }
                if (effectiveOffloadAgeMs != null) {
                    totalOffloaded += logStore.offloadEligibleClosedSegments(
                        topic = tp.topic,
                        partition = tp.partition,
                        minAgeMs = effectiveOffloadAgeMs,
                        nowMs = nowMs,
                    )
                }
            }

            val floorAfter = logStore.loadProducerFloor(tp.topic, tp.partition)
            if (floorAfter != null && floorAfter != floorBefore) {
                totalFloorUpdates += 1
            }
        }

        LogCleanupSummary(
            inspectedPartitions = inspected,
            deletedSegments = totalDeleted,
            compactedSegments = totalCompacted,
            persistedProducerFloors = totalFloorUpdates,
            offloadedSegments = totalOffloaded,
        )
    }

    companion object {
        internal fun defaultInternalTopicPolicy(topic: TopicName): CleanupPolicy? = when (topic) {
            GroupCoordinator.CONSUMER_OFFSETS_TOPIC,
            TransactionCoordinator.TRANSACTION_STATE_TOPIC,
            -> CleanupPolicy.COMPACT
            else -> null
        }
    }
}
