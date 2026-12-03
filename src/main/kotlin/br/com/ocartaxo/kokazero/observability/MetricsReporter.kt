package br.com.ocartaxo.kokazero.observability

import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch

private val logger = KotlinLogging.logger {}

/**
 * Periodic structured-concurrency reporter that logs RED/USE [BrokerMetricsSnapshot] summaries
 * at a fixed interval and terminates automatically when its parent [CoroutineScope] is cancelled.
 */
class MetricsReporter(
    private val brokerId: Int,
    private val metrics: BrokerMetrics,
    private val intervalMs: Long,
    private val onReport: ((BrokerMetricsSnapshot) -> Unit)? = null,
) {
    init {
        require(intervalMs > 0L) { "metrics reporter intervalMs must be positive, got: $intervalMs" }
    }

    fun launchIn(scope: CoroutineScope): Job =
        scope.launch(CoroutineName("koka-metrics-reporter-$brokerId")) {
            while (currentCoroutineContext().isActive) {
                delay(intervalMs)
                val snap = metrics.snapshot()
                onReport?.invoke(snap)
                logger.info { snap.formatSummary(brokerId = brokerId) }
            }
        }
}
