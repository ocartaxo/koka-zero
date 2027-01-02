package br.com.ocartaxo.kokazero.admin

import br.com.ocartaxo.kokazero.coordinator.CoordinatorPartitionHealth
import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.coordinator.GroupLagSnapshot
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.raft.KRaftController
import br.com.ocartaxo.kokazero.raft.RaftRole
import br.com.ocartaxo.kokazero.replication.ReplicaManager
import br.com.ocartaxo.kokazero.security.SaslAuthCache
import br.com.ocartaxo.kokazero.storage.DiskSpaceMonitor
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.selector.SelectorManager
import io.ktor.network.sockets.InetSocketAddress
import io.ktor.network.sockets.ServerSocket
import io.ktor.network.sockets.Socket
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.cancel
import io.ktor.utils.io.readUTF8Line
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.net.URLDecoder
import java.nio.charset.StandardCharsets
import java.util.Locale
import java.util.concurrent.atomic.AtomicBoolean

private val logger = KotlinLogging.logger {}

/**
 * Lightweight, dependency-free HTTP/1.1 Admin server built on `ktor-network` (`java.base` compatible)
 * exposing:
 * - `GET /healthz` — broker liveness/readiness JSON (`200` / `503`)
 * - `GET /metrics` — Prometheus text exposition (`RED`, `USE`, `KRaft`, `ISR`, cache, security & `consumer_group_lag`)
 * - `GET /keda/groups/{groupId}[?topic=<name>]` — KEDA external scaler endpoint returning **HTTP `503`**
 *   during coordinator absence, election, failover, or partition loading to prevent false scale-down.
 */
class AdminHttpServer(
    private val host: String,
    private val port: Int,
    private val brokerId: Int,
    private val metrics: BrokerMetrics,
    private val kraftController: KRaftController,
    private val metadata: ClusterMetadata,
    private val replicaManager: ReplicaManager,
    private val groupCoordinator: GroupCoordinator,
    private val logStore: PartitionLogStore,
    private val diskSpaceMonitor: DiskSpaceMonitor,
    private val saslAuthCache: SaslAuthCache? = null,
    private val isReadyProvider: () -> Boolean = { true },
    parentJob: Job? = null,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val requestTimeoutMs: Long = DEFAULT_REQUEST_TIMEOUT_MS,
) {
    private val serverSupervisor = SupervisorJob(parentJob)
    private val serverScope = CoroutineScope(
        serverSupervisor + ioDispatcher + CoroutineName("koka-admin-http-$brokerId"),
    )
    private val started = AtomicBoolean(false)
    private val stopped = AtomicBoolean(false)

    @Volatile
    private var selectorManager: SelectorManager? = null

    @Volatile
    private var serverSocket: ServerSocket? = null

    @Volatile
    private var acceptJob: Job? = null

    val boundPort: Int
        get() {
            val socket = checkNotNull(serverSocket) { "AdminHttpServer has not been started yet" }
            val address = socket.localAddress as? InetSocketAddress
                ?: error("Unexpected socket address type: ${socket.localAddress}")
            return address.port
        }

    val isRunning: Boolean
        get() = started.get() && !stopped.get() && serverSupervisor.isActive

    suspend fun start() {
        check(started.compareAndSet(false, true)) { "AdminHttpServer is already started" }

        val selector = ActorSelectorManager(ioDispatcher)
        try {
            val bound = aSocket(selector).tcp().bind(InetSocketAddress(host, port))
            selectorManager = selector
            serverSocket = bound
            acceptJob = serverScope.launch(CoroutineName("koka-admin-accept-$brokerId")) {
                runAcceptLoop(bound)
            }
            logger.info { "AdminHttpServer listening on http://$host:$boundPort (brokerId=$brokerId)" }
        } catch (t: Throwable) {
            withContext(NonCancellable) {
                runCatching { serverSocket?.close() }
                runCatching { selector.close() }
                serverSupervisor.cancel()
            }
            throw t
        }
    }

    suspend fun stop() {
        if (!started.get() || !stopped.compareAndSet(false, true)) return
        withContext(NonCancellable) {
            runCatching { serverSocket?.close() }
            acceptJob?.cancel()
            serverSupervisor.cancelAndJoin()
            runCatching { selectorManager?.close() }
            logger.info { "AdminHttpServer stopped cleanly (brokerId=$brokerId)" }
        }
    }

    private suspend fun runAcceptLoop(bound: ServerSocket) {
        while (currentCoroutineContext().isActive) {
            val socket = try {
                bound.accept()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                if (!currentCoroutineContext().isActive || stopped.get()) break
                logger.warn(e) { "Transient error accepting Admin HTTP connection" }
                continue
            }
            serverScope.launch(CoroutineName("koka-admin-conn-$brokerId")) {
                handleConnection(socket)
            }
        }
    }

    private suspend fun handleConnection(socket: Socket) {
        val input = socket.openReadChannel()
        val output = socket.openWriteChannel(autoFlush = false)
        try {
            val requestLine = withTimeoutOrNull(requestTimeoutMs) {
                input.readUTF8Line(MAX_HEADER_LINE_LENGTH)
            } ?: return

            // Drain HTTP request headers until blank line
            var headerLines = 0
            while (headerLines < MAX_HEADERS_COUNT) {
                val line = withTimeoutOrNull(requestTimeoutMs) {
                    input.readUTF8Line(MAX_HEADER_LINE_LENGTH)
                } ?: break
                if (line.isEmpty()) break
                headerLines += 1
            }

            val parts = requestLine.split(' ')
            if (parts.size < 2) {
                writeResponse(output, HttpResponse(400, "Bad Request", CONTENT_TYPE_TEXT, "Malformed HTTP request\n"))
                return
            }
            val method = parts[0].uppercase(Locale.ROOT)
            val rawTarget = parts[1]

            if (method != "GET" && method != "HEAD") {
                writeResponse(output, HttpResponse(405, "Method Not Allowed", CONTENT_TYPE_TEXT, "Only GET/HEAD supported\n"))
                return
            }

            val path = rawTarget.substringBefore('?')
            val queryString = if ('?' in rawTarget) rawTarget.substringAfter('?') else ""
            val queryParams = runCatching { parseQueryParams(queryString) }.getOrElse {
                writeResponse(output, HttpResponse(400, "Bad Request", CONTENT_TYPE_JSON, """{"error":"invalid query string"}"""))
                return
            }

            val response = when {
                path == "/healthz" -> handleHealthz()
                path == "/metrics" -> handleMetrics()
                path.startsWith(KEDA_GROUPS_PREFIX) -> {
                    val encodedGroupId = path.removePrefix(KEDA_GROUPS_PREFIX).trim('/')
                    if (encodedGroupId.isEmpty() || '/' in encodedGroupId) {
                        HttpResponse(400, "Bad Request", CONTENT_TYPE_JSON, """{"error":"invalid groupId"}""")
                    } else {
                        val groupId = runCatching { URLDecoder.decode(encodedGroupId, StandardCharsets.UTF_8) }.getOrNull()
                        if (groupId.isNullOrEmpty()) {
                            HttpResponse(400, "Bad Request", CONTENT_TYPE_JSON, """{"error":"invalid groupId"}""")
                        } else {
                            handleKedaGroup(groupId, queryParams["topic"])
                        }
                    }
                }
                else -> HttpResponse(404, "Not Found", CONTENT_TYPE_TEXT, "Not Found\n")
            }

            val finalResponse = if (method == "HEAD") {
                response.copy(body = "", contentLengthOverride = response.body.encodeToByteArray().size)
            } else {
                response
            }
            writeResponse(output, finalResponse)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            logger.debug { "Admin HTTP connection closed: ${e.message}" }
        } finally {
            withContext(NonCancellable) {
                runCatching { input.cancel(null) }
                runCatching { output.cancel(null) }
                runCatching { socket.close() }
            }
        }
    }

    private fun handleHealthz(): HttpResponse {
        val ready = isReadyProvider() && !stopped.get()
        val raft = kraftController.currentStatus()
        val disk = diskSpaceMonitor.currentStatus()
        val status = if (ready) 200 else 503
        val reason = if (ready) "OK" else "Service Unavailable"
        val json = buildString {
            append('{')
            append("\"status\":\"").append(if (ready) "ok" else "unavailable").append("\",")
            append("\"brokerId\":").append(brokerId).append(',')
            append("\"raftRole\":\"").append(raft.role.name).append("\",")
            append("\"raftLeaderId\":").append(raft.leaderId ?: -1).append(',')
            append("\"diskCircuitBreakerTripped\":").append(disk.tripped)
            append('}')
        }
        return HttpResponse(status, reason, CONTENT_TYPE_JSON, json)
    }

    private suspend fun handleMetrics(): HttpResponse {
        val snap = metrics.snapshot()
        val use = snap.use
        val raft = kraftController.currentStatus()
        val liveBrokers = metadata.currentSnapshot().liveBrokers().size
        val isr = replicaManager.isrMetricsSnapshot()
        val cache = logStore.batchCacheMetricsSnapshot()
        val disk = diskSpaceMonitor.currentStatus()

        val sb = StringBuilder(4_096)

        // Build info & broker gauges
        sb.appendGauge("koka_broker_info", "Static KoKa Zero broker descriptor", 1, mapOf("broker_id" to brokerId.toString()))

        // RED metrics per API
        sb.append("# HELP koka_api_requests_total Total Kafka protocol requests handled per API key.\n")
        sb.append("# TYPE koka_api_requests_total counter\n")
        for ((apiKey, apiSnap) in snap.redByApi) {
            sb.append("koka_api_requests_total{api=\"").append(apiKey.name).append("\"} ").append(apiSnap.requests).append('\n')
        }
        sb.append("# HELP koka_api_errors_total Total Kafka protocol error responses per API key.\n")
        sb.append("# TYPE koka_api_errors_total counter\n")
        for ((apiKey, apiSnap) in snap.redByApi) {
            sb.append("koka_api_errors_total{api=\"").append(apiKey.name).append("\"} ").append(apiSnap.errors).append('\n')
        }
        sb.append("# HELP koka_api_latency_ms_avg Average request latency in milliseconds per API key.\n")
        sb.append("# TYPE koka_api_latency_ms_avg gauge\n")
        for ((apiKey, apiSnap) in snap.redByApi) {
            sb.append("koka_api_latency_ms_avg{api=\"").append(apiKey.name).append("\"} ")
                .append(formatDouble(apiSnap.avgLatencyMs)).append('\n')
        }
        sb.append("# HELP koka_api_latency_ms_max Max request latency in milliseconds per API key.\n")
        sb.append("# TYPE koka_api_latency_ms_max gauge\n")
        for ((apiKey, apiSnap) in snap.redByApi) {
            sb.append("koka_api_latency_ms_max{api=\"").append(apiKey.name).append("\"} ")
                .append(formatDouble(apiSnap.maxLatencyMs)).append('\n')
        }
        sb.appendCounter("koka_unknown_api_requests_total", "Requests for unrecognized Kafka API keys", snap.unknownApiRequests)

        // USE metrics
        sb.appendGauge("koka_active_connections", "Current active TCP client connections", use.activeConnections)
        sb.appendGauge("koka_peak_connections", "Peak concurrent TCP client connections", use.peakConnections)
        sb.appendCounter("koka_connections_accepted_total", "Total accepted TCP connections", use.totalConnectionsAccepted)
        sb.appendCounter("koka_connections_rejected_total", "Total rejected TCP connections", use.rejectedConnections)
        sb.appendCounter("koka_network_bytes_read_total", "Total bytes read from TCP clients", use.bytesRead)
        sb.appendCounter("koka_network_bytes_written_total", "Total bytes written to TCP clients", use.bytesWritten)
        sb.appendCounter("koka_protocol_errors_total", "Total malformed protocol/TLS errors", use.protocolErrors)
        sb.appendCounter("koka_slowloris_timeouts_total", "Connections closed due to frame/handshake timeout", use.slowlorisTimeouts)
        sb.appendCounter("koka_idle_connection_closures_total", "Connections closed due to idle timeout", use.idleConnectionClosures)
        sb.appendCounter("koka_storage_bytes_appended_total", "Total bytes appended to partition logs", use.storageBytesAppended)
        sb.appendCounter("koka_storage_bytes_read_total", "Total bytes read from partition logs", use.storageBytesRead)
        sb.appendCounter("koka_storage_flushes_total", "Total fsync/force calls performed", use.storageFlushes)
        sb.appendCounter("koka_storage_flushed_batches_total", "Total batches durably flushed", use.storageFlushedBatches)
        sb.appendCounter("koka_truncated_torn_batches_total", "Total torn batches auto-truncated during recovery", use.truncatedTornBatches)
        sb.appendCounter("koka_io_lane_ops_total", "Total disk I/O operations per cooperative lane", use.writeLaneOps, mapOf("lane" to "write"))
        sb.append("koka_io_lane_ops_total{lane=\"tail_read\"} ").append(use.tailReadLaneOps).append('\n')
        sb.append("koka_io_lane_ops_total{lane=\"historical_read\"} ").append(use.historicalReadLaneOps).append('\n')
        sb.appendCounter("koka_historical_io_throttled_ops_total", "Historical I/O ops throttled by bandwidth limiter", use.historicalIoThrottledOps)
        sb.appendCounter("koka_historical_io_throttle_wait_ms_total", "Cumulative wait time (ms) in historical I/O limiter", use.historicalIoThrottleWaitMs)
        sb.appendCounter("koka_disk_circuit_breaker_rejections_total", "User produce rejections caused by disk circuit breaker", use.diskCircuitBreakerRejections)
        sb.appendGauge("koka_disk_circuit_breaker_tripped", "1 when disk circuit breaker is tripped, 0 otherwise", if (disk.tripped) 1 else 0)
        sb.appendGauge("koka_disk_usage_percent", "Observed storage volume utilization percentage", disk.usedPercent)
        sb.appendCounter("koka_remote_segments_offloaded_total", "Total segments offloaded to remote tier storage", use.remoteSegmentsOffloaded)
        sb.appendCounter("koka_remote_segments_hydrated_total", "Total segments hydrated from remote tier storage", use.remoteSegmentsHydrated)
        sb.appendCounter("koka_remote_bytes_offloaded_total", "Total bytes offloaded to remote tier storage", use.remoteBytesOffloaded)
        sb.appendCounter("koka_remote_bytes_hydrated_total", "Total bytes hydrated from remote tier storage", use.remoteBytesHydrated)

        // Security metrics
        sb.appendCounter("koka_sasl_auth_success_total", "Total successful SASL authentications", use.saslAuthSuccesses)
        sb.appendCounter("koka_sasl_auth_failure_total", "Total failed SASL authentications", use.saslAuthFailures)
        sb.appendCounter("koka_acl_denials_total", "Total requests denied by ACL authorizer", use.aclDenials)
        if (saslAuthCache != null) {
            sb.appendGauge("koka_sasl_auth_cache_entries", "Current entries in SASL credential LRU cache", saslAuthCache.size())
            sb.appendCounter("koka_sasl_auth_cache_hits_total", "Hits in SASL credential LRU cache", saslAuthCache.hits())
            sb.appendCounter("koka_sasl_auth_cache_misses_total", "Misses in SASL credential LRU cache", saslAuthCache.misses())
            sb.appendCounter("koka_sasl_auth_cache_evictions_total", "Evictions in SASL credential LRU cache", saslAuthCache.evictions())
        }

        // KRaft metrics
        sb.appendGauge("koka_kraft_is_leader", "1 if this broker is the active KRaft controller leader", if (raft.role == RaftRole.LEADER) 1 else 0)
        sb.appendGauge("koka_kraft_term", "Current KRaft consensus term", raft.currentTerm)
        sb.appendGauge("koka_kraft_leader_id", "Current KRaft leader node ID (-1 if unknown)", raft.leaderId ?: -1)
        sb.appendGauge("koka_kraft_commit_index", "Highest committed KRaft log index", raft.commitIndex)
        sb.appendGauge("koka_kraft_last_applied", "Highest applied KRaft log index", raft.lastApplied)
        sb.appendGauge("koka_kraft_last_log_index", "Latest KRaft log index", raft.lastLogIndex)
        sb.appendGauge("koka_kraft_snapshot_last_index", "Last included index in latest metadata snapshot", raft.snapshotLastIndex)
        sb.appendGauge("koka_kraft_live_brokers", "Number of live unfenced brokers in cluster metadata", liveBrokers)

        // ISR / replication metrics
        sb.appendGauge("koka_led_partitions", "Number of partitions led by this broker", isr.ledPartitions)
        sb.appendGauge("koka_under_replicated_partitions", "Led partitions with |ISR| < |replicas|", isr.underReplicatedPartitions)
        sb.appendGauge("koka_offline_partitions", "Cluster partitions without an active leader", isr.offlinePartitions)
        sb.appendGauge("koka_active_follower_workers", "Active grouped follower replication workers", isr.activeFollowerWorkers)

        // HotBatchCache metrics
        sb.appendGauge("koka_batch_cache_used_bytes", "Current bytes stored in HotBatchCache", cache.usedBytes)
        sb.appendGauge("koka_batch_cache_max_bytes", "Configured byte budget of HotBatchCache", cache.maxBytes)
        sb.appendGauge("koka_batch_cache_entries", "Current batch entries in HotBatchCache", cache.entries)
        sb.appendCounter("koka_batch_cache_hits_total", "HotBatchCache sequential read hits", use.batchCacheHits)
        sb.appendCounter("koka_batch_cache_misses_total", "HotBatchCache sequential read misses", use.batchCacheMisses)
        sb.appendCounter("koka_batch_cache_hit_bytes_total", "Bytes served from HotBatchCache without disk read", use.batchCacheHitBytes)
        sb.appendCounter("koka_batch_cache_evictions_total", "Batches evicted from HotBatchCache", use.batchCacheEvictions)

        // Consumer group lag (for groups owned by this coordinator)
        val groupIds = groupCoordinator.knownGroupIds().sortedBy { it.value }
        var emittedLagHeader = false
        for (gid in groupIds) {
            val lagSnap = groupCoordinator.computeGroupLag(gid)
            if (lagSnap.coordinatorState != CoordinatorPartitionHealth.ACTIVE) continue
            for (part in lagSnap.partitions) {
                if (!emittedLagHeader) {
                    sb.append("# HELP consumer_group_lag Committed offset lag per consumer group topic partition.\n")
                    sb.append("# TYPE consumer_group_lag gauge\n")
                    emittedLagHeader = true
                }
                sb.append("consumer_group_lag{group=\"")
                    .append(escapeLabel(lagSnap.groupId))
                    .append("\",topic=\"")
                    .append(escapeLabel(part.topic))
                    .append("\",partition=\"")
                    .append(part.partition)
                    .append("\"} ")
                    .append(part.lag)
                    .append('\n')
            }
        }

        return HttpResponse(200, "OK", CONTENT_TYPE_PROMETHEUS, sb.toString())
    }

    private suspend fun handleKedaGroup(groupId: String, topicFilter: String?): HttpResponse {
        val snap: GroupLagSnapshot = groupCoordinator.computeGroupLag(
            groupId = GroupId(groupId),
            topicFilter = topicFilter,
        )
        val isAvailable = snap.coordinatorState == CoordinatorPartitionHealth.ACTIVE
        val statusCode = if (isAvailable) 200 else 503
        val reasonPhrase = if (isAvailable) "OK" else "Service Unavailable"

        val json = buildString {
            append('{')
            append("\"groupId\":\"").append(escapeJson(snap.groupId)).append("\",")
            append("\"coordinatorState\":\"").append(snap.coordinatorState.name).append("\",")
            append("\"leaderBrokerId\":").append(snap.leaderBrokerId ?: -1).append(',')
            append("\"totalLag\":").append(snap.totalLag).append(',')
            append("\"partitions\":[")
            snap.partitions.forEachIndexed { idx, p ->
                if (idx > 0) append(',')
                append('{')
                append("\"topic\":\"").append(escapeJson(p.topic)).append("\",")
                append("\"partition\":").append(p.partition).append(',')
                append("\"committedOffset\":").append(p.committedOffset).append(',')
                append("\"highWatermark\":").append(p.highWatermark).append(',')
                append("\"lag\":").append(p.lag)
                append('}')
            }
            append("]}")
        }
        return HttpResponse(statusCode, reasonPhrase, CONTENT_TYPE_JSON, json)
    }

    private suspend fun writeResponse(output: io.ktor.utils.io.ByteWriteChannel, response: HttpResponse) {
        val bodyBytes = response.body.encodeToByteArray()
        val contentLength = response.contentLengthOverride ?: bodyBytes.size
        val header = buildString {
            append("HTTP/1.1 ").append(response.statusCode).append(' ').append(response.reasonPhrase).append("\r\n")
            append("Content-Type: ").append(response.contentType).append("\r\n")
            append("Content-Length: ").append(contentLength).append("\r\n")
            append("Connection: close\r\n")
            append("\r\n")
        }.encodeToByteArray()

        output.writeFully(header, 0, header.size)
        if (bodyBytes.isNotEmpty()) {
            output.writeFully(bodyBytes, 0, bodyBytes.size)
        }
        output.flush()
    }

    private fun parseQueryParams(queryString: String): Map<String, String> {
        if (queryString.isBlank()) return emptyMap()
        val out = LinkedHashMap<String, String>()
        for (pair in queryString.split('&')) {
            val eqIdx = pair.indexOf('=')
            if (eqIdx <= 0) continue
            val k = URLDecoder.decode(pair.substring(0, eqIdx), StandardCharsets.UTF_8)
            val v = URLDecoder.decode(pair.substring(eqIdx + 1), StandardCharsets.UTF_8)
            out[k] = v
        }
        return out
    }

    private fun StringBuilder.appendGauge(
        name: String,
        help: String,
        value: Number,
        labels: Map<String, String> = emptyMap(),
    ) {
        append("# HELP ").append(name).append(' ').append(help).append('\n')
        append("# TYPE ").append(name).append(" gauge\n")
        append(name)
        appendLabels(labels)
        append(' ')
        append(if (value is Double) formatDouble(value) else value.toString())
        append('\n')
    }

    private fun StringBuilder.appendCounter(
        name: String,
        help: String,
        value: Long,
        labels: Map<String, String> = emptyMap(),
    ) {
        append("# HELP ").append(name).append(' ').append(help).append('\n')
        append("# TYPE ").append(name).append(" counter\n")
        append(name)
        appendLabels(labels)
        append(' ').append(value).append('\n')
    }

    private fun StringBuilder.appendLabels(labels: Map<String, String>) {
        if (labels.isEmpty()) return
        append('{')
        var first = true
        for ((k, v) in labels) {
            if (!first) append(',')
            append(k).append("=\"").append(escapeLabel(v)).append('"')
            first = false
        }
        append('}')
    }

    private fun formatDouble(value: Double): String =
        if (value.isFinite()) String.format(Locale.ROOT, "%.4f", value) else "0"

    private fun escapeLabel(raw: String): String =
        raw.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n")

    private fun escapeJson(raw: String): String = buildString(raw.length) {
        for (ch in raw) {
            when (ch) {
                '\\' -> append("\\\\")
                '"' -> append("\\\"")
                '\n' -> append("\\n")
                '\r' -> append("\\r")
                '\t' -> append("\\t")
                else -> append(ch)
            }
        }
    }

    private data class HttpResponse(
        val statusCode: Int,
        val reasonPhrase: String,
        val contentType: String,
        val body: String,
        val contentLengthOverride: Int? = null,
    )

    companion object {
        private const val KEDA_GROUPS_PREFIX = "/keda/groups/"
        private const val CONTENT_TYPE_PROMETHEUS = "text/plain; version=0.0.4; charset=utf-8"
        private const val CONTENT_TYPE_JSON = "application/json; charset=utf-8"
        private const val CONTENT_TYPE_TEXT = "text/plain; charset=utf-8"
        private const val MAX_HEADER_LINE_LENGTH = 4_096
        private const val MAX_HEADERS_COUNT = 64
        const val DEFAULT_REQUEST_TIMEOUT_MS: Long = 5_000L
    }
}
