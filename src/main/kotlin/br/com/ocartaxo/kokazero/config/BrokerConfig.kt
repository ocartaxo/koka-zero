package br.com.ocartaxo.kokazero.config

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.util.Properties

/**
 * Durability flush policy for partition log appends.
 */
enum class FlushMode(val configValue: String) {
    NONE("none"),
    GROUP("group"),
    IMMEDIATE("immediate"),
    ;

    companion object {
        fun parse(raw: String): FlushMode = when (raw.trim().lowercase()) {
            "none" -> NONE
            "group" -> GROUP
            "immediate" -> IMMEDIATE
            else -> throw IllegalArgumentException(
                "Property 'flush.mode' must be 'none', 'group', or 'immediate', got: '$raw'",
            )
        }
    }
}

/**
 * Segment cleanup policy controlling asynchronous retention and/or key-based log compaction.
 */
enum class CleanupPolicy(
    val configValue: String,
    val isDelete: Boolean,
    val isCompact: Boolean,
) {
    DELETE(configValue = "delete", isDelete = true, isCompact = false),
    COMPACT(configValue = "compact", isDelete = false, isCompact = true),
    DELETE_AND_COMPACT(configValue = "delete,compact", isDelete = true, isCompact = true),
    ;

    companion object {
        fun parse(raw: String): CleanupPolicy {
            val tokens = raw.split(',')
                .map { it.trim().lowercase() }
                .filter { it.isNotEmpty() }
                .toSet()

            if (tokens.isEmpty() || tokens.any { it != "delete" && it != "compact" }) {
                throw IllegalArgumentException(
                    "Property 'cleanup.policy' must be 'delete', 'compact', or 'delete,compact', got: '$raw'",
                )
            }
            val hasDelete = "delete" in tokens
            val hasCompact = "compact" in tokens
            return when {
                hasDelete && hasCompact -> DELETE_AND_COMPACT
                hasCompact -> COMPACT
                else -> DELETE
            }
        }
    }
}

/**
 * Single KRaft controller quorum voter endpoint (`<nodeId>@<host>:<port>`).
 */
data class QuorumVoter(
    val nodeId: Int,
    val host: String,
    val port: Int,
) {
    init {
        require(nodeId >= 0) { "Voter node.id must be >= 0, got: $nodeId" }
        require(host.isNotBlank()) { "Voter host must not be blank for node $nodeId" }
        require(port in 1..65_535) { "Voter port must be in 1..65535 for node $nodeId, got: $port" }
    }

    override fun toString(): String = "$nodeId@$host:$port"

    companion object {
        fun parseList(raw: String): List<QuorumVoter> {
            val trimmed = raw.trim()
            if (trimmed.isEmpty()) return emptyList()

            val entries = trimmed.split(',')
                .map { it.trim() }
                .filter { it.isNotEmpty() }

            if (entries.isEmpty()) {
                throw IllegalArgumentException(
                    "Property 'controller.quorum.voters' must contain valid '<id>@<host>:<port>' entries, got: '$raw'",
                )
            }

            val seenIds = HashSet<Int>(entries.size)
            return entries.map { token ->
                val atIdx = token.indexOf('@')
                val colonIdx = token.lastIndexOf(':')
                if (atIdx <= 0 || colonIdx <= atIdx + 1 || colonIdx >= token.lastIndex) {
                    throw IllegalArgumentException(
                        "Invalid controller.quorum.voters entry '$token': expected '<nodeId>@<host>:<port>'",
                    )
                }
                val id = token.substring(0, atIdx).trim().toIntOrNull()
                    ?: throw IllegalArgumentException("Invalid voter nodeId in '$token'")
                val host = token.substring(atIdx + 1, colonIdx).trim()
                val port = token.substring(colonIdx + 1).trim().toIntOrNull()
                    ?: throw IllegalArgumentException("Invalid voter port in '$token'")
                if (!seenIds.add(id)) {
                    throw IllegalArgumentException("Duplicate voter nodeId=$id in controller.quorum.voters")
                }
                QuorumVoter(nodeId = id, host = host, port = port)
            }
        }
    }
}

/**
 * Named advertised broker listener endpoint (`<NAME>://<host>:<port>`).
 */
data class AdvertisedListener(
    val listenerName: String,
    val host: String,
    val port: Int,
) {
    init {
        require(listenerName.isNotBlank()) { "Advertised listener name must not be blank" }
        require(host.isNotBlank()) { "Advertised listener host must not be blank for '$listenerName'" }
        require(port in 0..65_535) {
            "Advertised listener port must be in 0..65535 for '$listenerName', got: $port"
        }
    }

    override fun toString(): String = "$listenerName://$host:$port"

    companion object {
        fun parseList(raw: String): List<AdvertisedListener> {
            val trimmed = raw.trim()
            if (trimmed.isEmpty()) return emptyList()

            val tokens = trimmed.split(',')
                .map { it.trim() }
                .filter { it.isNotEmpty() }

            if (tokens.isEmpty()) {
                throw IllegalArgumentException(
                    "Property 'advertised.listeners' must contain valid '<NAME>://<host>:<port>' entries, got: '$raw'",
                )
            }

            val seenNames = HashSet<String>(tokens.size)
            return tokens.map { token ->
                val schemeIdx = token.indexOf("://")
                val name: String
                val hostPort: String
                if (schemeIdx > 0) {
                    name = token.substring(0, schemeIdx).trim().uppercase()
                    hostPort = token.substring(schemeIdx + 3).trim()
                } else {
                    throw IllegalArgumentException(
                        "Invalid advertised.listeners entry '$token': expected '<LISTENER>://<host>:<port>'",
                    )
                }
                val colonIdx = hostPort.lastIndexOf(':')
                if (colonIdx <= 0 || colonIdx >= hostPort.lastIndex) {
                    throw IllegalArgumentException(
                        "Invalid advertised.listeners host:port in '$token': expected '<LISTENER>://<host>:<port>'",
                    )
                }
                val host = hostPort.substring(0, colonIdx).trim()
                val port = hostPort.substring(colonIdx + 1).trim().toIntOrNull()
                    ?: throw IllegalArgumentException("Invalid port in advertised.listeners entry '$token'")

                if (!seenNames.add(name)) {
                    throw IllegalArgumentException("Duplicate listener name '$name' in advertised.listeners")
                }
                AdvertisedListener(listenerName = name, host = host, port = port)
            }
        }
    }
}

/**
 * Immutable broker configuration with fail-fast invariant checks.
 *
 * Precedence order when loaded via [load]:
 * `Defaults < server.properties < Environment Variables < CLI arguments`
 */
data class BrokerConfig(
    val brokerId: Int = DEFAULT_BROKER_ID,
    val host: String = DEFAULT_HOST,
    val port: Int = DEFAULT_PORT,
    val logDir: Path = DEFAULT_LOG_DIR,
    val maxRequestBytes: Int = DEFAULT_MAX_REQUEST_BYTES,
    val flushOnProduce: Boolean = DEFAULT_FLUSH_ON_PRODUCE,
    val metricsReportIntervalMs: Long = DEFAULT_METRICS_REPORT_INTERVAL_MS,
    val segmentBytes: Int = DEFAULT_SEGMENT_BYTES,
    val indexIntervalBytes: Int = DEFAULT_INDEX_INTERVAL_BYTES,
    val retentionMs: Long = DEFAULT_RETENTION_MS,
    val retentionBytes: Long = DEFAULT_RETENTION_BYTES,
    val logCleanupIntervalMs: Long = DEFAULT_LOG_CLEANUP_INTERVAL_MS,
    val cleanupPolicy: CleanupPolicy = DEFAULT_CLEANUP_POLICY,
    val offsetsTopicNumPartitions: Int = DEFAULT_OFFSETS_TOPIC_NUM_PARTITIONS,
    val offsetsTopicReplicationFactor: Short = DEFAULT_OFFSETS_TOPIC_REPLICATION_FACTOR,
    val groupMinSessionTimeoutMs: Int = DEFAULT_GROUP_MIN_SESSION_TIMEOUT_MS,
    val groupMaxSessionTimeoutMs: Int = DEFAULT_GROUP_MAX_SESSION_TIMEOUT_MS,
    val groupInitialRebalanceDelayMs: Int = DEFAULT_GROUP_INITIAL_REBALANCE_DELAY_MS,
    val transactionStateLogNumPartitions: Int = DEFAULT_TRANSACTION_STATE_LOG_NUM_PARTITIONS,
    val transactionStateLogReplicationFactor: Short = DEFAULT_TRANSACTION_STATE_LOG_REPLICATION_FACTOR,
    val transactionMaxTimeoutMs: Int = DEFAULT_TRANSACTION_MAX_TIMEOUT_MS,
    val nodeId: Int = brokerId,
    val controllerQuorumVoters: List<QuorumVoter> = emptyList(),
    val advertisedListeners: List<AdvertisedListener> = emptyList(),
    val interBrokerListenerName: String = DEFAULT_INTER_BROKER_LISTENER_NAME,
    val metadataMaxRecordsBetweenSnapshots: Int = DEFAULT_METADATA_MAX_RECORDS_BETWEEN_SNAPSHOTS,
    val logMaxOpenFiles: Int = DEFAULT_LOG_MAX_OPEN_FILES,
    val flushMode: FlushMode = if (flushOnProduce) FlushMode.IMMEDIATE else FlushMode.NONE,
    val flushGroupMaxBatches: Int = DEFAULT_FLUSH_GROUP_MAX_BATCHES,
    val flushGroupLingerMs: Long = DEFAULT_FLUSH_GROUP_LINGER_MS,
    val maxConnections: Int = DEFAULT_MAX_CONNECTIONS,
    val queuedMaxRequestBytes: Long = maxOf(DEFAULT_QUEUED_MAX_REQUEST_BYTES, maxRequestBytes.toLong()),
    val connectionsMaxIdleMs: Long = DEFAULT_CONNECTIONS_MAX_IDLE_MS,
    val requestFrameTimeoutMs: Long = DEFAULT_REQUEST_FRAME_TIMEOUT_MS,
    val leaderImbalanceCheckIntervalMs: Long = DEFAULT_LEADER_IMBALANCE_CHECK_INTERVAL_MS,
    val historicalIoMaxMbps: Double = DEFAULT_HISTORICAL_IO_MAX_MBPS,
    val logBatchCacheBytes: Long = DEFAULT_LOG_BATCH_CACHE_BYTES,
    val diskCircuitBreakerPct: Double = DEFAULT_DISK_CIRCUIT_BREAKER_PCT,
    val remoteStorageLocalDir: Path? = null,
    val remoteStorageMinAgeMs: Long = DEFAULT_REMOTE_STORAGE_MIN_AGE_MS,
) {
    init {
        require(brokerId >= 0) {
            "broker.id must be non-negative, got: $brokerId"
        }
        require(nodeId >= 0) {
            "node.id must be non-negative, got: $nodeId"
        }
        require(nodeId == brokerId) {
            "node.id ($nodeId) must match broker.id ($brokerId)"
        }
        require(host.isNotBlank()) {
            "host.name must not be blank"
        }
        require(port in 0..MAX_TCP_PORT) {
            "port must be in 0..$MAX_TCP_PORT (0 selects an ephemeral port), got: $port"
        }
        require(logDir.toString().isNotBlank()) {
            "log.dirs must not be blank"
        }
        require(maxRequestBytes in MIN_REQUEST_BYTES..MAX_REQUEST_BYTES) {
            "max.request.size must be in $MIN_REQUEST_BYTES..$MAX_REQUEST_BYTES bytes, got: $maxRequestBytes"
        }
        require(metricsReportIntervalMs >= 0L) {
            "metrics.report.interval.ms must be >= 0 (0 disables periodic logging), got: $metricsReportIntervalMs"
        }
        require(segmentBytes >= MIN_SEGMENT_BYTES) {
            "segment.bytes must be >= $MIN_SEGMENT_BYTES bytes, got: $segmentBytes"
        }
        require(indexIntervalBytes >= 0) {
            "index.interval.bytes must be >= 0, got: $indexIntervalBytes"
        }
        require(retentionMs >= UNLIMITED_RETENTION) {
            "retention.ms must be >= $UNLIMITED_RETENTION (-1 disables time retention), got: $retentionMs"
        }
        require(retentionBytes >= UNLIMITED_RETENTION) {
            "retention.bytes must be >= $UNLIMITED_RETENTION (-1 disables size retention), got: $retentionBytes"
        }
        require(logCleanupIntervalMs >= 0L) {
            "log.cleanup.interval.ms must be >= 0 (0 disables periodic cleanup), got: $logCleanupIntervalMs"
        }
        require(offsetsTopicNumPartitions in 1..MAX_OFFSETS_TOPIC_PARTITIONS) {
            "offsets.topic.num.partitions must be in 1..$MAX_OFFSETS_TOPIC_PARTITIONS, got: $offsetsTopicNumPartitions"
        }
        require(offsetsTopicReplicationFactor in 1..MAX_INTERNAL_TOPIC_REPLICATION_FACTOR) {
            "offsets.topic.replication.factor must be in 1..$MAX_INTERNAL_TOPIC_REPLICATION_FACTOR, got: $offsetsTopicReplicationFactor"
        }
        require(groupMinSessionTimeoutMs > 0) {
            "group.min.session.timeout.ms must be > 0, got: $groupMinSessionTimeoutMs"
        }
        require(groupMaxSessionTimeoutMs >= groupMinSessionTimeoutMs) {
            "group.max.session.timeout.ms ($groupMaxSessionTimeoutMs) must be >= group.min.session.timeout.ms ($groupMinSessionTimeoutMs)"
        }
        require(groupInitialRebalanceDelayMs >= 0) {
            "group.initial.rebalance.delay.ms must be >= 0, got: $groupInitialRebalanceDelayMs"
        }
        require(transactionStateLogNumPartitions in 1..MAX_TRANSACTION_STATE_LOG_PARTITIONS) {
            "transaction.state.log.num.partitions must be in 1..$MAX_TRANSACTION_STATE_LOG_PARTITIONS, got: $transactionStateLogNumPartitions"
        }
        require(transactionStateLogReplicationFactor in 1..MAX_INTERNAL_TOPIC_REPLICATION_FACTOR) {
            "transaction.state.log.replication.factor must be in 1..$MAX_INTERNAL_TOPIC_REPLICATION_FACTOR, got: $transactionStateLogReplicationFactor"
        }
        require(transactionMaxTimeoutMs > 0) {
            "transaction.max.timeout.ms must be > 0, got: $transactionMaxTimeoutMs"
        }
        require(controllerQuorumVoters.map { it.nodeId }.distinct().size == controllerQuorumVoters.size) {
            "controller.quorum.voters must not contain duplicate voter node IDs"
        }
        require(interBrokerListenerName.isNotBlank()) {
            "inter.broker.listener.name must not be blank"
        }
        if (advertisedListeners.isNotEmpty()) {
            require(advertisedListeners.map { it.listenerName.uppercase() }.distinct().size == advertisedListeners.size) {
                "advertised.listeners must not contain duplicate listener names"
            }
            require(advertisedListeners.any { it.listenerName.equals(interBrokerListenerName, ignoreCase = true) }) {
                "inter.broker.listener.name '$interBrokerListenerName' was not found in advertised.listeners: $advertisedListeners"
            }
        }
        require(metadataMaxRecordsBetweenSnapshots >= 1) {
            "metadata.max.records.between.snapshots must be >= 1, got: $metadataMaxRecordsBetweenSnapshots"
        }
        require(logMaxOpenFiles >= 1) {
            "log.max.open.files must be >= 1, got: $logMaxOpenFiles"
        }
        require(flushGroupMaxBatches >= 1) {
            "flush.group.max.batches must be >= 1, got: $flushGroupMaxBatches"
        }
        require(flushGroupLingerMs >= 0L) {
            "flush.group.linger.ms must be >= 0, got: $flushGroupLingerMs"
        }
        require(maxConnections >= 1) {
            "max.connections must be >= 1, got: $maxConnections"
        }
        require(queuedMaxRequestBytes >= maxRequestBytes.toLong()) {
            "queued.max.request.bytes ($queuedMaxRequestBytes) must be >= max.request.size ($maxRequestBytes)"
        }
        require(connectionsMaxIdleMs > 0L) {
            "connections.max.idle.ms must be > 0, got: $connectionsMaxIdleMs"
        }
        require(requestFrameTimeoutMs > 0L) {
            "request.frame.timeout.ms must be > 0, got: $requestFrameTimeoutMs"
        }
        require(leaderImbalanceCheckIntervalMs >= 0L) {
            "leader.imbalance.check.interval.ms must be >= 0, got: $leaderImbalanceCheckIntervalMs"
        }
        require(historicalIoMaxMbps.isFinite() && historicalIoMaxMbps >= 0.0) {
            "historical.io.max.mbps must be finite and >= 0.0 (0 disables throttling), got: $historicalIoMaxMbps"
        }
        require(logBatchCacheBytes >= 0L) {
            "log.batch.cache.bytes must be >= 0 (0 disables HotBatchCache), got: $logBatchCacheBytes"
        }
        require(diskCircuitBreakerPct.isFinite() && diskCircuitBreakerPct in 0.0..100.0) {
            "disk.circuit.breaker.pct must be in 0.0..100.0 (0 disables circuit breaker), got: $diskCircuitBreakerPct"
        }
        if (remoteStorageLocalDir != null) {
            require(remoteStorageLocalDir.toString().isNotBlank()) {
                "remote.storage.local.dir must not be blank when specified"
            }
        }
        require(remoteStorageMinAgeMs >= UNLIMITED_RETENTION) {
            "remote.storage.min.age.ms must be >= $UNLIMITED_RETENTION (-1 disables auto-offload), got: $remoteStorageMinAgeMs"
        }
    }

    /**
     * Resolves the effective advertised `(host, port)` for client or inter-broker traffic,
     * substituting [boundPort] when the configured listener port is `0`.
     */
    fun resolveAdvertisedEndpoint(
        boundPort: Int,
        preferredListenerName: String = interBrokerListenerName,
    ): Pair<String, Int> {
        val matched = advertisedListeners.firstOrNull {
            it.listenerName.equals(preferredListenerName, ignoreCase = true)
        } ?: advertisedListeners.firstOrNull()

        return if (matched != null) {
            val effectivePort = if (matched.port == 0) boundPort else matched.port
            matched.host to effectivePort
        } else {
            val fallbackHost = if (host == "0.0.0.0") "127.0.0.1" else host
            val effectivePort = if (boundPort > 0) boundPort else port
            fallbackHost to effectivePort
        }
    }

    companion object {
        const val DEFAULT_BROKER_ID: Int = 0
        const val DEFAULT_HOST: String = "0.0.0.0"
        const val DEFAULT_PORT: Int = 9092
        const val DEFAULT_MAX_REQUEST_BYTES: Int = 1_048_576 // 1 MiB
        const val DEFAULT_FLUSH_ON_PRODUCE: Boolean = false
        const val DEFAULT_METRICS_REPORT_INTERVAL_MS: Long = 60_000L
        const val DEFAULT_SEGMENT_BYTES: Int = 1_073_741_824 // 1 GiB
        const val DEFAULT_INDEX_INTERVAL_BYTES: Int = 4_096 // 4 KiB
        const val DEFAULT_RETENTION_MS: Long = 604_800_000L // 7 days
        const val DEFAULT_RETENTION_BYTES: Long = -1L // unlimited
        const val DEFAULT_LOG_CLEANUP_INTERVAL_MS: Long = 300_000L // 5 minutes
        val DEFAULT_CLEANUP_POLICY: CleanupPolicy = CleanupPolicy.DELETE
        const val DEFAULT_OFFSETS_TOPIC_NUM_PARTITIONS: Int = 16
        const val DEFAULT_OFFSETS_TOPIC_REPLICATION_FACTOR: Short = 3
        const val DEFAULT_GROUP_MIN_SESSION_TIMEOUT_MS: Int = 1_000
        const val DEFAULT_GROUP_MAX_SESSION_TIMEOUT_MS: Int = 1_800_000 // 30 minutes
        const val DEFAULT_GROUP_INITIAL_REBALANCE_DELAY_MS: Int = 0
        const val DEFAULT_TRANSACTION_STATE_LOG_NUM_PARTITIONS: Int = 8
        const val DEFAULT_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: Short = 3
        const val DEFAULT_TRANSACTION_MAX_TIMEOUT_MS: Int = 900_000 // 15 minutes
        const val DEFAULT_INTER_BROKER_LISTENER_NAME: String = "PLAINTEXT"
        const val DEFAULT_METADATA_MAX_RECORDS_BETWEEN_SNAPSHOTS: Int = 1_000
        const val DEFAULT_LOG_MAX_OPEN_FILES: Int = 256
        const val DEFAULT_FLUSH_GROUP_MAX_BATCHES: Int = 256
        const val DEFAULT_FLUSH_GROUP_LINGER_MS: Long = 0L
        const val DEFAULT_MAX_CONNECTIONS: Int = 1_024
        const val DEFAULT_QUEUED_MAX_REQUEST_BYTES: Long = 67_108_864L // 64 MiB
        const val DEFAULT_CONNECTIONS_MAX_IDLE_MS: Long = 600_000L // 10 minutes
        const val DEFAULT_REQUEST_FRAME_TIMEOUT_MS: Long = 30_000L // 30 seconds
        const val DEFAULT_LEADER_IMBALANCE_CHECK_INTERVAL_MS: Long = 300_000L // 5 minutes
        const val DEFAULT_HISTORICAL_IO_MAX_MBPS: Double = 0.0 // 0 = unlimited
        const val DEFAULT_LOG_BATCH_CACHE_BYTES: Long = 33_554_432L // 32 MiB
        const val DEFAULT_DISK_CIRCUIT_BREAKER_PCT: Double = 90.0 // 90% disk usage
        const val DEFAULT_REMOTE_STORAGE_MIN_AGE_MS: Long = -1L // disabled by default

        const val MIN_REQUEST_BYTES: Int = 16
        const val MAX_REQUEST_BYTES: Int = 104_857_600 // 100 MiB
        const val MIN_SEGMENT_BYTES: Int = 64
        const val UNLIMITED_RETENTION: Long = -1L
        const val MAX_OFFSETS_TOPIC_PARTITIONS: Int = 1_024
        const val MAX_TRANSACTION_STATE_LOG_PARTITIONS: Int = 1_024
        const val MAX_INTERNAL_TOPIC_REPLICATION_FACTOR: Int = 100
        private const val MAX_TCP_PORT: Int = 65_535

        val DEFAULT_LOG_DIR: Path = Paths.get("/tmp/koka-zero-logs").toAbsolutePath().normalize()

        private const val PROP_BROKER_ID = "broker.id"
        private const val PROP_NODE_ID = "node.id"
        private const val PROP_HOST = "host.name"
        private const val PROP_PORT = "port"
        private const val PROP_LOG_DIRS = "log.dirs"
        private const val PROP_MAX_REQUEST_SIZE = "max.request.size"
        private const val PROP_FLUSH_ON_PRODUCE = "flush.on.produce"
        private const val PROP_METRICS_INTERVAL_MS = "metrics.report.interval.ms"
        private const val PROP_SEGMENT_BYTES = "segment.bytes"
        private const val PROP_INDEX_INTERVAL_BYTES = "index.interval.bytes"
        private const val PROP_RETENTION_MS = "retention.ms"
        private const val PROP_RETENTION_BYTES = "retention.bytes"
        private const val PROP_LOG_CLEANUP_INTERVAL_MS = "log.cleanup.interval.ms"
        private const val PROP_CLEANUP_POLICY = "cleanup.policy"
        private const val PROP_OFFSETS_TOPIC_NUM_PARTITIONS = "offsets.topic.num.partitions"
        private const val PROP_OFFSETS_TOPIC_REPLICATION_FACTOR = "offsets.topic.replication.factor"
        private const val PROP_GROUP_MIN_SESSION_TIMEOUT_MS = "group.min.session.timeout.ms"
        private const val PROP_GROUP_MAX_SESSION_TIMEOUT_MS = "group.max.session.timeout.ms"
        private const val PROP_GROUP_INITIAL_REBALANCE_DELAY_MS = "group.initial.rebalance.delay.ms"
        private const val PROP_TRANSACTION_STATE_LOG_NUM_PARTITIONS = "transaction.state.log.num.partitions"
        private const val PROP_TRANSACTION_STATE_LOG_REPLICATION_FACTOR = "transaction.state.log.replication.factor"
        private const val PROP_TRANSACTION_MAX_TIMEOUT_MS = "transaction.max.timeout.ms"
        private const val PROP_CONTROLLER_QUORUM_VOTERS = "controller.quorum.voters"
        private const val PROP_ADVERTISED_LISTENERS = "advertised.listeners"
        private const val PROP_INTER_BROKER_LISTENER_NAME = "inter.broker.listener.name"
        private const val PROP_METADATA_MAX_RECORDS_BETWEEN_SNAPSHOTS = "metadata.max.records.between.snapshots"
        private const val PROP_LOG_MAX_OPEN_FILES = "log.max.open.files"
        private const val PROP_FLUSH_MODE = "flush.mode"
        private const val PROP_FLUSH_GROUP_MAX_BATCHES = "flush.group.max.batches"
        private const val PROP_FLUSH_GROUP_LINGER_MS = "flush.group.linger.ms"
        private const val PROP_MAX_CONNECTIONS = "max.connections"
        private const val PROP_QUEUED_MAX_REQUEST_BYTES = "queued.max.request.bytes"
        private const val PROP_CONNECTIONS_MAX_IDLE_MS = "connections.max.idle.ms"
        private const val PROP_REQUEST_FRAME_TIMEOUT_MS = "request.frame.timeout.ms"
        private const val PROP_LEADER_IMBALANCE_CHECK_INTERVAL_MS = "leader.imbalance.check.interval.ms"
        private const val PROP_HISTORICAL_IO_MAX_MBPS = "historical.io.max.mbps"
        private const val PROP_LOG_BATCH_CACHE_BYTES = "log.batch.cache.bytes"
        private const val PROP_DISK_CIRCUIT_BREAKER_PCT = "disk.circuit.breaker.pct"
        private const val PROP_REMOTE_STORAGE_LOCAL_DIR = "remote.storage.local.dir"
        private const val PROP_REMOTE_STORAGE_MIN_AGE_MS = "remote.storage.min.age.ms"

        private const val ENV_CONFIG_FILE = "KAFKA_CONFIG_FILE"

        private val ENV_TO_PROPERTY: Map<String, String> = mapOf(
            "KAFKA_BROKER_ID" to PROP_BROKER_ID,
            "KAFKA_NODE_ID" to PROP_NODE_ID,
            "KAFKA_HOST" to PROP_HOST,
            "KAFKA_PORT" to PROP_PORT,
            "KAFKA_LOG_DIRS" to PROP_LOG_DIRS,
            "KAFKA_MAX_REQUEST_SIZE" to PROP_MAX_REQUEST_SIZE,
            "KAFKA_FLUSH_ON_PRODUCE" to PROP_FLUSH_ON_PRODUCE,
            "KAFKA_METRICS_INTERVAL_MS" to PROP_METRICS_INTERVAL_MS,
            "KAFKA_SEGMENT_BYTES" to PROP_SEGMENT_BYTES,
            "KAFKA_INDEX_INTERVAL_BYTES" to PROP_INDEX_INTERVAL_BYTES,
            "KAFKA_RETENTION_MS" to PROP_RETENTION_MS,
            "KAFKA_RETENTION_BYTES" to PROP_RETENTION_BYTES,
            "KAFKA_LOG_CLEANUP_INTERVAL_MS" to PROP_LOG_CLEANUP_INTERVAL_MS,
            "KAFKA_CLEANUP_POLICY" to PROP_CLEANUP_POLICY,
            "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS" to PROP_OFFSETS_TOPIC_NUM_PARTITIONS,
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR" to PROP_OFFSETS_TOPIC_REPLICATION_FACTOR,
            "KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS" to PROP_GROUP_MIN_SESSION_TIMEOUT_MS,
            "KAFKA_GROUP_MAX_SESSION_TIMEOUT_MS" to PROP_GROUP_MAX_SESSION_TIMEOUT_MS,
            "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS" to PROP_GROUP_INITIAL_REBALANCE_DELAY_MS,
            "KAFKA_TRANSACTION_STATE_LOG_NUM_PARTITIONS" to PROP_TRANSACTION_STATE_LOG_NUM_PARTITIONS,
            "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR" to PROP_TRANSACTION_STATE_LOG_REPLICATION_FACTOR,
            "KAFKA_TRANSACTION_MAX_TIMEOUT_MS" to PROP_TRANSACTION_MAX_TIMEOUT_MS,
            "KAFKA_CONTROLLER_QUORUM_VOTERS" to PROP_CONTROLLER_QUORUM_VOTERS,
            "KAFKA_ADVERTISED_LISTENERS" to PROP_ADVERTISED_LISTENERS,
            "KAFKA_INTER_BROKER_LISTENER_NAME" to PROP_INTER_BROKER_LISTENER_NAME,
            "KAFKA_METADATA_MAX_RECORDS_BETWEEN_SNAPSHOTS" to PROP_METADATA_MAX_RECORDS_BETWEEN_SNAPSHOTS,
            "KAFKA_LOG_MAX_OPEN_FILES" to PROP_LOG_MAX_OPEN_FILES,
            "KAFKA_FLUSH_MODE" to PROP_FLUSH_MODE,
            "KAFKA_FLUSH_GROUP_MAX_BATCHES" to PROP_FLUSH_GROUP_MAX_BATCHES,
            "KAFKA_FLUSH_GROUP_LINGER_MS" to PROP_FLUSH_GROUP_LINGER_MS,
            "KAFKA_MAX_CONNECTIONS" to PROP_MAX_CONNECTIONS,
            "KAFKA_QUEUED_MAX_REQUEST_BYTES" to PROP_QUEUED_MAX_REQUEST_BYTES,
            "KAFKA_CONNECTIONS_MAX_IDLE_MS" to PROP_CONNECTIONS_MAX_IDLE_MS,
            "KAFKA_REQUEST_FRAME_TIMEOUT_MS" to PROP_REQUEST_FRAME_TIMEOUT_MS,
            "KAFKA_LEADER_IMBALANCE_CHECK_INTERVAL_MS" to PROP_LEADER_IMBALANCE_CHECK_INTERVAL_MS,
            "KAFKA_HISTORICAL_IO_MAX_MBPS" to PROP_HISTORICAL_IO_MAX_MBPS,
            "KAFKA_LOG_BATCH_CACHE_BYTES" to PROP_LOG_BATCH_CACHE_BYTES,
            "KAFKA_DISK_CIRCUIT_BREAKER_PCT" to PROP_DISK_CIRCUIT_BREAKER_PCT,
            "KAFKA_REMOTE_STORAGE_LOCAL_DIR" to PROP_REMOTE_STORAGE_LOCAL_DIR,
            "KAFKA_REMOTE_STORAGE_MIN_AGE_MS" to PROP_REMOTE_STORAGE_MIN_AGE_MS,
        )

        private val CLI_FLAG_TO_PROPERTY: Map<String, String> = mapOf(
            "--broker-id" to PROP_BROKER_ID,
            "--node-id" to PROP_NODE_ID,
            "--host" to PROP_HOST,
            "--port" to PROP_PORT,
            "--log-dirs" to PROP_LOG_DIRS,
            "--log-dir" to PROP_LOG_DIRS,
            "--max-request-size" to PROP_MAX_REQUEST_SIZE,
            "--flush-on-produce" to PROP_FLUSH_ON_PRODUCE,
            "--metrics-interval-ms" to PROP_METRICS_INTERVAL_MS,
            "--segment-bytes" to PROP_SEGMENT_BYTES,
            "--index-interval-bytes" to PROP_INDEX_INTERVAL_BYTES,
            "--retention-ms" to PROP_RETENTION_MS,
            "--retention-bytes" to PROP_RETENTION_BYTES,
            "--log-cleanup-interval-ms" to PROP_LOG_CLEANUP_INTERVAL_MS,
            "--cleanup-policy" to PROP_CLEANUP_POLICY,
            "--offsets-topic-num-partitions" to PROP_OFFSETS_TOPIC_NUM_PARTITIONS,
            "--offsets-topic-replication-factor" to PROP_OFFSETS_TOPIC_REPLICATION_FACTOR,
            "--group-min-session-timeout-ms" to PROP_GROUP_MIN_SESSION_TIMEOUT_MS,
            "--group-max-session-timeout-ms" to PROP_GROUP_MAX_SESSION_TIMEOUT_MS,
            "--group-initial-rebalance-delay-ms" to PROP_GROUP_INITIAL_REBALANCE_DELAY_MS,
            "--transaction-state-log-num-partitions" to PROP_TRANSACTION_STATE_LOG_NUM_PARTITIONS,
            "--transaction-state-log-replication-factor" to PROP_TRANSACTION_STATE_LOG_REPLICATION_FACTOR,
            "--transaction-max-timeout-ms" to PROP_TRANSACTION_MAX_TIMEOUT_MS,
            "--controller-quorum-voters" to PROP_CONTROLLER_QUORUM_VOTERS,
            "--advertised-listeners" to PROP_ADVERTISED_LISTENERS,
            "--inter-broker-listener-name" to PROP_INTER_BROKER_LISTENER_NAME,
            "--metadata-max-records-between-snapshots" to PROP_METADATA_MAX_RECORDS_BETWEEN_SNAPSHOTS,
            "--log-max-open-files" to PROP_LOG_MAX_OPEN_FILES,
            "--flush-mode" to PROP_FLUSH_MODE,
            "--flush-group-max-batches" to PROP_FLUSH_GROUP_MAX_BATCHES,
            "--flush-group-linger-ms" to PROP_FLUSH_GROUP_LINGER_MS,
            "--max-connections" to PROP_MAX_CONNECTIONS,
            "--queued-max-request-bytes" to PROP_QUEUED_MAX_REQUEST_BYTES,
            "--connections-max-idle-ms" to PROP_CONNECTIONS_MAX_IDLE_MS,
            "--request-frame-timeout-ms" to PROP_REQUEST_FRAME_TIMEOUT_MS,
            "--leader-imbalance-check-interval-ms" to PROP_LEADER_IMBALANCE_CHECK_INTERVAL_MS,
            "--historical-io-max-mbps" to PROP_HISTORICAL_IO_MAX_MBPS,
            "--log-batch-cache-bytes" to PROP_LOG_BATCH_CACHE_BYTES,
            "--disk-circuit-breaker-pct" to PROP_DISK_CIRCUIT_BREAKER_PCT,
            "--remote-storage-local-dir" to PROP_REMOTE_STORAGE_LOCAL_DIR,
            "--remote-storage-min-age-ms" to PROP_REMOTE_STORAGE_MIN_AGE_MS,
        )

        fun load(
            args: Array<String> = emptyArray(),
            env: Map<String, String> = System.getenv(),
        ): BrokerConfig {
            val parsedCli = parseCliArgs(args)
            val effectiveValues = mutableMapOf<String, String>()

            val configPath = parsedCli.configFile
                ?: env[ENV_CONFIG_FILE]?.takeIf { it.isNotBlank() }?.let(Paths::get)

            if (configPath != null) {
                val fileProps = readPropertiesFile(configPath)
                applyLayerWithNodeIdPrecedence(effectiveValues, fileProps)
            }

            val envLayer = linkedMapOf<String, String>()
            for ((envKey, propKey) in ENV_TO_PROPERTY) {
                val envValue = env[envKey]
                if (!envValue.isNullOrBlank()) {
                    envLayer[propKey] = envValue.trim()
                }
            }
            applyLayerWithNodeIdPrecedence(effectiveValues, envLayer)
            applyLayerWithNodeIdPrecedence(effectiveValues, parsedCli.overrides)

            return fromMap(effectiveValues)
        }

        fun fromProperties(properties: Properties): BrokerConfig =
            fromMap(properties.toTrimmedMap())

        private fun applyLayerWithNodeIdPrecedence(
            target: MutableMap<String, String>,
            layer: Map<String, String>,
        ) {
            val hasBroker = layer.containsKey(PROP_BROKER_ID)
            val hasNode = layer.containsKey(PROP_NODE_ID)
            if (hasBroker && !hasNode) {
                target.remove(PROP_NODE_ID)
            } else if (hasNode && !hasBroker) {
                target.remove(PROP_BROKER_ID)
            }

            val hasFlushMode = layer.containsKey(PROP_FLUSH_MODE)
            val hasFlushOnProduce = layer.containsKey(PROP_FLUSH_ON_PRODUCE)
            if (hasFlushMode && !hasFlushOnProduce) {
                target.remove(PROP_FLUSH_ON_PRODUCE)
            } else if (hasFlushOnProduce && !hasFlushMode) {
                target.remove(PROP_FLUSH_MODE)
            }

            target.putAll(layer)
        }

        private fun fromMap(values: Map<String, String>): BrokerConfig {
            val parsedBrokerId = values[PROP_BROKER_ID]?.let { parseIntProperty(PROP_BROKER_ID, it) }
            val parsedNodeId = values[PROP_NODE_ID]?.let { parseIntProperty(PROP_NODE_ID, it) }
            if (parsedBrokerId != null && parsedNodeId != null && parsedBrokerId != parsedNodeId) {
                throw IllegalArgumentException(
                    "Conflicting node identity: '$PROP_NODE_ID' ($parsedNodeId) != '$PROP_BROKER_ID' ($parsedBrokerId)",
                )
            }
            val effectiveId = parsedNodeId ?: parsedBrokerId ?: DEFAULT_BROKER_ID

            val host = values[PROP_HOST]?.trim() ?: DEFAULT_HOST

            val port = values[PROP_PORT]
                ?.let { parseIntProperty(PROP_PORT, it) }
                ?: DEFAULT_PORT

            val logDir = values[PROP_LOG_DIRS]
                ?.let(::parseLogDir)
                ?: DEFAULT_LOG_DIR

            val maxRequestBytes = values[PROP_MAX_REQUEST_SIZE]
                ?.let { parseIntProperty(PROP_MAX_REQUEST_SIZE, it) }
                ?: DEFAULT_MAX_REQUEST_BYTES

            val explicitFlushMode = values[PROP_FLUSH_MODE]?.let(FlushMode::parse)
            val explicitFlushOnProduce = values[PROP_FLUSH_ON_PRODUCE]
                ?.let { parseBooleanProperty(PROP_FLUSH_ON_PRODUCE, it) }

            val effectiveFlushMode = explicitFlushMode
                ?: when (explicitFlushOnProduce) {
                    true -> FlushMode.IMMEDIATE
                    false -> FlushMode.NONE
                    null -> FlushMode.NONE
                }
            val flushOnProduce = effectiveFlushMode != FlushMode.NONE

            val flushGroupMaxBatches = values[PROP_FLUSH_GROUP_MAX_BATCHES]
                ?.let { parseIntProperty(PROP_FLUSH_GROUP_MAX_BATCHES, it) }
                ?: DEFAULT_FLUSH_GROUP_MAX_BATCHES

            val flushGroupLingerMs = values[PROP_FLUSH_GROUP_LINGER_MS]
                ?.let { parseLongProperty(PROP_FLUSH_GROUP_LINGER_MS, it) }
                ?: DEFAULT_FLUSH_GROUP_LINGER_MS

            val maxConnections = values[PROP_MAX_CONNECTIONS]
                ?.let { parseIntProperty(PROP_MAX_CONNECTIONS, it) }
                ?: DEFAULT_MAX_CONNECTIONS

            val queuedMaxRequestBytes = values[PROP_QUEUED_MAX_REQUEST_BYTES]
                ?.let { parseLongProperty(PROP_QUEUED_MAX_REQUEST_BYTES, it) }
                ?: maxOf(DEFAULT_QUEUED_MAX_REQUEST_BYTES, maxRequestBytes.toLong())

            val connectionsMaxIdleMs = values[PROP_CONNECTIONS_MAX_IDLE_MS]
                ?.let { parseLongProperty(PROP_CONNECTIONS_MAX_IDLE_MS, it) }
                ?: DEFAULT_CONNECTIONS_MAX_IDLE_MS

            val requestFrameTimeoutMs = values[PROP_REQUEST_FRAME_TIMEOUT_MS]
                ?.let { parseLongProperty(PROP_REQUEST_FRAME_TIMEOUT_MS, it) }
                ?: DEFAULT_REQUEST_FRAME_TIMEOUT_MS

            val metricsIntervalMs = values[PROP_METRICS_INTERVAL_MS]
                ?.let { parseLongProperty(PROP_METRICS_INTERVAL_MS, it) }
                ?: DEFAULT_METRICS_REPORT_INTERVAL_MS

            val segmentBytes = values[PROP_SEGMENT_BYTES]
                ?.let { parseIntProperty(PROP_SEGMENT_BYTES, it) }
                ?: DEFAULT_SEGMENT_BYTES

            val indexIntervalBytes = values[PROP_INDEX_INTERVAL_BYTES]
                ?.let { parseIntProperty(PROP_INDEX_INTERVAL_BYTES, it) }
                ?: DEFAULT_INDEX_INTERVAL_BYTES

            val retentionMs = values[PROP_RETENTION_MS]
                ?.let { parseLongProperty(PROP_RETENTION_MS, it) }
                ?: DEFAULT_RETENTION_MS

            val retentionBytes = values[PROP_RETENTION_BYTES]
                ?.let { parseLongProperty(PROP_RETENTION_BYTES, it) }
                ?: DEFAULT_RETENTION_BYTES

            val logCleanupIntervalMs = values[PROP_LOG_CLEANUP_INTERVAL_MS]
                ?.let { parseLongProperty(PROP_LOG_CLEANUP_INTERVAL_MS, it) }
                ?: DEFAULT_LOG_CLEANUP_INTERVAL_MS

            val cleanupPolicy = values[PROP_CLEANUP_POLICY]
                ?.let(CleanupPolicy::parse)
                ?: DEFAULT_CLEANUP_POLICY

            val offsetsTopicNumPartitions = values[PROP_OFFSETS_TOPIC_NUM_PARTITIONS]
                ?.let { parseIntProperty(PROP_OFFSETS_TOPIC_NUM_PARTITIONS, it) }
                ?: DEFAULT_OFFSETS_TOPIC_NUM_PARTITIONS

            val offsetsTopicReplicationFactor = values[PROP_OFFSETS_TOPIC_REPLICATION_FACTOR]
                ?.let { parseIntProperty(PROP_OFFSETS_TOPIC_REPLICATION_FACTOR, it).toShort() }
                ?: DEFAULT_OFFSETS_TOPIC_REPLICATION_FACTOR

            val groupMinSessionTimeoutMs = values[PROP_GROUP_MIN_SESSION_TIMEOUT_MS]
                ?.let { parseIntProperty(PROP_GROUP_MIN_SESSION_TIMEOUT_MS, it) }
                ?: DEFAULT_GROUP_MIN_SESSION_TIMEOUT_MS

            val groupMaxSessionTimeoutMs = values[PROP_GROUP_MAX_SESSION_TIMEOUT_MS]
                ?.let { parseIntProperty(PROP_GROUP_MAX_SESSION_TIMEOUT_MS, it) }
                ?: DEFAULT_GROUP_MAX_SESSION_TIMEOUT_MS

            val groupInitialRebalanceDelayMs = values[PROP_GROUP_INITIAL_REBALANCE_DELAY_MS]
                ?.let { parseIntProperty(PROP_GROUP_INITIAL_REBALANCE_DELAY_MS, it) }
                ?: DEFAULT_GROUP_INITIAL_REBALANCE_DELAY_MS

            val transactionStateLogNumPartitions = values[PROP_TRANSACTION_STATE_LOG_NUM_PARTITIONS]
                ?.let { parseIntProperty(PROP_TRANSACTION_STATE_LOG_NUM_PARTITIONS, it) }
                ?: DEFAULT_TRANSACTION_STATE_LOG_NUM_PARTITIONS

            val transactionStateLogReplicationFactor = values[PROP_TRANSACTION_STATE_LOG_REPLICATION_FACTOR]
                ?.let { parseIntProperty(PROP_TRANSACTION_STATE_LOG_REPLICATION_FACTOR, it).toShort() }
                ?: DEFAULT_TRANSACTION_STATE_LOG_REPLICATION_FACTOR

            val transactionMaxTimeoutMs = values[PROP_TRANSACTION_MAX_TIMEOUT_MS]
                ?.let { parseIntProperty(PROP_TRANSACTION_MAX_TIMEOUT_MS, it) }
                ?: DEFAULT_TRANSACTION_MAX_TIMEOUT_MS

            val controllerQuorumVoters = values[PROP_CONTROLLER_QUORUM_VOTERS]
                ?.let(QuorumVoter::parseList)
                ?: emptyList()

            val advertisedListeners = values[PROP_ADVERTISED_LISTENERS]
                ?.let(AdvertisedListener::parseList)
                ?: emptyList()

            val interBrokerListenerName = values[PROP_INTER_BROKER_LISTENER_NAME]
                ?.trim()
                ?.uppercase()
                ?: DEFAULT_INTER_BROKER_LISTENER_NAME

            val metadataMaxRecordsBetweenSnapshots = values[PROP_METADATA_MAX_RECORDS_BETWEEN_SNAPSHOTS]
                ?.let { parseIntProperty(PROP_METADATA_MAX_RECORDS_BETWEEN_SNAPSHOTS, it) }
                ?: DEFAULT_METADATA_MAX_RECORDS_BETWEEN_SNAPSHOTS

            val logMaxOpenFiles = values[PROP_LOG_MAX_OPEN_FILES]
                ?.let { parseIntProperty(PROP_LOG_MAX_OPEN_FILES, it) }
                ?: DEFAULT_LOG_MAX_OPEN_FILES

            val leaderImbalanceCheckIntervalMs = values[PROP_LEADER_IMBALANCE_CHECK_INTERVAL_MS]
                ?.let { parseLongProperty(PROP_LEADER_IMBALANCE_CHECK_INTERVAL_MS, it) }
                ?: DEFAULT_LEADER_IMBALANCE_CHECK_INTERVAL_MS

            val historicalIoMaxMbps = values[PROP_HISTORICAL_IO_MAX_MBPS]
                ?.let { parseDoubleProperty(PROP_HISTORICAL_IO_MAX_MBPS, it) }
                ?: DEFAULT_HISTORICAL_IO_MAX_MBPS

            val logBatchCacheBytes = values[PROP_LOG_BATCH_CACHE_BYTES]
                ?.let { parseLongProperty(PROP_LOG_BATCH_CACHE_BYTES, it) }
                ?: DEFAULT_LOG_BATCH_CACHE_BYTES

            val diskCircuitBreakerPct = values[PROP_DISK_CIRCUIT_BREAKER_PCT]
                ?.let { parseDoubleProperty(PROP_DISK_CIRCUIT_BREAKER_PCT, it) }
                ?: DEFAULT_DISK_CIRCUIT_BREAKER_PCT

            val remoteStorageLocalDir = values[PROP_REMOTE_STORAGE_LOCAL_DIR]
                ?.trim()
                ?.takeIf { it.isNotEmpty() }
                ?.let { Paths.get(it).toAbsolutePath().normalize() }

            val remoteStorageMinAgeMs = values[PROP_REMOTE_STORAGE_MIN_AGE_MS]
                ?.let { parseLongProperty(PROP_REMOTE_STORAGE_MIN_AGE_MS, it) }
                ?: DEFAULT_REMOTE_STORAGE_MIN_AGE_MS

            return BrokerConfig(
                brokerId = effectiveId,
                host = host,
                port = port,
                logDir = logDir,
                maxRequestBytes = maxRequestBytes,
                flushOnProduce = flushOnProduce,
                metricsReportIntervalMs = metricsIntervalMs,
                segmentBytes = segmentBytes,
                indexIntervalBytes = indexIntervalBytes,
                retentionMs = retentionMs,
                retentionBytes = retentionBytes,
                logCleanupIntervalMs = logCleanupIntervalMs,
                cleanupPolicy = cleanupPolicy,
                offsetsTopicNumPartitions = offsetsTopicNumPartitions,
                offsetsTopicReplicationFactor = offsetsTopicReplicationFactor,
                groupMinSessionTimeoutMs = groupMinSessionTimeoutMs,
                groupMaxSessionTimeoutMs = groupMaxSessionTimeoutMs,
                groupInitialRebalanceDelayMs = groupInitialRebalanceDelayMs,
                transactionStateLogNumPartitions = transactionStateLogNumPartitions,
                transactionStateLogReplicationFactor = transactionStateLogReplicationFactor,
                transactionMaxTimeoutMs = transactionMaxTimeoutMs,
                nodeId = effectiveId,
                controllerQuorumVoters = controllerQuorumVoters,
                advertisedListeners = advertisedListeners,
                interBrokerListenerName = interBrokerListenerName,
                metadataMaxRecordsBetweenSnapshots = metadataMaxRecordsBetweenSnapshots,
                logMaxOpenFiles = logMaxOpenFiles,
                flushMode = effectiveFlushMode,
                flushGroupMaxBatches = flushGroupMaxBatches,
                flushGroupLingerMs = flushGroupLingerMs,
                maxConnections = maxConnections,
                queuedMaxRequestBytes = queuedMaxRequestBytes,
                connectionsMaxIdleMs = connectionsMaxIdleMs,
                requestFrameTimeoutMs = requestFrameTimeoutMs,
                leaderImbalanceCheckIntervalMs = leaderImbalanceCheckIntervalMs,
                historicalIoMaxMbps = historicalIoMaxMbps,
                logBatchCacheBytes = logBatchCacheBytes,
                diskCircuitBreakerPct = diskCircuitBreakerPct,
                remoteStorageLocalDir = remoteStorageLocalDir,
                remoteStorageMinAgeMs = remoteStorageMinAgeMs,
            )
        }

        private fun readPropertiesFile(path: Path): Map<String, String> {
            val normalized = path.toAbsolutePath().normalize()
            require(Files.exists(normalized) && Files.isRegularFile(normalized)) {
                "Configuration file does not exist or is not a regular file: $normalized"
            }
            val properties = Properties()
            Files.newBufferedReader(normalized).use { reader ->
                properties.load(reader)
            }
            return properties.toTrimmedMap()
        }

        private fun Properties.toTrimmedMap(): Map<String, String> = buildMap {
            for (name in stringPropertyNames()) {
                put(name, getProperty(name).trim())
            }
        }

        private fun parseLogDir(raw: String): Path {
            val firstEntry = raw.split(',')
                .map { it.trim() }
                .firstOrNull { it.isNotEmpty() }
                ?: throw IllegalArgumentException("Property '$PROP_LOG_DIRS' must contain at least one valid path")
            return Paths.get(firstEntry).toAbsolutePath().normalize()
        }

        private fun parseIntProperty(name: String, raw: String): Int =
            raw.trim().toIntOrNull()
                ?: throw IllegalArgumentException("Property '$name' must be a valid integer, got: '$raw'")

        private fun parseLongProperty(name: String, raw: String): Long =
            raw.trim().toLongOrNull()
                ?: throw IllegalArgumentException("Property '$name' must be a valid long integer, got: '$raw'")

        private fun parseDoubleProperty(name: String, raw: String): Double =
            raw.trim().toDoubleOrNull()
                ?: throw IllegalArgumentException("Property '$name' must be a valid decimal number, got: '$raw'")

        private fun parseBooleanProperty(name: String, raw: String): Boolean =
            when (raw.trim().lowercase()) {
                "true" -> true
                "false" -> false
                else -> throw IllegalArgumentException("Property '$name' must be 'true' or 'false', got: '$raw'")
            }

        private fun parseCliArgs(args: Array<String>): ParsedCliArgs {
            var configFile: Path? = null
            val overrides = linkedMapOf<String, String>()
            var index = 0

            fun assignConfigFile(rawPath: String) {
                require(rawPath.isNotBlank()) { "Configuration file path must not be blank" }
                require(configFile == null) { "Multiple configuration files specified on CLI" }
                configFile = Paths.get(rawPath.trim())
            }

            fun nextValue(flag: String): String {
                require(index + 1 < args.size) { "Missing value for CLI option '$flag'" }
                index += 1
                return args[index]
            }

            while (index < args.size) {
                val token = args[index]
                when {
                    token == "--config" -> assignConfigFile(nextValue(token))
                    token.startsWith("--config=") -> assignConfigFile(token.substringAfter('='))
                    token == "--override" -> {
                        val (key, value) = parseKeyValueOverride(nextValue(token))
                        overrides[key] = value
                    }
                    token.startsWith("--override=") -> {
                        val (key, value) = parseKeyValueOverride(token.substringAfter('='))
                        overrides[key] = value
                    }
                    token.startsWith("--") && '=' in token -> {
                        val flag = token.substringBefore('=')
                        val prop = CLI_FLAG_TO_PROPERTY[flag]
                            ?: throw IllegalArgumentException("Unknown CLI option: '$flag'")
                        overrides[prop] = token.substringAfter('=')
                    }
                    token.startsWith("--") -> {
                        val prop = CLI_FLAG_TO_PROPERTY[token]
                            ?: throw IllegalArgumentException("Unknown CLI option: '$token'")
                        overrides[prop] = nextValue(token)
                    }
                    else -> assignConfigFile(token)
                }
                index += 1
            }

            return ParsedCliArgs(configFile = configFile, overrides = overrides)
        }

        private fun parseKeyValueOverride(entry: String): Pair<String, String> {
            val separatorIndex = entry.indexOf('=')
            require(separatorIndex > 0) {
                "Invalid --override '$entry': expected format 'key=value'"
            }
            val key = entry.substring(0, separatorIndex).trim()
            val value = entry.substring(separatorIndex + 1).trim()
            require(key.isNotEmpty()) {
                "Invalid --override '$entry': property key must not be empty"
            }
            return key to value
        }
    }

    private data class ParsedCliArgs(
        val configFile: Path?,
        val overrides: Map<String, String>,
    )
}
