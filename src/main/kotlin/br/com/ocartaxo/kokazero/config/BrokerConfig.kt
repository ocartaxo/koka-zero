package br.com.ocartaxo.kokazero.config

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.util.Properties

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
    val groupMinSessionTimeoutMs: Int = DEFAULT_GROUP_MIN_SESSION_TIMEOUT_MS,
    val groupMaxSessionTimeoutMs: Int = DEFAULT_GROUP_MAX_SESSION_TIMEOUT_MS,
    val groupInitialRebalanceDelayMs: Int = DEFAULT_GROUP_INITIAL_REBALANCE_DELAY_MS,
    val transactionStateLogNumPartitions: Int = DEFAULT_TRANSACTION_STATE_LOG_NUM_PARTITIONS,
    val transactionMaxTimeoutMs: Int = DEFAULT_TRANSACTION_MAX_TIMEOUT_MS,
) {
    init {
        require(brokerId >= 0) {
            "broker.id must be non-negative, got: $brokerId"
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
        require(transactionMaxTimeoutMs > 0) {
            "transaction.max.timeout.ms must be > 0, got: $transactionMaxTimeoutMs"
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
        const val DEFAULT_GROUP_MIN_SESSION_TIMEOUT_MS: Int = 1_000
        const val DEFAULT_GROUP_MAX_SESSION_TIMEOUT_MS: Int = 1_800_000 // 30 minutes
        const val DEFAULT_GROUP_INITIAL_REBALANCE_DELAY_MS: Int = 0
        const val DEFAULT_TRANSACTION_STATE_LOG_NUM_PARTITIONS: Int = 8
        const val DEFAULT_TRANSACTION_MAX_TIMEOUT_MS: Int = 900_000 // 15 minutes

        const val MIN_REQUEST_BYTES: Int = 16
        const val MAX_REQUEST_BYTES: Int = 104_857_600 // 100 MiB
        const val MIN_SEGMENT_BYTES: Int = 64
        const val UNLIMITED_RETENTION: Long = -1L
        const val MAX_OFFSETS_TOPIC_PARTITIONS: Int = 1_024
        const val MAX_TRANSACTION_STATE_LOG_PARTITIONS: Int = 1_024
        private const val MAX_TCP_PORT: Int = 65_535

        val DEFAULT_LOG_DIR: Path = Paths.get("/tmp/koka-zero-logs").toAbsolutePath().normalize()

        private const val PROP_BROKER_ID = "broker.id"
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
        private const val PROP_GROUP_MIN_SESSION_TIMEOUT_MS = "group.min.session.timeout.ms"
        private const val PROP_GROUP_MAX_SESSION_TIMEOUT_MS = "group.max.session.timeout.ms"
        private const val PROP_GROUP_INITIAL_REBALANCE_DELAY_MS = "group.initial.rebalance.delay.ms"
        private const val PROP_TRANSACTION_STATE_LOG_NUM_PARTITIONS = "transaction.state.log.num.partitions"
        private const val PROP_TRANSACTION_MAX_TIMEOUT_MS = "transaction.max.timeout.ms"

        private const val ENV_CONFIG_FILE = "KAFKA_CONFIG_FILE"

        private val ENV_TO_PROPERTY: Map<String, String> = mapOf(
            "KAFKA_BROKER_ID" to PROP_BROKER_ID,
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
            "KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS" to PROP_GROUP_MIN_SESSION_TIMEOUT_MS,
            "KAFKA_GROUP_MAX_SESSION_TIMEOUT_MS" to PROP_GROUP_MAX_SESSION_TIMEOUT_MS,
            "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS" to PROP_GROUP_INITIAL_REBALANCE_DELAY_MS,
            "KAFKA_TRANSACTION_STATE_LOG_NUM_PARTITIONS" to PROP_TRANSACTION_STATE_LOG_NUM_PARTITIONS,
            "KAFKA_TRANSACTION_MAX_TIMEOUT_MS" to PROP_TRANSACTION_MAX_TIMEOUT_MS,
        )

        private val CLI_FLAG_TO_PROPERTY: Map<String, String> = mapOf(
            "--broker-id" to PROP_BROKER_ID,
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
            "--group-min-session-timeout-ms" to PROP_GROUP_MIN_SESSION_TIMEOUT_MS,
            "--group-max-session-timeout-ms" to PROP_GROUP_MAX_SESSION_TIMEOUT_MS,
            "--group-initial-rebalance-delay-ms" to PROP_GROUP_INITIAL_REBALANCE_DELAY_MS,
            "--transaction-state-log-num-partitions" to PROP_TRANSACTION_STATE_LOG_NUM_PARTITIONS,
            "--transaction-max-timeout-ms" to PROP_TRANSACTION_MAX_TIMEOUT_MS,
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
                effectiveValues.putAll(readPropertiesFile(configPath))
            }

            for ((envKey, propKey) in ENV_TO_PROPERTY) {
                val envValue = env[envKey]
                if (!envValue.isNullOrBlank()) {
                    effectiveValues[propKey] = envValue.trim()
                }
            }

            effectiveValues.putAll(parsedCli.overrides)

            return fromMap(effectiveValues)
        }

        fun fromProperties(properties: Properties): BrokerConfig =
            fromMap(properties.toTrimmedMap())

        private fun fromMap(values: Map<String, String>): BrokerConfig {
            val brokerId = values[PROP_BROKER_ID]
                ?.let { parseIntProperty(PROP_BROKER_ID, it) }
                ?: DEFAULT_BROKER_ID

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

            val flushOnProduce = values[PROP_FLUSH_ON_PRODUCE]
                ?.let { parseBooleanProperty(PROP_FLUSH_ON_PRODUCE, it) }
                ?: DEFAULT_FLUSH_ON_PRODUCE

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

            val transactionMaxTimeoutMs = values[PROP_TRANSACTION_MAX_TIMEOUT_MS]
                ?.let { parseIntProperty(PROP_TRANSACTION_MAX_TIMEOUT_MS, it) }
                ?: DEFAULT_TRANSACTION_MAX_TIMEOUT_MS

            return BrokerConfig(
                brokerId = brokerId,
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
                groupMinSessionTimeoutMs = groupMinSessionTimeoutMs,
                groupMaxSessionTimeoutMs = groupMaxSessionTimeoutMs,
                groupInitialRebalanceDelayMs = groupInitialRebalanceDelayMs,
                transactionStateLogNumPartitions = transactionStateLogNumPartitions,
                transactionMaxTimeoutMs = transactionMaxTimeoutMs,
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
