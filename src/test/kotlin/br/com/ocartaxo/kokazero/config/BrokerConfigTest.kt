package br.com.ocartaxo.kokazero.config

import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.util.Properties
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class BrokerConfigTest {

    @Test
    fun `loads sensible defaults when no file env or cli args are provided`() {
        val config = BrokerConfig.load(args = emptyArray(), env = emptyMap())

        assertEquals(BrokerConfig.DEFAULT_BROKER_ID, config.brokerId)
        assertEquals(BrokerConfig.DEFAULT_HOST, config.host)
        assertEquals(BrokerConfig.DEFAULT_PORT, config.port)
        assertEquals(BrokerConfig.DEFAULT_LOG_DIR, config.logDir)
        assertEquals(BrokerConfig.DEFAULT_MAX_REQUEST_BYTES, config.maxRequestBytes)
        assertFalse(config.flushOnProduce)
        assertEquals(BrokerConfig.DEFAULT_SEGMENT_BYTES, config.segmentBytes)
        assertEquals(BrokerConfig.DEFAULT_INDEX_INTERVAL_BYTES, config.indexIntervalBytes)
        assertEquals(BrokerConfig.DEFAULT_RETENTION_MS, config.retentionMs)
        assertEquals(BrokerConfig.DEFAULT_RETENTION_BYTES, config.retentionBytes)
        assertEquals(BrokerConfig.DEFAULT_LOG_CLEANUP_INTERVAL_MS, config.logCleanupIntervalMs)
        assertEquals(CleanupPolicy.DELETE, config.cleanupPolicy)
        assertEquals(BrokerConfig.DEFAULT_LOG_MAX_OPEN_FILES, config.logMaxOpenFiles)
        assertEquals(FlushMode.NONE, config.flushMode)
        assertEquals(BrokerConfig.DEFAULT_FLUSH_GROUP_MAX_BATCHES, config.flushGroupMaxBatches)
        assertEquals(BrokerConfig.DEFAULT_FLUSH_GROUP_LINGER_MS, config.flushGroupLingerMs)
        assertEquals(BrokerConfig.DEFAULT_MAX_CONNECTIONS, config.maxConnections)
        assertEquals(BrokerConfig.DEFAULT_QUEUED_MAX_REQUEST_BYTES, config.queuedMaxRequestBytes)
        assertEquals(BrokerConfig.DEFAULT_CONNECTIONS_MAX_IDLE_MS, config.connectionsMaxIdleMs)
        assertEquals(BrokerConfig.DEFAULT_REQUEST_FRAME_TIMEOUT_MS, config.requestFrameTimeoutMs)
        assertEquals(BrokerConfig.DEFAULT_LEADER_IMBALANCE_CHECK_INTERVAL_MS, config.leaderImbalanceCheckIntervalMs)
        assertEquals(BrokerConfig.DEFAULT_HISTORICAL_IO_MAX_MBPS, config.historicalIoMaxMbps)
        assertEquals(BrokerConfig.DEFAULT_LOG_BATCH_CACHE_BYTES, config.logBatchCacheBytes)
        assertEquals(BrokerConfig.DEFAULT_DISK_CIRCUIT_BREAKER_PCT, config.diskCircuitBreakerPct)
        assertEquals(null, config.remoteStorageLocalDir)
        assertEquals(BrokerConfig.DEFAULT_REMOTE_STORAGE_MIN_AGE_MS, config.remoteStorageMinAgeMs)
    }

    @Test
    fun `loads and validates TCP edge hardening properties`(@TempDir tempDir: Path) {
        val propsFile = tempDir.resolve("tcp-hardening.properties")
        Files.writeString(
            propsFile,
            """
            max.connections=64
            queued.max.request.bytes=8388608
            connections.max.idle.ms=45000
            request.frame.timeout.ms=5000
            """.trimIndent(),
        )

        val fromProps = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = emptyMap())
        assertEquals(64, fromProps.maxConnections)
        assertEquals(8_388_608L, fromProps.queuedMaxRequestBytes)
        assertEquals(45_000L, fromProps.connectionsMaxIdleMs)
        assertEquals(5_000L, fromProps.requestFrameTimeoutMs)

        val fromEnv = BrokerConfig.load(
            args = arrayOf("--config", propsFile.toString()),
            env = mapOf(
                "KAFKA_MAX_CONNECTIONS" to "128",
                "KAFKA_QUEUED_MAX_REQUEST_BYTES" to "16777216",
                "KAFKA_CONNECTIONS_MAX_IDLE_MS" to "30000",
                "KAFKA_REQUEST_FRAME_TIMEOUT_MS" to "2500",
            ),
        )
        assertEquals(128, fromEnv.maxConnections)
        assertEquals(16_777_216L, fromEnv.queuedMaxRequestBytes)
        assertEquals(30_000L, fromEnv.connectionsMaxIdleMs)
        assertEquals(2_500L, fromEnv.requestFrameTimeoutMs)

        val fromCli = BrokerConfig.load(
            args = arrayOf(
                "--max-connections=32",
                "--queued-max-request-bytes=2097152",
                "--connections-max-idle-ms=10000",
                "--request-frame-timeout-ms=1500",
            ),
            env = emptyMap(),
        )
        assertEquals(32, fromCli.maxConnections)
        assertEquals(2_097_152L, fromCli.queuedMaxRequestBytes)
        assertEquals(10_000L, fromCli.connectionsMaxIdleMs)
        assertEquals(1_500L, fromCli.requestFrameTimeoutMs)

        assertFailsWith<IllegalArgumentException> { BrokerConfig(maxConnections = 0) }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(maxRequestBytes = 4096, queuedMaxRequestBytes = 4095L)
        }
        assertFailsWith<IllegalArgumentException> { BrokerConfig(connectionsMaxIdleMs = 0L) }
        assertFailsWith<IllegalArgumentException> { BrokerConfig(requestFrameTimeoutMs = 0L) }
        assertFailsWith<IllegalArgumentException> { BrokerConfig(leaderImbalanceCheckIntervalMs = -1L) }

        val imbalanceFromProps = BrokerConfig.load(
            args = arrayOf("--config", propsFile.toString()),
            env = mapOf("KAFKA_LEADER_IMBALANCE_CHECK_INTERVAL_MS" to "15000"),
        )
        assertEquals(15_000L, imbalanceFromProps.leaderImbalanceCheckIntervalMs)

        val imbalanceFromCli = BrokerConfig.load(
            args = arrayOf("--leader-imbalance-check-interval-ms=0"),
            env = mapOf("KAFKA_LEADER_IMBALANCE_CHECK_INTERVAL_MS" to "15000"),
        )
        assertEquals(0L, imbalanceFromCli.leaderImbalanceCheckIntervalMs)
    }

    @Test
    fun `loads and validates Etapa 4 storage isolation cache breaker and tiering properties`(@TempDir tempDir: Path) {
        val tierDirProps = tempDir.resolve("tier-props")
        val tierDirEnv = tempDir.resolve("tier-env")
        val tierDirCli = tempDir.resolve("tier-cli")
        val propsFile = tempDir.resolve("etapa4.properties")
        Files.writeString(
            propsFile,
            """
            historical.io.max.mbps=25.5
            log.batch.cache.bytes=4194304
            disk.circuit.breaker.pct=85.0
            remote.storage.local.dir=$tierDirProps
            remote.storage.min.age.ms=60000
            """.trimIndent(),
        )

        val fromProps = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = emptyMap())
        assertEquals(25.5, fromProps.historicalIoMaxMbps)
        assertEquals(4_194_304L, fromProps.logBatchCacheBytes)
        assertEquals(85.0, fromProps.diskCircuitBreakerPct)
        assertEquals(tierDirProps.toAbsolutePath().normalize(), fromProps.remoteStorageLocalDir)
        assertEquals(60_000L, fromProps.remoteStorageMinAgeMs)

        val fromEnv = BrokerConfig.load(
            args = arrayOf("--config", propsFile.toString()),
            env = mapOf(
                "KAFKA_HISTORICAL_IO_MAX_MBPS" to "12.0",
                "KAFKA_LOG_BATCH_CACHE_BYTES" to "1048576",
                "KAFKA_DISK_CIRCUIT_BREAKER_PCT" to "92.5",
                "KAFKA_REMOTE_STORAGE_LOCAL_DIR" to tierDirEnv.toString(),
                "KAFKA_REMOTE_STORAGE_MIN_AGE_MS" to "30000",
            ),
        )
        assertEquals(12.0, fromEnv.historicalIoMaxMbps)
        assertEquals(1_048_576L, fromEnv.logBatchCacheBytes)
        assertEquals(92.5, fromEnv.diskCircuitBreakerPct)
        assertEquals(tierDirEnv.toAbsolutePath().normalize(), fromEnv.remoteStorageLocalDir)
        assertEquals(30_000L, fromEnv.remoteStorageMinAgeMs)

        val fromCli = BrokerConfig.load(
            args = arrayOf(
                "--historical-io-max-mbps=5.25",
                "--log-batch-cache-bytes=0",
                "--disk-circuit-breaker-pct=0",
                "--remote-storage-local-dir=$tierDirCli",
                "--remote-storage-min-age-ms=-1",
            ),
            env = mapOf("KAFKA_HISTORICAL_IO_MAX_MBPS" to "12.0"),
        )
        assertEquals(5.25, fromCli.historicalIoMaxMbps)
        assertEquals(0L, fromCli.logBatchCacheBytes)
        assertEquals(0.0, fromCli.diskCircuitBreakerPct)
        assertEquals(tierDirCli.toAbsolutePath().normalize(), fromCli.remoteStorageLocalDir)
        assertEquals(-1L, fromCli.remoteStorageMinAgeMs)

        assertFailsWith<IllegalArgumentException> { BrokerConfig(historicalIoMaxMbps = -0.1) }
        assertFailsWith<IllegalArgumentException> { BrokerConfig(historicalIoMaxMbps = Double.NaN) }
        assertFailsWith<IllegalArgumentException> { BrokerConfig(logBatchCacheBytes = -1L) }
        assertFailsWith<IllegalArgumentException> { BrokerConfig(diskCircuitBreakerPct = -1.0) }
        assertFailsWith<IllegalArgumentException> { BrokerConfig(diskCircuitBreakerPct = 100.1) }
        assertFailsWith<IllegalArgumentException> { BrokerConfig(remoteStorageMinAgeMs = -2L) }
    }

    @Test
    fun `loads flush mode with backward compatibility for flush on produce`(@TempDir tempDir: Path) {
        val propsFile = tempDir.resolve("flush.properties")
        Files.writeString(
            propsFile,
            """
            flush.on.produce=true
            flush.group.max.batches=128
            flush.group.linger.ms=5
            """.trimIndent(),
        )

        val fromLegacyProp = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = emptyMap())
        assertEquals(FlushMode.IMMEDIATE, fromLegacyProp.flushMode)
        assertTrue(fromLegacyProp.flushOnProduce)
        assertEquals(128, fromLegacyProp.flushGroupMaxBatches)
        assertEquals(5L, fromLegacyProp.flushGroupLingerMs)

        val fromEnvGroup = BrokerConfig.load(
            args = arrayOf("--config", propsFile.toString()),
            env = mapOf("KAFKA_FLUSH_MODE" to "group"),
        )
        assertEquals(FlushMode.GROUP, fromEnvGroup.flushMode)
        assertTrue(fromEnvGroup.flushOnProduce)

        val fromCliNone = BrokerConfig.load(
            args = arrayOf("--config", propsFile.toString(), "--flush-mode=none", "--flush-group-max-batches=64"),
            env = mapOf("KAFKA_FLUSH_MODE" to "group"),
        )
        assertEquals(FlushMode.NONE, fromCliNone.flushMode)
        assertFalse(fromCliNone.flushOnProduce)
        assertEquals(64, fromCliNone.flushGroupMaxBatches)

        val cliLegacyOverridesEnvMode = BrokerConfig.load(
            args = arrayOf("--flush-on-produce=true"),
            env = mapOf("KAFKA_FLUSH_MODE" to "none"),
        )
        assertEquals(FlushMode.IMMEDIATE, cliLegacyOverridesEnvMode.flushMode)
        assertTrue(cliLegacyOverridesEnvMode.flushOnProduce)

        assertFailsWith<IllegalArgumentException> {
            FlushMode.parse("invalid")
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(flushGroupMaxBatches = 0)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(flushGroupLingerMs = -1L)
        }
    }

    @Test
    fun `loads configuration from server properties file via positional argument`(@TempDir tempDir: Path) {
        val logPath = tempDir.resolve("data/../kafka-logs")
        val propsFile = tempDir.resolve("server.properties")
        Files.writeString(
            propsFile,
            """
            # KoKa Zero broker configuration
            broker.id=7
            host.name=127.0.0.1
            port=19092
            log.dirs=$logPath
            max.request.size=2097152
            flush.on.produce=true
            socket.send.buffer.bytes=102400
            """.trimIndent(),
        )

        val config = BrokerConfig.load(
            args = arrayOf(propsFile.toString()),
            env = emptyMap(),
        )

        assertEquals(7, config.brokerId)
        assertEquals("127.0.0.1", config.host)
        assertEquals(19092, config.port)
        assertEquals(tempDir.resolve("kafka-logs").normalize(), config.logDir)
        assertEquals(2_097_152, config.maxRequestBytes)
        assertTrue(config.flushOnProduce)
    }

    @Test
    fun `loads directly from Properties instance`(@TempDir tempDir: Path) {
        val properties = Properties().apply {
            setProperty("broker.id", "11")
            setProperty("port", "9099")
            setProperty("log.dirs", tempDir.toString())
            setProperty("flush.on.produce", "TRUE")
        }

        val config = BrokerConfig.fromProperties(properties)

        assertEquals(11, config.brokerId)
        assertEquals(9099, config.port)
        assertEquals(tempDir.toAbsolutePath().normalize(), config.logDir)
        assertTrue(config.flushOnProduce)
    }

    @Test
    fun `applies strict precedence defaults less than properties less than env less than cli`(@TempDir tempDir: Path) {
        val propsFile = tempDir.resolve("server.properties")
        val propsLogDir = tempDir.resolve("props-logs")
        val envLogDir = tempDir.resolve("env-logs")
        val cliLogDir = tempDir.resolve("cli-logs")

        Files.writeString(
            propsFile,
            """
            broker.id=1
            host.name=10.0.0.1
            port=9093
            log.dirs=$propsLogDir
            max.request.size=4096
            flush.on.produce=false
            """.trimIndent(),
        )

        val env = mapOf(
            "KAFKA_BROKER_ID" to "2",
            "KAFKA_PORT" to "9094",
            "KAFKA_LOG_DIRS" to envLogDir.toString(),
            "KAFKA_FLUSH_ON_PRODUCE" to "true",
        )

        val args = arrayOf(
            "--config",
            propsFile.toString(),
            "--port=9095",
            "--log-dirs",
            cliLogDir.toString(),
            "--override",
            "max.request.size=8192",
        )

        val config = BrokerConfig.load(args = args, env = env)

        // From env (overrides properties)
        assertEquals(2, config.brokerId)
        assertTrue(config.flushOnProduce)
        // From properties (unchanged by env/cli)
        assertEquals("10.0.0.1", config.host)
        // From CLI (overrides env and properties)
        assertEquals(9095, config.port)
        assertEquals(cliLogDir.normalize(), config.logDir)
        assertEquals(8192, config.maxRequestBytes)
    }

    @Test
    fun `supports ephemeral port zero for integration tests and comma separated log dirs`(@TempDir tempDir: Path) {
        val primaryDir = tempDir.resolve("dir-a")
        val secondaryDir = tempDir.resolve("dir-b")

        val config = BrokerConfig.load(
            args = arrayOf("--port=0", "--log-dirs=$primaryDir, $secondaryDir"),
            env = emptyMap(),
        )

        assertEquals(0, config.port)
        assertEquals(primaryDir.normalize(), config.logDir)
    }

    @Test
    fun `supports config file path via KAFKA_CONFIG_FILE env when not passed on cli`(@TempDir tempDir: Path) {
        val propsFile = tempDir.resolve("env-server.properties")
        Files.writeString(propsFile, "broker.id=42\nport=29092\n")

        val config = BrokerConfig.load(
            args = emptyArray(),
            env = mapOf("KAFKA_CONFIG_FILE" to propsFile.toString()),
        )

        assertEquals(42, config.brokerId)
        assertEquals(29092, config.port)
    }

    @Test
    fun `validates constructor invariants strictly`() {
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(brokerId = -1)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(host = "   ")
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(port = -1)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(port = 65_536)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(maxRequestBytes = BrokerConfig.MIN_REQUEST_BYTES - 1)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(maxRequestBytes = BrokerConfig.MAX_REQUEST_BYTES + 1)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(logDir = Paths.get(""))
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(segmentBytes = BrokerConfig.MIN_SEGMENT_BYTES - 1)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(indexIntervalBytes = -1)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(retentionMs = -2L)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(retentionBytes = -2L)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(logCleanupIntervalMs = -1L)
        }
    }

    @Test
    fun `loads and overrides segmentBytes and indexIntervalBytes across properties env and cli`(@TempDir tempDir: Path) {
        val propsFile = tempDir.resolve("segment.properties")
        Files.writeString(
            propsFile,
            """
            segment.bytes=4096
            index.interval.bytes=512
            """.trimIndent(),
        )

        val fromProps = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = emptyMap())
        assertEquals(4096, fromProps.segmentBytes)
        assertEquals(512, fromProps.indexIntervalBytes)

        val fromEnv = BrokerConfig.load(
            args = arrayOf("--config", propsFile.toString()),
            env = mapOf(
                "KAFKA_SEGMENT_BYTES" to "8192",
                "KAFKA_INDEX_INTERVAL_BYTES" to "256",
            ),
        )
        assertEquals(8192, fromEnv.segmentBytes)
        assertEquals(256, fromEnv.indexIntervalBytes)

        val fromCli = BrokerConfig.load(
            args = arrayOf(
                "--config",
                propsFile.toString(),
                "--segment-bytes=16384",
                "--index-interval-bytes",
                "128",
            ),
            env = mapOf(
                "KAFKA_SEGMENT_BYTES" to "8192",
                "KAFKA_INDEX_INTERVAL_BYTES" to "256",
            ),
        )
        assertEquals(16_384, fromCli.segmentBytes)
        assertEquals(128, fromCli.indexIntervalBytes)
    }

    @Test
    fun `loads and overrides retention and cleanupPolicy across properties env and cli`(@TempDir tempDir: Path) {
        val propsFile = tempDir.resolve("cleanup.properties")
        Files.writeString(
            propsFile,
            """
            retention.ms=60000
            retention.bytes=10485760
            log.cleanup.interval.ms=5000
            cleanup.policy=compact
            """.trimIndent(),
        )

        val fromProps = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = emptyMap())
        assertEquals(60_000L, fromProps.retentionMs)
        assertEquals(10_485_760L, fromProps.retentionBytes)
        assertEquals(5_000L, fromProps.logCleanupIntervalMs)
        assertEquals(CleanupPolicy.COMPACT, fromProps.cleanupPolicy)

        val env = mapOf(
            "KAFKA_RETENTION_MS" to "120000",
            "KAFKA_RETENTION_BYTES" to "20971520",
            "KAFKA_LOG_CLEANUP_INTERVAL_MS" to "2500",
            "KAFKA_CLEANUP_POLICY" to "delete, compact",
        )
        val fromEnv = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = env)
        assertEquals(120_000L, fromEnv.retentionMs)
        assertEquals(20_971_520L, fromEnv.retentionBytes)
        assertEquals(2_500L, fromEnv.logCleanupIntervalMs)
        assertEquals(CleanupPolicy.DELETE_AND_COMPACT, fromEnv.cleanupPolicy)

        val fromCli = BrokerConfig.load(
            args = arrayOf(
                "--config",
                propsFile.toString(),
                "--retention-ms=0",
                "--retention-bytes=-1",
                "--log-cleanup-interval-ms=1000",
                "--cleanup-policy=compact,delete",
            ),
            env = env,
        )
        assertEquals(0L, fromCli.retentionMs)
        assertEquals(-1L, fromCli.retentionBytes)
        assertEquals(1_000L, fromCli.logCleanupIntervalMs)
        assertEquals(CleanupPolicy.DELETE_AND_COMPACT, fromCli.cleanupPolicy)

        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--cleanup-policy=archive"), env = emptyMap())
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--cleanup-policy= , "), env = emptyMap())
        }
    }

    @Test
    fun `fails fast on missing properties file malformed values or unknown cli options`(@TempDir tempDir: Path) {
        val missingFile = tempDir.resolve("does-not-exist.properties")
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf(missingFile.toString()), env = emptyMap())
        }

        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--port=not-a-number"), env = emptyMap())
        }

        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--flush-on-produce=maybe"), env = emptyMap())
        }

        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--unknown-flag=123"), env = emptyMap())
        }

        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--port"), env = emptyMap())
        }

        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--override", "invalid_entry_without_equals"), env = emptyMap())
        }

        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--log-dirs= , "), env = emptyMap())
        }

        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(offsetsTopicNumPartitions = 0)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(groupMinSessionTimeoutMs = 0)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(groupMinSessionTimeoutMs = 5_000, groupMaxSessionTimeoutMs = 4_999)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(groupInitialRebalanceDelayMs = -1)
        }
    }

    @Test
    fun `loads and overrides consumer group coordinator properties across properties env and cli`(
        @TempDir tempDir: Path,
    ) {
        val propsFile = tempDir.resolve("group.properties")
        Files.writeString(
            propsFile,
            """
            offsets.topic.num.partitions=8
            group.min.session.timeout.ms=1500
            group.max.session.timeout.ms=60000
            group.initial.rebalance.delay.ms=250
            """.trimIndent(),
        )

        val fromProps = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = emptyMap())
        assertEquals(8, fromProps.offsetsTopicNumPartitions)
        assertEquals(1_500, fromProps.groupMinSessionTimeoutMs)
        assertEquals(60_000, fromProps.groupMaxSessionTimeoutMs)
        assertEquals(250, fromProps.groupInitialRebalanceDelayMs)

        val env = mapOf(
            "KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS" to "12",
            "KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS" to "2000",
            "KAFKA_GROUP_MAX_SESSION_TIMEOUT_MS" to "90000",
            "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS" to "500",
        )
        val fromEnv = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = env)
        assertEquals(12, fromEnv.offsetsTopicNumPartitions)
        assertEquals(2_000, fromEnv.groupMinSessionTimeoutMs)
        assertEquals(90_000, fromEnv.groupMaxSessionTimeoutMs)
        assertEquals(500, fromEnv.groupInitialRebalanceDelayMs)

        val fromCli = BrokerConfig.load(
            args = arrayOf(
                "--config",
                propsFile.toString(),
                "--offsets-topic-num-partitions=24",
                "--group-min-session-timeout-ms=500",
                "--group-max-session-timeout-ms=120000",
                "--group-initial-rebalance-delay-ms=0",
            ),
            env = env,
        )
        assertEquals(24, fromCli.offsetsTopicNumPartitions)
        assertEquals(500, fromCli.groupMinSessionTimeoutMs)
        assertEquals(120_000, fromCli.groupMaxSessionTimeoutMs)
        assertEquals(0, fromCli.groupInitialRebalanceDelayMs)
        assertEquals(BrokerConfig.DEFAULT_OFFSETS_TOPIC_REPLICATION_FACTOR, fromCli.offsetsTopicReplicationFactor)

        val rfFromEnv = BrokerConfig.load(
            args = emptyArray(),
            env = mapOf("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR" to "2"),
        )
        assertEquals(2.toShort(), rfFromEnv.offsetsTopicReplicationFactor)
        val rfFromCli = BrokerConfig.load(
            args = arrayOf("--offsets-topic-replication-factor=5"),
            env = mapOf("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR" to "2"),
        )
        assertEquals(5.toShort(), rfFromCli.offsetsTopicReplicationFactor)
        assertFailsWith<IllegalArgumentException> { BrokerConfig(offsetsTopicReplicationFactor = 0) }
    }

    @Test
    fun `loads and overrides transaction coordinator properties and validates bounds`(
        @TempDir tempDir: Path,
    ) {
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(transactionStateLogNumPartitions = 0)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(transactionMaxTimeoutMs = 0)
        }

        val propsFile = tempDir.resolve("txn.properties")
        Files.writeString(
            propsFile,
            """
            transaction.state.log.num.partitions=4
            transaction.max.timeout.ms=120000
            """.trimIndent(),
        )

        val fromProps = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = emptyMap())
        assertEquals(4, fromProps.transactionStateLogNumPartitions)
        assertEquals(120_000, fromProps.transactionMaxTimeoutMs)

        val env = mapOf(
            "KAFKA_TRANSACTION_STATE_LOG_NUM_PARTITIONS" to "12",
            "KAFKA_TRANSACTION_MAX_TIMEOUT_MS" to "300000",
        )
        val fromEnv = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = env)
        assertEquals(12, fromEnv.transactionStateLogNumPartitions)
        assertEquals(300_000, fromEnv.transactionMaxTimeoutMs)

        val fromCli = BrokerConfig.load(
            args = arrayOf(
                "--config",
                propsFile.toString(),
                "--transaction-state-log-num-partitions=16",
                "--transaction-max-timeout-ms=600000",
            ),
            env = env,
        )
        assertEquals(16, fromCli.transactionStateLogNumPartitions)
        assertEquals(600_000, fromCli.transactionMaxTimeoutMs)
        assertEquals(BrokerConfig.DEFAULT_TRANSACTION_STATE_LOG_REPLICATION_FACTOR, fromCli.transactionStateLogReplicationFactor)

        val txnRfEnv = BrokerConfig.load(
            args = emptyArray(),
            env = mapOf("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR" to "2"),
        )
        assertEquals(2.toShort(), txnRfEnv.transactionStateLogReplicationFactor)
        val txnRfCli = BrokerConfig.load(
            args = arrayOf("--transaction-state-log-replication-factor=4"),
            env = mapOf("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR" to "2"),
        )
        assertEquals(4.toShort(), txnRfCli.transactionStateLogReplicationFactor)
        assertFailsWith<IllegalArgumentException> { BrokerConfig(transactionStateLogReplicationFactor = 0) }
    }

    @Test
    fun `loads and validates KRaft cluster properties advertisedListeners and nodeId precedence`(
        @TempDir tempDir: Path,
    ) {
        val propsFile = tempDir.resolve("cluster.properties")
        Files.writeString(
            propsFile,
            """
            node.id=1
            controller.quorum.voters=0@127.0.0.1:9092,1@127.0.0.1:9093,2@127.0.0.1:9094
            advertised.listeners=PLAINTEXT://10.0.0.11:9093,INTERNAL://10.0.0.11:19093
            inter.broker.listener.name=INTERNAL
            metadata.max.records.between.snapshots=64
            """.trimIndent(),
        )

        val fromProps = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = emptyMap())
        assertEquals(1, fromProps.nodeId)
        assertEquals(1, fromProps.brokerId)
        assertEquals(
            listOf(
                QuorumVoter(0, "127.0.0.1", 9092),
                QuorumVoter(1, "127.0.0.1", 9093),
                QuorumVoter(2, "127.0.0.1", 9094),
            ),
            fromProps.controllerQuorumVoters,
        )
        assertEquals("INTERNAL", fromProps.interBrokerListenerName)
        assertEquals(64, fromProps.metadataMaxRecordsBetweenSnapshots)
        assertEquals("10.0.0.11" to 19093, fromProps.resolveAdvertisedEndpoint(boundPort = 9999))
        assertEquals(
            "10.0.0.11" to 9093,
            fromProps.resolveAdvertisedEndpoint(boundPort = 9999, preferredListenerName = "PLAINTEXT"),
        )

        val fromCliOverride = BrokerConfig.load(
            args = arrayOf(
                "--config",
                propsFile.toString(),
                "--node-id=2",
                "--advertised-listeners=INTERNAL://127.0.0.1:0",
                "--metadata-max-records-between-snapshots=32",
            ),
            env = mapOf("KAFKA_BROKER_ID" to "7"),
        )
        assertEquals(2, fromCliOverride.nodeId)
        assertEquals(2, fromCliOverride.brokerId)
        assertEquals(32, fromCliOverride.metadataMaxRecordsBetweenSnapshots)
        assertEquals("127.0.0.1" to 45123, fromCliOverride.resolveAdvertisedEndpoint(boundPort = 45123))

        // Conflicting node.id and broker.id within the same layer must fail fast
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--node-id=1", "--broker-id=2"), env = emptyMap())
        }
        // Duplicate voter IDs or malformed voters must fail fast
        assertFailsWith<IllegalArgumentException> {
            QuorumVoter.parseList("0@127.0.0.1:9092,0@127.0.0.1:9093")
        }
        assertFailsWith<IllegalArgumentException> {
            QuorumVoter.parseList("invalid-voter-spec")
        }
        // Missing inter.broker.listener.name in advertised.listeners must fail fast
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(
                advertisedListeners = AdvertisedListener.parseList("PLAINTEXT://127.0.0.1:9092"),
                interBrokerListenerName = "REPLICATION",
            )
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(metadataMaxRecordsBetweenSnapshots = 0)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(logMaxOpenFiles = 0)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(logMaxOpenFiles = -5)
        }

        val maxOpenFromProps = BrokerConfig.load(
            args = arrayOf("--config", propsFile.toString()),
            env = mapOf("KAFKA_LOG_MAX_OPEN_FILES" to "128"),
        )
        assertEquals(128, maxOpenFromProps.logMaxOpenFiles)

        val maxOpenFromCli = BrokerConfig.load(
            args = arrayOf("--log-max-open-files=64"),
            env = mapOf("KAFKA_LOG_MAX_OPEN_FILES" to "128"),
        )
        assertEquals(64, maxOpenFromCli.logMaxOpenFiles)
    }

    @Test
    fun `loads and validates Etapa 5 security TLS SASL ACL and Admin HTTP properties`(@TempDir tempDir: Path) {
        val ksProps = tempDir.resolve("props.p12")
        val tsProps = tempDir.resolve("props-trust.p12")
        val ksCli = tempDir.resolve("cli.p12")
        val propsFile = tempDir.resolve("etapa5.properties")
        Files.writeString(
            propsFile,
            """
            security.protocol=SASL_SSL
            sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-256
            sasl.mechanism.inter.broker.protocol=SCRAM-SHA-256
            sasl.users=admin=adminpw,alice=alicepw
            sasl.inter.broker.username=admin
            sasl.inter.broker.password=adminpw
            sasl.auth.cache.max.entries=512
            sasl.auth.cache.ttl.ms=60000
            ssl.keystore.location=$ksProps
            ssl.keystore.password=kspass
            ssl.key.password=keypass
            ssl.keystore.type=PKCS12
            ssl.truststore.location=$tsProps
            ssl.truststore.password=tspass
            ssl.truststore.type=JKS
            ssl.client.auth=requested
            acl.rules=ALLOW:User:alice:TOPIC:orders:WRITE,DENY:User:bob:TOPIC:*:READ
            acl.super.users=User:admin,ops
            acl.allow.everyone.if.no.acl.found=false
            admin.host=127.0.0.1
            admin.port=9099
            """.trimIndent(),
        )

        val fromProps = BrokerConfig.load(args = arrayOf("--config", propsFile.toString()), env = emptyMap())
        assertEquals(br.com.ocartaxo.kokazero.security.SecurityProtocol.SASL_SSL, fromProps.securityProtocol)
        assertEquals(
            listOf(
                br.com.ocartaxo.kokazero.security.SaslMechanism.PLAIN,
                br.com.ocartaxo.kokazero.security.SaslMechanism.SCRAM_SHA_256,
            ),
            fromProps.saslEnabledMechanisms,
        )
        assertEquals(br.com.ocartaxo.kokazero.security.SaslMechanism.SCRAM_SHA_256, fromProps.saslInterBrokerMechanism)
        assertEquals(mapOf("admin" to "adminpw", "alice" to "alicepw"), fromProps.saslUsers)
        assertEquals("admin", fromProps.saslInterBrokerUsername)
        assertEquals("adminpw", fromProps.saslInterBrokerPassword)
        assertEquals(512, fromProps.saslAuthCacheMaxEntries)
        assertEquals(60_000L, fromProps.saslAuthCacheTtlMs)
        assertEquals(ksProps.toAbsolutePath().normalize(), fromProps.sslKeyStorePath)
        assertEquals("kspass", fromProps.sslKeyStorePassword)
        assertEquals("keypass", fromProps.sslKeyPassword)
        assertEquals("PKCS12", fromProps.sslKeyStoreType)
        assertEquals(tsProps.toAbsolutePath().normalize(), fromProps.sslTrustStorePath)
        assertEquals("tspass", fromProps.sslTrustStorePassword)
        assertEquals("JKS", fromProps.sslTrustStoreType)
        assertEquals(br.com.ocartaxo.kokazero.security.SslClientAuth.REQUESTED, fromProps.sslClientAuth)
        assertEquals(2, fromProps.aclRules.size)
        assertEquals(
            setOf(
                br.com.ocartaxo.kokazero.security.KafkaPrincipal.user("admin"),
                br.com.ocartaxo.kokazero.security.KafkaPrincipal.user("ops"),
            ),
            fromProps.aclSuperUsers,
        )
        assertFalse(fromProps.aclAllowEveryoneIfNoAclFound)
        assertEquals("127.0.0.1", fromProps.adminHost)
        assertEquals(9099, fromProps.adminPort)

        val fromEnv = BrokerConfig.load(
            args = arrayOf("--config", propsFile.toString()),
            env = mapOf(
                "KAFKA_SECURITY_PROTOCOL" to "SSL",
                "KAFKA_SASL_ENABLED_MECHANISMS" to "SCRAM-SHA-256",
                "KAFKA_SASL_INTER_BROKER_MECHANISM" to "PLAIN",
                "KAFKA_SASL_USERS" to "envuser=envpw",
                "KAFKA_SASL_INTER_BROKER_USERNAME" to "envuser",
                "KAFKA_SASL_INTER_BROKER_PASSWORD" to "envpw",
                "KAFKA_SASL_AUTH_CACHE_MAX_ENTRIES" to "128",
                "KAFKA_SASL_AUTH_CACHE_TTL_MS" to "15000",
                "KAFKA_SSL_CLIENT_AUTH" to "required",
                "KAFKA_ACL_ALLOW_EVERYONE_IF_NO_ACL_FOUND" to "true",
                "KAFKA_ADMIN_HOST" to "0.0.0.0",
                "KAFKA_ADMIN_PORT" to "8080",
            ),
        )
        assertEquals(br.com.ocartaxo.kokazero.security.SecurityProtocol.SSL, fromEnv.securityProtocol)
        assertEquals(listOf(br.com.ocartaxo.kokazero.security.SaslMechanism.SCRAM_SHA_256), fromEnv.saslEnabledMechanisms)
        assertEquals(br.com.ocartaxo.kokazero.security.SaslMechanism.PLAIN, fromEnv.saslInterBrokerMechanism)
        assertEquals(mapOf("envuser" to "envpw"), fromEnv.saslUsers)
        assertEquals("envuser", fromEnv.saslInterBrokerUsername)
        assertEquals("envpw", fromEnv.saslInterBrokerPassword)
        assertEquals(128, fromEnv.saslAuthCacheMaxEntries)
        assertEquals(15_000L, fromEnv.saslAuthCacheTtlMs)
        assertEquals(br.com.ocartaxo.kokazero.security.SslClientAuth.REQUIRED, fromEnv.sslClientAuth)
        assertTrue(fromEnv.aclAllowEveryoneIfNoAclFound)
        assertEquals("0.0.0.0", fromEnv.adminHost)
        assertEquals(8080, fromEnv.adminPort)

        val fromCli = BrokerConfig.load(
            args = arrayOf(
                "--security-protocol=SASL_PLAINTEXT",
                "--sasl-enabled-mechanisms=PLAIN",
                "--sasl-inter-broker-mechanism=SCRAM-SHA-256",
                "--sasl-users=cli=clipw",
                "--sasl-inter-broker-username=cli",
                "--sasl-inter-broker-password=clipw",
                "--sasl-auth-cache-max-entries=0",
                "--sasl-auth-cache-ttl-ms=0",
                "--ssl-keystore-location=$ksCli",
                "--ssl-keystore-password=clipass",
                "--ssl-key-password=clikey",
                "--ssl-keystore-type=JKS",
                "--ssl-truststore-location=$ksCli",
                "--ssl-truststore-password=clitrust",
                "--ssl-truststore-type=PKCS12",
                "--ssl-client-auth=none",
                "--acl-rules=ALLOW:User:cli:CLUSTER:kafka-cluster:CLUSTER_ACTION",
                "--acl-super-users=User:cli",
                "--acl-allow-everyone-if-no-acl-found=false",
                "--admin-host=127.0.0.1",
                "--admin-port=0",
            ),
            env = mapOf("KAFKA_ADMIN_PORT" to "8080"),
        )
        assertEquals(br.com.ocartaxo.kokazero.security.SecurityProtocol.SASL_PLAINTEXT, fromCli.securityProtocol)
        assertEquals(listOf(br.com.ocartaxo.kokazero.security.SaslMechanism.PLAIN), fromCli.saslEnabledMechanisms)
        assertEquals(br.com.ocartaxo.kokazero.security.SaslMechanism.SCRAM_SHA_256, fromCli.saslInterBrokerMechanism)
        assertEquals(mapOf("cli" to "clipw"), fromCli.saslUsers)
        assertEquals(0, fromCli.saslAuthCacheMaxEntries)
        assertEquals(0L, fromCli.saslAuthCacheTtlMs)
        assertEquals(ksCli.toAbsolutePath().normalize(), fromCli.sslKeyStorePath)
        assertEquals("JKS", fromCli.sslKeyStoreType)
        assertEquals("PKCS12", fromCli.sslTrustStoreType)
        assertEquals(br.com.ocartaxo.kokazero.security.SslClientAuth.NONE, fromCli.sslClientAuth)
        assertEquals(1, fromCli.aclRules.size)
        assertFalse(fromCli.aclAllowEveryoneIfNoAclFound)
        assertEquals(0, fromCli.adminPort)

        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(securityProtocol = br.com.ocartaxo.kokazero.security.SecurityProtocol.SSL, sslKeyStorePath = null)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(securityProtocol = br.com.ocartaxo.kokazero.security.SecurityProtocol.SASL_SSL, sslKeyStorePath = null)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--security-protocol=INVALID"), env = emptyMap())
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--ssl-client-auth=strict"), env = emptyMap())
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig.load(args = arrayOf("--acl-rules=MALFORMED_RULE"), env = emptyMap())
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(adminPort = -1)
        }
        assertFailsWith<IllegalArgumentException> {
            BrokerConfig(adminPort = 65_536)
        }
    }
}
