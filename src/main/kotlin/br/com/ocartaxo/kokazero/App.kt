package br.com.ocartaxo.kokazero

import br.com.ocartaxo.kokazero.api.AddPartitionsToTxnApi
import br.com.ocartaxo.kokazero.api.CreateTopicsApi
import br.com.ocartaxo.kokazero.api.DescribeTopicPartitionsApi
import br.com.ocartaxo.kokazero.api.EndTxnApi
import br.com.ocartaxo.kokazero.api.FetchApi
import br.com.ocartaxo.kokazero.api.FindCoordinatorApi
import br.com.ocartaxo.kokazero.api.HeartbeatApi
import br.com.ocartaxo.kokazero.api.InitProducerIdApi
import br.com.ocartaxo.kokazero.api.JoinGroupApi
import br.com.ocartaxo.kokazero.api.LeaveGroupApi
import br.com.ocartaxo.kokazero.api.MetadataApi
import br.com.ocartaxo.kokazero.api.OffsetCommitApi
import br.com.ocartaxo.kokazero.api.OffsetFetchApi
import br.com.ocartaxo.kokazero.api.ProduceApi
import br.com.ocartaxo.kokazero.api.SyncGroupApi
import br.com.ocartaxo.kokazero.broker.KafkaServer
import br.com.ocartaxo.kokazero.broker.RequestRouter
import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.config.CleanupPolicy
import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.storage.LogCleaner
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.compression.BatchCompressor
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.isActive
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import java.time.Clock
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.system.exitProcess

private val logger = KotlinLogging.logger {}

/**
 * Composition root and lifecycle owner for a standalone KoKa Zero broker instance.
 */
class BrokerRuntime private constructor(
    val config: BrokerConfig,
    val scope: CoroutineScope,
    val logStore: PartitionLogStore,
    val logCleaner: LogCleaner,
    val metadata: ClusterMetadata,
    val groupCoordinator: GroupCoordinator,
    val transactionCoordinator: TransactionCoordinator,
    val metrics: BrokerMetrics,
    private val server: KafkaServer,
) {

    private val closed = AtomicBoolean(false)

    val isActive: Boolean
        get() = scope.isActive

    val boundPort: Int
        get() = server.boundPort

    suspend fun start() {
        logStore.initialize()
        metadata.initialize()
        groupCoordinator.initialize()
        transactionCoordinator.initialize()
        groupCoordinator.start(scope)
        transactionCoordinator.start(scope)
        logCleaner.start(scope)
        server.start()
    }

    suspend fun shutdown() {
        if (closed.compareAndSet(false, true)) {
            logger.info {
                "Shutting down KoKa Zero broker (brokerId=${config.brokerId}, port=${config.port}) — " +
                    metrics.snapshot().formatSummary(config.brokerId)
            }
            server.stop()
            transactionCoordinator.stop()
            groupCoordinator.stop()
            logCleaner.stop()
            scope.cancel("Broker runtime closed")
        }
    }

    companion object {
        fun bootstrap(
            args: Array<String> = emptyArray(),
            env: Map<String, String> = System.getenv(),
            dispatcher: CoroutineDispatcher = Dispatchers.Default,
            clock: Clock = Clock.systemUTC(),
        ): BrokerRuntime {
            val config = BrokerConfig.load(args = args, env = env)
            Files.createDirectories(config.logDir)

            val rootScope = CoroutineScope(
                SupervisorJob() + dispatcher + CoroutineName("koka-broker-${config.brokerId}"),
            )

            val metrics = BrokerMetrics()
            val logStore = PartitionLogStore(
                logDir = config.logDir,
                flushOnProduce = config.flushOnProduce,
                segmentBytes = config.segmentBytes,
                indexIntervalBytes = config.indexIntervalBytes,
                maxUncompressedBatchBytes = (config.maxRequestBytes.toLong() * 8L)
                    .coerceIn(
                        BatchCompressor.DEFAULT_MAX_UNCOMPRESSED_BATCH_BYTES.toLong(),
                        BrokerConfig.MAX_REQUEST_BYTES.toLong(),
                    )
                    .toInt(),
                metrics = metrics,
                clock = clock,
            )
            val logCleaner = LogCleaner(
                logStore = logStore,
                retentionMs = config.retentionMs,
                retentionBytes = config.retentionBytes,
                cleanupIntervalMs = config.logCleanupIntervalMs,
                cleanupPolicy = config.cleanupPolicy,
                clock = clock,
                topicPolicyOverride = { topic ->
                    when (topic) {
                        GroupCoordinator.CONSUMER_OFFSETS_TOPIC,
                        TransactionCoordinator.TRANSACTION_STATE_TOPIC,
                        -> CleanupPolicy.COMPACT
                        else -> null
                    }
                },
            )
            val metadata = ClusterMetadata(logStore = logStore)
            val groupCoordinator = GroupCoordinator(
                clusterMetadata = metadata,
                logStore = logStore,
                brokerId = config.brokerId,
                offsetsTopicNumPartitions = config.offsetsTopicNumPartitions,
                minSessionTimeoutMs = config.groupMinSessionTimeoutMs,
                maxSessionTimeoutMs = config.groupMaxSessionTimeoutMs,
                initialRebalanceDelayMs = config.groupInitialRebalanceDelayMs,
                clock = clock,
            )
            val transactionCoordinator = TransactionCoordinator(
                clusterMetadata = metadata,
                logStore = logStore,
                brokerId = config.brokerId,
                transactionStateNumPartitions = config.transactionStateLogNumPartitions,
                maxTransactionTimeoutMs = config.transactionMaxTimeoutMs,
                clock = clock,
            )
            val serverRef = AtomicReference<KafkaServer?>()
            val advertisedHost = if (config.host == "0.0.0.0") "127.0.0.1" else config.host
            val portProvider: () -> Int = {
                val srv = serverRef.get()
                if (srv != null && srv.isRunning) srv.boundPort else config.port
            }

            val router = RequestRouter.withDefaultApiVersions(
                additionalHandlers = listOf(
                    ProduceApi(
                        clusterMetadata = metadata,
                        logStore = logStore,
                        transactionCoordinator = transactionCoordinator,
                    ),
                    FetchApi(
                        clusterMetadata = metadata,
                        logStore = logStore,
                        transactionCoordinator = transactionCoordinator,
                    ),
                    MetadataApi(
                        clusterMetadata = metadata,
                        brokerId = config.brokerId,
                        advertisedHost = advertisedHost,
                        portProvider = portProvider,
                    ),
                    OffsetCommitApi(groupCoordinator = groupCoordinator),
                    OffsetFetchApi(groupCoordinator = groupCoordinator),
                    FindCoordinatorApi(
                        brokerId = config.brokerId,
                        advertisedHost = advertisedHost,
                        portProvider = portProvider,
                    ),
                    JoinGroupApi(groupCoordinator = groupCoordinator),
                    HeartbeatApi(groupCoordinator = groupCoordinator),
                    LeaveGroupApi(groupCoordinator = groupCoordinator),
                    SyncGroupApi(groupCoordinator = groupCoordinator),
                    CreateTopicsApi(
                        clusterMetadata = metadata,
                        brokerId = config.brokerId,
                    ),
                    InitProducerIdApi(transactionCoordinator = transactionCoordinator),
                    AddPartitionsToTxnApi(transactionCoordinator = transactionCoordinator),
                    EndTxnApi(transactionCoordinator = transactionCoordinator),
                    DescribeTopicPartitionsApi(clusterMetadata = metadata),
                ),
                metrics = metrics,
            )
            val server = KafkaServer(
                config = config,
                router = router,
                parentJob = rootScope.coroutineContext.job,
                metrics = metrics,
            )
            serverRef.set(server)

            logger.info {
                "Bootstrapped KoKa Zero broker: brokerId=${config.brokerId}, " +
                    "endpoint=${config.host}:${config.port}, logDir=${config.logDir}, " +
                    "segmentBytes=${config.segmentBytes}, indexIntervalBytes=${config.indexIntervalBytes}, " +
                    "cleanupPolicy=${config.cleanupPolicy.configValue}, retentionMs=${config.retentionMs}, " +
                    "retentionBytes=${config.retentionBytes}, cleanupIntervalMs=${config.logCleanupIntervalMs}, " +
                    "offsetsPartitions=${config.offsetsTopicNumPartitions}, " +
                    "txnStatePartitions=${config.transactionStateLogNumPartitions}, " +
                    "maxRequestBytes=${config.maxRequestBytes}, flushOnProduce=${config.flushOnProduce}, " +
                    "metricsIntervalMs=${config.metricsReportIntervalMs}"
            }

            return BrokerRuntime(
                config = config,
                scope = rootScope,
                logStore = logStore,
                logCleaner = logCleaner,
                metadata = metadata,
                groupCoordinator = groupCoordinator,
                transactionCoordinator = transactionCoordinator,
                metrics = metrics,
                server = server,
            )
        }
    }
}

fun main(args: Array<String>) {
    val runtime = try {
        BrokerRuntime.bootstrap(args = args)
    } catch (e: IllegalArgumentException) {
        logger.error(e) { "Invalid broker configuration: ${e.message}" }
        exitProcess(1)
    }

    Runtime.getRuntime().addShutdownHook(
        Thread(
            { runBlocking { runtime.shutdown() } },
            "koka-broker-shutdown-hook",
        ),
    )

    runBlocking {
        runtime.start()
        runtime.scope.coroutineContext.job.join()
    }
}
