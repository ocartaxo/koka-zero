package br.com.ocartaxo.kokazero

import br.com.ocartaxo.kokazero.admin.AdminHttpServer
import br.com.ocartaxo.kokazero.api.AddOffsetsToTxnApi
import br.com.ocartaxo.kokazero.api.AddPartitionsToTxnApi
import br.com.ocartaxo.kokazero.api.AlterPartitionApi
import br.com.ocartaxo.kokazero.api.BrokerHeartbeatApi
import br.com.ocartaxo.kokazero.api.CreateTopicsApi
import br.com.ocartaxo.kokazero.api.DescribeTopicPartitionsApi
import br.com.ocartaxo.kokazero.api.EndTxnApi
import br.com.ocartaxo.kokazero.api.FetchApi
import br.com.ocartaxo.kokazero.api.FetchSnapshotApi
import br.com.ocartaxo.kokazero.api.FindCoordinatorApi
import br.com.ocartaxo.kokazero.api.HeartbeatApi
import br.com.ocartaxo.kokazero.api.InitProducerIdApi
import br.com.ocartaxo.kokazero.api.JoinGroupApi
import br.com.ocartaxo.kokazero.api.LeaveGroupApi
import br.com.ocartaxo.kokazero.api.MetadataApi
import br.com.ocartaxo.kokazero.api.OffsetCommitApi
import br.com.ocartaxo.kokazero.api.OffsetFetchApi
import br.com.ocartaxo.kokazero.api.ProduceApi
import br.com.ocartaxo.kokazero.api.RaftAppendApi
import br.com.ocartaxo.kokazero.api.SaslAuthenticateApi
import br.com.ocartaxo.kokazero.api.SaslHandshakeApi
import br.com.ocartaxo.kokazero.api.SyncGroupApi
import br.com.ocartaxo.kokazero.api.TxnOffsetCommitApi
import br.com.ocartaxo.kokazero.api.VoteApi
import br.com.ocartaxo.kokazero.api.WriteTxnMarkersApi
import br.com.ocartaxo.kokazero.broker.KafkaServer
import br.com.ocartaxo.kokazero.broker.RequestRouter
import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.config.CleanupPolicy
import br.com.ocartaxo.kokazero.config.QuorumVoter
import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.InternalTopicManager
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.raft.InterBrokerRpcClient
import br.com.ocartaxo.kokazero.raft.InterBrokerRpcInterceptor
import br.com.ocartaxo.kokazero.raft.InterBrokerSaslCredentials
import br.com.ocartaxo.kokazero.raft.KRaftController
import br.com.ocartaxo.kokazero.replication.ReplicaManager
import br.com.ocartaxo.kokazero.security.AclAuthorizer
import br.com.ocartaxo.kokazero.security.CredentialStore
import br.com.ocartaxo.kokazero.security.SaslAuthCache
import br.com.ocartaxo.kokazero.security.TlsSupport
import br.com.ocartaxo.kokazero.storage.DiskSpaceMonitor
import br.com.ocartaxo.kokazero.storage.DiskUsageProvider
import br.com.ocartaxo.kokazero.storage.FileStoreDiskUsageProvider
import br.com.ocartaxo.kokazero.storage.IoLanes
import br.com.ocartaxo.kokazero.storage.LocalRemoteSegmentTierStore
import br.com.ocartaxo.kokazero.storage.LogCleaner
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RemoteSegmentTierStore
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
 * Composition root and lifecycle owner for a standalone or multi-broker KRaft KoKa Zero broker instance.
 */
class BrokerRuntime private constructor(
    val config: BrokerConfig,
    val scope: CoroutineScope,
    val logStore: PartitionLogStore,
    val logCleaner: LogCleaner,
    val metadata: ClusterMetadata,
    val rpcClient: InterBrokerRpcClient,
    val kraftController: KRaftController,
    val replicaManager: ReplicaManager,
    val groupCoordinator: GroupCoordinator,
    val transactionCoordinator: TransactionCoordinator,
    val metrics: BrokerMetrics,
    val diskSpaceMonitor: DiskSpaceMonitor,
    val remoteTierStore: RemoteSegmentTierStore?,
    val credentialStore: CredentialStore,
    val aclAuthorizer: AclAuthorizer,
    private val server: KafkaServer,
    private val adminHttpServer: AdminHttpServer? = null,
) {

    private val closed = AtomicBoolean(false)

    val isActive: Boolean
        get() = scope.isActive

    val boundPort: Int
        get() = server.boundPort

    val adminBoundPort: Int?
        get() = adminHttpServer?.takeIf { it.isRunning }?.boundPort

    suspend fun start() {
        logStore.initialize()
        diskSpaceMonitor.refreshNow()
        metadata.initialize()
        kraftController.initialize()
        groupCoordinator.initialize()
        transactionCoordinator.initialize()
        // Bind TCP listener before starting KRaft & ReplicaManager so ephemeral boundPort (port=0) is ready
        server.start()
        adminHttpServer?.start()
        diskSpaceMonitor.start(scope)
        kraftController.start(scope)
        replicaManager.start(scope)
        groupCoordinator.start(scope)
        transactionCoordinator.start(scope)
        logCleaner.start(scope)
    }

    /**
     * Dynamically binds or updates the KRaft quorum voters on this running broker instance
     * (particularly useful for multi-node in-process tests binding ephemeral `--port=0` sockets).
     */
    suspend fun joinQuorum(voters: List<QuorumVoter>) {
        kraftController.configureQuorumVoters(voters)
    }

    suspend fun shutdown() {
        if (closed.compareAndSet(false, true)) {
            logger.info {
                "Shutting down KoKa Zero broker (nodeId=${config.nodeId}, port=${config.port}) — " +
                    metrics.snapshot().formatSummary(config.brokerId)
            }
            replicaManager.stop()
            kraftController.stop()
            adminHttpServer?.stop()
            server.stop()
            rpcClient.close()
            transactionCoordinator.stop()
            groupCoordinator.stop()
            logCleaner.stop()
            diskSpaceMonitor.stop()
            logStore.close()
            scope.cancel("Broker runtime closed")
        }
    }

    companion object {
        fun bootstrap(
            args: Array<String> = emptyArray(),
            env: Map<String, String> = System.getenv(),
            dispatcher: CoroutineDispatcher = Dispatchers.Default,
            clock: Clock = Clock.systemUTC(),
            electionTimeoutRangeMs: LongRange = KRaftController.DEFAULT_ELECTION_TIMEOUT_RANGE_MS,
            heartbeatIntervalMs: Long = KRaftController.DEFAULT_HEARTBEAT_INTERVAL_MS,
            brokerHeartbeatIntervalMs: Long = KRaftController.DEFAULT_BROKER_HEARTBEAT_INTERVAL_MS,
            brokerSessionTimeoutMs: Long = KRaftController.DEFAULT_BROKER_SESSION_TIMEOUT_MS,
            replicaLagTimeMaxMs: Long = ReplicaManager.DEFAULT_REPLICA_LAG_TIME_MAX_MS,
            leaderImbalanceCheckIntervalMs: Long? = null,
            rpcInterceptor: InterBrokerRpcInterceptor? = null,
            remoteTierStore: RemoteSegmentTierStore? = null,
            diskUsageProvider: DiskUsageProvider = FileStoreDiskUsageProvider,
        ): BrokerRuntime {
            val config = BrokerConfig.load(args = args, env = env)
            Files.createDirectories(config.logDir)

            val rootScope = CoroutineScope(
                SupervisorJob() + dispatcher + CoroutineName("koka-broker-${config.nodeId}"),
            )

            val metrics = BrokerMetrics()
            val tlsSettings = if (config.securityProtocol.usesTls) config.toTlsSettings() else null
            val serverSslContext = tlsSettings?.let(TlsSupport::buildSslContext)
            val clientSslContext = if (config.securityProtocol.usesTls) serverSslContext else null
            val saslAuthCache = SaslAuthCache(
                maxEntries = config.saslAuthCacheMaxEntries,
                ttlMs = config.saslAuthCacheTtlMs,
                clock = clock,
            )
            val credentialStore = CredentialStore(
                users = config.saslUsers,
                authCache = saslAuthCache,
            )
            val aclAuthorizer = AclAuthorizer(
                rules = config.aclRules,
                superUsers = config.aclSuperUsers,
                allowEveryoneIfNoAclFound = config.aclAllowEveryoneIfNoAclFound,
            )
            val interBrokerSasl = if (
                config.securityProtocol.usesSasl &&
                config.saslInterBrokerUsername != null &&
                config.saslInterBrokerPassword != null
            ) {
                InterBrokerSaslCredentials(
                    mechanism = config.saslInterBrokerMechanism,
                    username = config.saslInterBrokerUsername,
                    password = config.saslInterBrokerPassword,
                )
            } else {
                null
            }
            val ioLanes = IoLanes(
                historicalIoMaxMbps = config.historicalIoMaxMbps,
                metrics = metrics,
                clock = clock,
            )
            val effectiveRemoteTierStore = remoteTierStore ?: config.remoteStorageLocalDir?.let { dir ->
                LocalRemoteSegmentTierStore(rootDir = dir, clock = clock)
            }
            val diskSpaceMonitor = DiskSpaceMonitor(
                monitoredDir = config.logDir,
                thresholdPercent = config.diskCircuitBreakerPct,
                ioDispatcher = ioLanes.tailReadDispatcher,
                usageProvider = diskUsageProvider,
                clock = clock,
            )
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
                logMaxOpenFiles = config.logMaxOpenFiles,
                flushMode = config.flushMode,
                flushGroupMaxBatches = config.flushGroupMaxBatches,
                flushGroupLingerMs = config.flushGroupLingerMs,
                historicalIoMaxMbps = config.historicalIoMaxMbps,
                ioLanes = ioLanes,
                logBatchCacheBytes = config.logBatchCacheBytes,
                remoteTierStore = effectiveRemoteTierStore,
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
                remoteTierMinAgeMs = config.remoteStorageMinAgeMs,
                diskSpaceMonitor = diskSpaceMonitor,
            )
            val metadata = ClusterMetadata(logStore = logStore)
            val serverRef = AtomicReference<KafkaServer?>()
            val portProvider: () -> Int = {
                val srv = serverRef.get()
                val rawBound = if (srv != null && srv.isRunning) srv.boundPort else config.port
                config.resolveAdvertisedEndpoint(boundPort = rawBound).second
            }
            val advertisedEndpointProvider: () -> Pair<String, Int> = {
                val srv = serverRef.get()
                val rawBound = if (srv != null && srv.isRunning) srv.boundPort else config.port
                config.resolveAdvertisedEndpoint(boundPort = rawBound)
            }
            val advertisedHost = config.resolveAdvertisedEndpoint(boundPort = config.port).first

            val rpcClient = InterBrokerRpcClient(
                localNodeId = config.nodeId,
                maxResponseBytes = (config.maxRequestBytes.toLong() * 4L)
                    .coerceIn(
                        InterBrokerRpcClient.DEFAULT_REPLICA_FETCH_MAX_BYTES.toLong(),
                        InterBrokerRpcClient.DEFAULT_MAX_RESPONSE_BYTES.toLong(),
                    )
                    .toInt(),
                rpcInterceptor = rpcInterceptor,
                sslContext = clientSslContext,
                tlsSettings = tlsSettings,
                saslCredentials = interBrokerSasl,
            )
            val kraftController = KRaftController(
                nodeId = config.nodeId,
                clusterMetadata = metadata,
                logStore = logStore,
                rpcClient = rpcClient,
                localEndpointProvider = advertisedEndpointProvider,
                initialVoters = config.controllerQuorumVoters,
                maxRecordsBetweenSnapshots = config.metadataMaxRecordsBetweenSnapshots,
                electionTimeoutRangeMs = electionTimeoutRangeMs,
                heartbeatIntervalMs = heartbeatIntervalMs,
                brokerHeartbeatIntervalMs = brokerHeartbeatIntervalMs,
                brokerSessionTimeoutMs = brokerSessionTimeoutMs,
                leaderImbalanceCheckIntervalMs = leaderImbalanceCheckIntervalMs
                    ?: config.leaderImbalanceCheckIntervalMs,
                clock = clock,
            )
            val replicaManager = ReplicaManager(
                localNodeId = config.nodeId,
                clusterMetadata = metadata,
                logStore = logStore,
                kraftController = kraftController,
                rpcClient = rpcClient,
                replicaLagTimeMaxMs = replicaLagTimeMaxMs,
                clock = clock,
            )
            val internalTopicManager = InternalTopicManager(
                brokerId = config.brokerId,
                clusterMetadata = metadata,
                kraftController = kraftController,
                rpcClient = rpcClient,
            )
            val groupCoordinator = GroupCoordinator(
                clusterMetadata = metadata,
                logStore = logStore,
                brokerId = config.brokerId,
                offsetsTopicNumPartitions = config.offsetsTopicNumPartitions,
                offsetsTopicReplicationFactor = config.offsetsTopicReplicationFactor,
                minSessionTimeoutMs = config.groupMinSessionTimeoutMs,
                maxSessionTimeoutMs = config.groupMaxSessionTimeoutMs,
                initialRebalanceDelayMs = config.groupInitialRebalanceDelayMs,
                clock = clock,
                replicaManager = replicaManager,
                kraftController = kraftController,
                internalTopicManager = internalTopicManager,
            )
            val transactionCoordinator = TransactionCoordinator(
                clusterMetadata = metadata,
                logStore = logStore,
                brokerId = config.brokerId,
                transactionStateNumPartitions = config.transactionStateLogNumPartitions,
                transactionStateReplicationFactor = config.transactionStateLogReplicationFactor,
                maxTransactionTimeoutMs = config.transactionMaxTimeoutMs,
                clock = clock,
                replicaManager = replicaManager,
                kraftController = kraftController,
                rpcClient = rpcClient,
                internalTopicManager = internalTopicManager,
                groupCoordinator = groupCoordinator,
            )
            replicaManager.setBatchListener(transactionCoordinator)

            val router = RequestRouter.withDefaultApiVersions(
                additionalHandlers = listOf(
                    ProduceApi(
                        clusterMetadata = metadata,
                        logStore = logStore,
                        transactionCoordinator = transactionCoordinator,
                        replicaManager = replicaManager,
                        diskSpaceMonitor = diskSpaceMonitor,
                        metrics = metrics,
                    ),
                    FetchApi(
                        clusterMetadata = metadata,
                        logStore = logStore,
                        transactionCoordinator = transactionCoordinator,
                        replicaManager = replicaManager,
                    ),
                    MetadataApi(
                        clusterMetadata = metadata,
                        brokerId = config.brokerId,
                        advertisedHost = advertisedHost,
                        portProvider = portProvider,
                        kraftController = kraftController,
                    ),
                    OffsetCommitApi(groupCoordinator = groupCoordinator),
                    OffsetFetchApi(groupCoordinator = groupCoordinator),
                    FindCoordinatorApi(
                        brokerId = config.brokerId,
                        advertisedHost = advertisedHost,
                        portProvider = portProvider,
                        clusterMetadata = metadata,
                        groupCoordinator = groupCoordinator,
                        transactionCoordinator = transactionCoordinator,
                        kraftController = kraftController,
                    ),
                    JoinGroupApi(groupCoordinator = groupCoordinator),
                    HeartbeatApi(groupCoordinator = groupCoordinator),
                    LeaveGroupApi(groupCoordinator = groupCoordinator),
                    SyncGroupApi(groupCoordinator = groupCoordinator),
                    CreateTopicsApi(
                        clusterMetadata = metadata,
                        brokerId = config.brokerId,
                        kraftController = kraftController,
                        rpcClient = rpcClient,
                    ),
                    InitProducerIdApi(transactionCoordinator = transactionCoordinator),
                    AddPartitionsToTxnApi(transactionCoordinator = transactionCoordinator),
                    AddOffsetsToTxnApi(transactionCoordinator = transactionCoordinator),
                    EndTxnApi(transactionCoordinator = transactionCoordinator),
                    WriteTxnMarkersApi(transactionCoordinator = transactionCoordinator),
                    TxnOffsetCommitApi(groupCoordinator = groupCoordinator),
                    VoteApi(kraftController = kraftController),
                    RaftAppendApi(kraftController = kraftController),
                    AlterPartitionApi(kraftController = kraftController),
                    FetchSnapshotApi(kraftController = kraftController),
                    BrokerHeartbeatApi(kraftController = kraftController),
                    DescribeTopicPartitionsApi(clusterMetadata = metadata),
                    SaslHandshakeApi(enabledMechanisms = config.saslEnabledMechanisms),
                    SaslAuthenticateApi(
                        credentialStore = credentialStore,
                        metrics = metrics,
                    ),
                ),
                metrics = metrics,
                aclAuthorizer = aclAuthorizer,
                clusterMetadata = metadata,
            )
            val server = KafkaServer(
                config = config,
                router = router,
                parentJob = rootScope.coroutineContext.job,
                metrics = metrics,
                sslContext = serverSslContext,
                tlsSettings = tlsSettings,
            )
            serverRef.set(server)
            val adminHttpServer = if (config.adminPort > 0) {
                AdminHttpServer(
                    host = config.adminHost,
                    port = config.adminPort,
                    brokerId = config.brokerId,
                    metrics = metrics,
                    kraftController = kraftController,
                    metadata = metadata,
                    replicaManager = replicaManager,
                    groupCoordinator = groupCoordinator,
                    logStore = logStore,
                    diskSpaceMonitor = diskSpaceMonitor,
                    saslAuthCache = saslAuthCache,
                    isReadyProvider = { server.isRunning },
                    parentJob = rootScope.coroutineContext.job,
                )
            } else {
                null
            }

            logger.info {
                "Bootstrapped KoKa Zero broker: nodeId=${config.nodeId}, " +
                    "endpoint=${config.host}:${config.port}, logDir=${config.logDir}, " +
                    "quorumVoters=${config.controllerQuorumVoters}, " +
                    "advertisedListeners=${config.advertisedListeners}, " +
                    "snapshotIntervalRecords=${config.metadataMaxRecordsBetweenSnapshots}, " +
                    "segmentBytes=${config.segmentBytes}, indexIntervalBytes=${config.indexIntervalBytes}, " +
                    "cleanupPolicy=${config.cleanupPolicy.configValue}, retentionMs=${config.retentionMs}, " +
                    "retentionBytes=${config.retentionBytes}, cleanupIntervalMs=${config.logCleanupIntervalMs}, " +
                    "offsetsPartitions=${config.offsetsTopicNumPartitions}, " +
                    "txnStatePartitions=${config.transactionStateLogNumPartitions}, " +
                    "maxRequestBytes=${config.maxRequestBytes}, flushMode=${config.flushMode.configValue}, " +
                    "flushOnProduce=${config.flushOnProduce}, flushGroupMaxBatches=${config.flushGroupMaxBatches}, " +
                    "flushGroupLingerMs=${config.flushGroupLingerMs}, " +
                    "logMaxOpenFiles=${config.logMaxOpenFiles}, maxConnections=${config.maxConnections}, " +
                    "queuedMaxRequestBytes=${config.queuedMaxRequestBytes}, " +
                    "connectionsMaxIdleMs=${config.connectionsMaxIdleMs}, " +
                    "requestFrameTimeoutMs=${config.requestFrameTimeoutMs}, " +
                    "historicalIoMaxMbps=${config.historicalIoMaxMbps}, " +
                    "logBatchCacheBytes=${config.logBatchCacheBytes}, " +
                    "diskCircuitBreakerPct=${config.diskCircuitBreakerPct}, " +
                    "remoteStorageLocalDir=${config.remoteStorageLocalDir}, " +
                    "remoteStorageMinAgeMs=${config.remoteStorageMinAgeMs}, " +
                    "securityProtocol=${config.securityProtocol.configValue}, " +
                    "saslMechanisms=${config.saslEnabledMechanisms.map { it.wireName }}, " +
                    "aclRules=${config.aclRules.size}, " +
                    "adminPort=${config.adminPort}, " +
                    "metricsIntervalMs=${config.metricsReportIntervalMs}"
            }

            return BrokerRuntime(
                config = config,
                scope = rootScope,
                logStore = logStore,
                logCleaner = logCleaner,
                metadata = metadata,
                rpcClient = rpcClient,
                kraftController = kraftController,
                replicaManager = replicaManager,
                groupCoordinator = groupCoordinator,
                transactionCoordinator = transactionCoordinator,
                metrics = metrics,
                diskSpaceMonitor = diskSpaceMonitor,
                remoteTierStore = effectiveRemoteTierStore,
                credentialStore = credentialStore,
                aclAuthorizer = aclAuthorizer,
                server = server,
                adminHttpServer = adminHttpServer,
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
