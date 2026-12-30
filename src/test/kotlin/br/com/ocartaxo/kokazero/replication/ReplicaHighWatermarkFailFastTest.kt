package br.com.ocartaxo.kokazero.replication

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.api.ProduceApi
import br.com.ocartaxo.kokazero.api.ProduceApiTest
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.MetadataRecord
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.raft.InterBrokerRpcClient
import br.com.ocartaxo.kokazero.raft.KRaftController
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.TestLogFixtures
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.UUID
import kotlin.system.measureTimeMillis
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class ReplicaHighWatermarkFailFastTest {

    @Test
    fun `awaitHighWatermarkForLeader and ProduceApi abort immediately with NOT_LEADER_OR_FOLLOWER on leadership loss`(@TempDir tempDir: Path) = runBlocking {
        val logStore = PartitionLogStore(logDir = tempDir)
        logStore.initialize()
        val metadata = ClusterMetadata(logStore = logStore)
        metadata.initialize()
        val rpcClient = InterBrokerRpcClient(localNodeId = 0)
        val kraftController = KRaftController(
            nodeId = 0,
            clusterMetadata = metadata,
            logStore = logStore,
            rpcClient = rpcClient,
            localEndpointProvider = { "127.0.0.1" to 9092 },
        )
        val replicaManager = ReplicaManager(
            localNodeId = 0,
            clusterMetadata = metadata,
            logStore = logStore,
            kraftController = kraftController,
            rpcClient = rpcClient,
        )

        try {
            val topic = TopicName("fail-fast-topic")
            val topicId = UUID.randomUUID()
            val partitionId = PartitionId(0)
            val tp = TopicPartition(topic, partitionId)
            metadata.registerTopic(
                name = topic,
                topicId = topicId,
                partitions = listOf(
                    PartitionMetadata(
                        partitionId = partitionId,
                        topicId = topicId,
                        replicas = listOf(0, 1, 2),
                        isr = listOf(0, 1, 2),
                        leaderId = 0,
                        leaderEpoch = 1,
                        partitionEpoch = 1,
                    ),
                ),
            )

            val partMeta = metadata.getTopic(topic)!!.findPartition(partitionId)!!
            replicaManager.onLeaderLocalAppend(tp, partMeta, LogOffset(1L))

            // 1. Direct ReplicaManager check: waiting with 30s timeout must return NOT_LEADER in < 1000ms
            val waiter = async {
                replicaManager.awaitHighWatermarkForLeader(
                    tp = tp,
                    expectedLeaderEpoch = 1,
                    requiredOffset = LogOffset(1L),
                    timeoutMs = 30_000,
                )
            }
            delay(60L)
            metadata.applyCommittedRecords(
                listOf(
                    MetadataRecord.PartitionRecord(
                        partitionId = partitionId,
                        topicId = topicId,
                        replicas = listOf(0, 1, 2),
                        isr = listOf(1, 2),
                        leaderId = 1,
                        leaderEpoch = 2,
                        partitionEpoch = 2,
                    ),
                ),
            )
            val elapsedMs = measureTimeMillis {
                assertEquals(HighWatermarkWaitResult.NOT_LEADER, waiter.await())
            }
            assertTrue(elapsedMs < 1_500L, "Expected fast abort on leadership loss, took ${elapsedMs}ms")

            // 2. ProduceApi check: restore leadership on node 0 with epoch 3, then bump epoch/leader while Produce(acks=-1) waits
            metadata.applyCommittedRecords(
                listOf(
                    MetadataRecord.PartitionRecord(
                        partitionId = partitionId,
                        topicId = topicId,
                        replicas = listOf(0, 1, 2),
                        isr = listOf(0, 1, 2),
                        leaderId = 0,
                        leaderEpoch = 3,
                        partitionEpoch = 3,
                    ),
                ),
            )

            val produceApi = ProduceApi(
                clusterMetadata = metadata,
                logStore = logStore,
                replicaManager = replicaManager,
            )
            val reqBody = ProduceApiTest.buildProduceRequestBody(
                acks = -1,
                timeoutMs = 30_000,
                topics = listOf(
                    ProduceApiTest.Companion.TopicProduceSpec(
                        name = topic.value,
                        partitions = listOf(
                            ProduceApiTest.Companion.PartitionProduceSpec(
                                partitionIndex = 0,
                                recordsBytes = TestLogFixtures.singleRecordBatch(value = "msg"),
                            ),
                        ),
                    ),
                ),
            )
            val header = RequestHeader(
                apiKeyCode = ApiKey.PRODUCE.code,
                apiVersion = 11,
                correlationId = CorrelationId(42),
                clientId = "fail-fast-client",
            )
            val produceDeferred = async {
                produceApi.handle(header, BinaryReader(reqBody))
            }
            delay(60L)
            metadata.applyCommittedRecords(
                listOf(
                    MetadataRecord.PartitionRecord(
                        partitionId = partitionId,
                        topicId = topicId,
                        replicas = listOf(0, 1, 2),
                        isr = listOf(1, 2),
                        leaderId = 1,
                        leaderEpoch = 4,
                        partitionEpoch = 4,
                    ),
                ),
            )
            val resp = produceDeferred.await()
            val decoded = ProduceApiTest.decodeProduceResponse(42, resp)
            assertEquals(
                ErrorCode.NOT_LEADER_OR_FOLLOWER.code,
                decoded.single().partitions.single().errorCode,
            )
        } finally {
            rpcClient.close()
            logStore.close()
        }
    }

    @Test
    fun `idempotent InitProducerId with null transactionalId succeeds after lazy topic creation without returning coordinator errors`(@TempDir tempDir: Path) = runBlocking {
        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--broker-id=0",
                "--port=0",
                "--log-dirs=$tempDir",
                "--offsets-topic-replication-factor=1",
                "--transaction-state-log-replication-factor=1",
                "--metrics-interval-ms=0",
            ),
            env = emptyMap(),
        )
        runtime.start()
        try {
            val outcome = runtime.transactionCoordinator.initProducerId(
                transactionalIdRaw = null,
                transactionTimeoutMs = 60_000,
            )
            assertEquals(ErrorCode.NONE, outcome.errorCode)
            assertTrue(outcome.producerId >= 0L)
        } finally {
            runtime.shutdown()
        }
    }
}
