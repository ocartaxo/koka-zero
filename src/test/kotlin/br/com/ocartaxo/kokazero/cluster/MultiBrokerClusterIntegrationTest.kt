package br.com.ocartaxo.kokazero.cluster

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.config.QuorumVoter
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.MetadataSnapshotStore
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.raft.InterBrokerRpcClient
import br.com.ocartaxo.kokazero.raft.RaftRole
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RecordEntry
import br.com.ocartaxo.kokazero.storage.TopicName
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import kotlin.streams.asSequence
import kotlin.system.measureTimeMillis
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class MultiBrokerClusterIntegrationTest {

    @Test
    fun `runs 3-broker KRaft cluster with leader election acks=-1 replication leader failover dynamic ISR and metadata snapshots`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val nodes = LinkedHashMap<Int, BrokerRuntime>()
        val nodePorts = LinkedHashMap<Int, Int>()

        try {
            // 1. Boot 3 in-process BrokerRuntime nodes on ephemeral ports (--port=0) and join KRaft quorum
            for (nodeId in 0..2) {
                val nodeDir = tempDir.resolve("broker-$nodeId")
                val runtime = BrokerRuntime.bootstrap(
                    args = arrayOf(
                        "--node-id=$nodeId",
                        "--host=127.0.0.1",
                        "--port=0",
                        "--log-dir=$nodeDir",
                        "--flush-on-produce=true",
                        "--metadata-max-records-between-snapshots=6",
                        "--log-cleanup-interval-ms=0",
                        "--metrics-interval-ms=0",
                    ),
                    env = emptyMap(),
                    electionTimeoutRangeMs = 180L..340L,
                    heartbeatIntervalMs = 40L,
                    brokerHeartbeatIntervalMs = 60L,
                    brokerSessionTimeoutMs = 550L,
                    replicaLagTimeMaxMs = 450L,
                )
                runtime.start()
                nodes[nodeId] = runtime
                nodePorts[nodeId] = runtime.boundPort
            }

            val voters = (0..2).map { id ->
                QuorumVoter(nodeId = id, host = "127.0.0.1", port = nodePorts.getValue(id))
            }
            for (runtime in nodes.values) {
                runtime.joinQuorum(voters)
            }

            // 2. Wait for automatic KRaft leader election + all 3 brokers registered in ClusterMetadata
            val electedLeaderId = awaitCondition(timeoutMs = 8_000L) {
                val leaders = nodes.values.filter { it.kraftController.currentStatus().role == RaftRole.LEADER }
                val leader = leaders.singleOrNull() ?: return@awaitCondition null
                val leaderId = leader.config.nodeId
                val allAgreeAndRegistered = nodes.values.all { rt ->
                    rt.kraftController.currentLeaderId() == leaderId &&
                        rt.metadata.currentSnapshot().liveBrokers().map { it.nodeId } == listOf(0, 1, 2)
                }
                if (allAgreeAndRegistered) leaderId else null
            }

            val followerNodeId = (0..2).first { it != electedLeaderId }

            ActorSelectorManager(Dispatchers.IO).use { selector ->
                // 3. Verify ApiVersions (v4) advertises new KRaft & Replication RPCs and Metadata (v12) returns 3 brokers
                aSocket(selector).tcp().connect("127.0.0.1", nodePorts.getValue(followerNodeId)).use { followerSock ->
                    val input = followerSock.openReadChannel()
                    val output = followerSock.openWriteChannel(autoFlush = true)

                    sendFrame(output) {
                        RequestHeader(ApiKey.API_VERSIONS.code, 4, CorrelationId(100), "cluster-test").writeV2(this)
                        writeCompactString("koka-cluster-test")
                        writeCompactString("1.0")
                        writeEmptyTagBuffer()
                    }
                    val verReader = BinaryReader(readFrame(input))
                    ResponseHeader.readV0(verReader)
                    assertEquals(ErrorCode.NONE.code, verReader.readInt16())
                    val advertisedKeys = verReader.readCompactArray {
                        val k = readInt16()
                        readInt16()
                        readInt16()
                        skipTagBuffer()
                        k
                    }.toSet()
                    assertTrue(ApiKey.VOTE.code in advertisedKeys)
                    assertTrue(ApiKey.RAFT_APPEND.code in advertisedKeys)
                    assertTrue(ApiKey.ALTER_PARTITION.code in advertisedKeys)
                    assertTrue(ApiKey.FETCH_SNAPSHOT.code in advertisedKeys)
                    assertTrue(ApiKey.BROKER_HEARTBEAT.code in advertisedKeys)

                    // Reject invalid replicationFactor = 5 (> 3 live brokers)
                    val invalidRfRes = sendCreateTopic(
                        input = input,
                        output = output,
                        correlationId = 101,
                        topicName = "invalid-rf-topic",
                        numPartitions = 1,
                        replicationFactor = 5,
                    )
                    assertEquals(ErrorCode.INVALID_REPLICATION_FACTOR.code, invalidRfRes.first)

                    // Forward CreateTopics (numPartitions=3, replicationFactor=3) through a FOLLOWER broker!
                    val (createErr, createdTopicId) = sendCreateTopic(
                        input = input,
                        output = output,
                        correlationId = 102,
                        topicName = "replicated-orders",
                        numPartitions = 3,
                        replicationFactor = 3,
                    )
                    assertEquals(ErrorCode.NONE.code, createErr)
                    assertNotEquals(UUID(0L, 0L), createdTopicId)

                    // Wait until all 3 nodes apply "replicated-orders" via KRaft replication
                    awaitCondition(timeoutMs = 5_000L) {
                        val replicatedEverywhere = nodes.values.all { rt ->
                            val t = rt.metadata.getTopic(TopicName("replicated-orders"))
                            t != null && t.partitions.size == 3 && t.partitions.all { it.isr.size == 3 }
                        }
                        if (replicatedEverywhere) Unit else null
                    }

                    // Query Metadata v12 from the follower and verify 3 brokers, controllerId, and 3-way ISR
                    val metaView = fetchTopicMetadata(input, output, correlationId = 103, topicName = "replicated-orders")
                    assertEquals(listOf(0, 1, 2), metaView.brokerIds.sorted())
                    assertEquals(electedLeaderId, metaView.controllerId)
                    assertEquals(3, metaView.partitions.size)
                    // Leaders should span distinct brokers across the 3 partitions
                    assertEquals(setOf(0, 1, 2), metaView.partitions.map { it.leaderId }.toSet())
                    for (part in metaView.partitions) {
                        assertEquals(3, part.replicas.size)
                        assertEquals(3, part.isr.size)
                        assertTrue(part.offlineReplicas.isEmpty())
                    }
                }

                // 4. Test Produce(acks=-1) to leader, NOT_LEADER_OR_FOLLOWER rejection on follower, and Fetch replication
                val initialTopicMeta = assertNotNull(
                    nodes.getValue(electedLeaderId).metadata.getTopic(TopicName("replicated-orders")),
                )
                // Pick the partition currently led by electedLeaderId so killing electedLeaderId tests BOTH KRaft + Partition failover!
                val targetPartition = initialTopicMeta.partitions.first { it.leaderId == electedLeaderId }
                val targetPartIdx = targetPartition.partitionId.value
                val nonLeaderReplicaId = targetPartition.replicas.first { it != electedLeaderId }

                // Sending Produce to a follower replica must fail with NOT_LEADER_OR_FOLLOWER (6)
                aSocket(selector).tcp().connect("127.0.0.1", nodePorts.getValue(nonLeaderReplicaId)).use { sock ->
                    val input = sock.openReadChannel()
                    val output = sock.openWriteChannel(autoFlush = true)
                    val (err, _) = sendProduceBatch(
                        input = input,
                        output = output,
                        correlationId = 200,
                        topicName = "replicated-orders",
                        partitionIndex = targetPartIdx,
                        acks = -1,
                        records = listOf("should-be-rejected"),
                    )
                    assertEquals(ErrorCode.NOT_LEADER_OR_FOLLOWER.code, err)
                }

                // Sending Produce(acks=-1) to the partition leader must replicate across ISR and advance high_watermark
                aSocket(selector).tcp().connect("127.0.0.1", nodePorts.getValue(electedLeaderId)).use { leaderSock ->
                    val input = leaderSock.openReadChannel()
                    val output = leaderSock.openWriteChannel(autoFlush = true)

                    for (batchIdx in 0 until 3) {
                        val (err, baseOffset) = sendProduceBatch(
                            input = input,
                            output = output,
                            correlationId = 210 + batchIdx,
                            topicName = "replicated-orders",
                            partitionIndex = targetPartIdx,
                            acks = -1,
                            records = listOf("pre-failover-${batchIdx * 2}", "pre-failover-${batchIdx * 2 + 1}"),
                        )
                        assertEquals(ErrorCode.NONE.code, err)
                        assertEquals((batchIdx * 2).toLong(), baseOffset)
                    }

                    // Fetch from leader: all 6 records visible, highWatermark == 6
                    val leaderFetch = sendFetch(
                        input = input,
                        output = output,
                        correlationId = 220,
                        topicId = initialTopicMeta.topicId,
                        partitionIndex = targetPartIdx,
                        fetchOffset = 0L,
                        maxWaitMs = 400,
                    )
                    assertEquals(ErrorCode.NONE.code, leaderFetch.errorCode)
                    assertEquals(6L, leaderFetch.highWatermark)
                    assertEquals(
                        (0 until 6).map { "pre-failover-$it" },
                        leaderFetch.values,
                    )
                }

                // Verify follower replica ALSO durably persisted all 6 records on disk and serves them via Fetch!
                awaitCondition(timeoutMs = 4_000L) {
                    val followerNext = nodes.getValue(nonLeaderReplicaId)
                        .logStore
                        .nextOffset(TopicName("replicated-orders"), targetPartition.partitionId)
                        .value
                    if (followerNext == 6L) Unit else null
                }
                aSocket(selector).tcp().connect("127.0.0.1", nodePorts.getValue(nonLeaderReplicaId)).use { folSock ->
                    val input = folSock.openReadChannel()
                    val output = folSock.openWriteChannel(autoFlush = true)
                    val followerFetch = awaitCondition(timeoutMs = 3_000L) {
                        val res = sendFetch(
                            input = input,
                            output = output,
                            correlationId = 230,
                            topicId = initialTopicMeta.topicId,
                            partitionIndex = targetPartIdx,
                            fetchOffset = 0L,
                            maxWaitMs = 200,
                        )
                        if (res.highWatermark == 6L && res.values.size == 6) res else null
                    }
                    assertEquals((0 until 6).map { "pre-failover-$it" }, followerFetch.values)
                }

                // 5. Simulate abrupt failure of electedLeaderId (both KRaft controller leader and targetPartition leader!)
                val killedLeaderRuntime = assertNotNull(nodes.remove(electedLeaderId))
                killedLeaderRuntime.shutdown()

                // Wait for surviving 2-node quorum to elect a new KRaft controller AND fail over targetPartition leadership!
                val failoverPartState = awaitCondition(timeoutMs = 8_000L) {
                    val surviving = nodes.values.toList()
                    val newController = surviving.singleOrNull {
                        it.kraftController.currentStatus().role == RaftRole.LEADER
                    } ?: return@awaitCondition null

                    val allUpdated = surviving.all { rt ->
                        val p = rt.metadata.getTopic(TopicName("replicated-orders"))
                            ?.findPartition(targetPartition.partitionId)
                        p != null &&
                            p.leaderId != electedLeaderId &&
                            p.leaderId in nodes.keys &&
                            p.leaderEpoch >= 1 &&
                            electedLeaderId !in p.isr &&
                            p.isr.size == 2 &&
                            electedLeaderId in p.offlineReplicas &&
                            rt.kraftController.currentLeaderId() == newController.config.nodeId
                    }
                    if (!allUpdated) return@awaitCondition null
                    newController.metadata.getTopic(TopicName("replicated-orders"))
                        ?.findPartition(targetPartition.partitionId)
                }

                val newPartitionLeaderId = failoverPartState.leaderId
                assertNotEquals(electedLeaderId, newPartitionLeaderId)
                assertEquals(2, failoverPartState.isr.size)

                // 6. Produce(acks=-1) new records to the newly promoted partition leader and verify zero data loss!
                aSocket(selector).tcp().connect("127.0.0.1", nodePorts.getValue(newPartitionLeaderId)).use { newLeaderSock ->
                    val input = newLeaderSock.openReadChannel()
                    val output = newLeaderSock.openWriteChannel(autoFlush = true)

                    val (postErr, postBaseOffset) = sendProduceBatch(
                        input = input,
                        output = output,
                        correlationId = 300,
                        topicName = "replicated-orders",
                        partitionIndex = targetPartIdx,
                        acks = -1,
                        records = listOf("post-failover-6", "post-failover-7"),
                    )
                    assertEquals(ErrorCode.NONE.code, postErr)
                    assertEquals(6L, postBaseOffset)

                    val fullHistoryFetch = sendFetch(
                        input = input,
                        output = output,
                        correlationId = 301,
                        topicId = initialTopicMeta.topicId,
                        partitionIndex = targetPartIdx,
                        fetchOffset = 0L,
                        maxWaitMs = 400,
                    )
                    assertEquals(ErrorCode.NONE.code, fullHistoryFetch.errorCode)
                    assertEquals(8L, fullHistoryFetch.highWatermark)
                    assertEquals(
                        (0 until 6).map { "pre-failover-$it" } + listOf("post-failover-6", "post-failover-7"),
                        fullHistoryFetch.values,
                    )

                    // 7. Create additional topics to exceed metadata.max.records.between.snapshots (=6) and verify .checkpoint on disk!
                    for (idx in 1..6) {
                        val (tErr, _) = sendCreateTopic(
                            input = input,
                            output = output,
                            correlationId = 310 + idx,
                            topicName = "snap-topic-$idx",
                            numPartitions = 2,
                            replicationFactor = 2,
                        )
                        assertEquals(ErrorCode.NONE.code, tErr)
                    }
                }
            }

            // Verify every surviving node created a compacted .checkpoint file in __cluster_metadata-0
            val survivingNodeIds = nodes.keys.sorted()
            for (survivingId in survivingNodeIds) {
                val rt = nodes.getValue(survivingId)
                awaitCondition(timeoutMs = 5_000L) {
                    if (rt.kraftController.currentStatus().snapshotLastIndex > 0L) Unit else null
                }
                val metaDir = rt.logStore.partitionDirectory(
                    ClusterMetadata.METADATA_TOPIC,
                    ClusterMetadata.METADATA_PARTITION,
                )
                val checkpoints = Files.list(metaDir).use { stream ->
                    stream.asSequence()
                        .filter { it.fileName.toString().endsWith(MetadataSnapshotStore.CHECKPOINT_SUFFIX) }
                        .toList()
                }
                assertEquals(1, checkpoints.size, "Expected compacted .checkpoint file on node $survivingId")
            }

            // 8. Cold restart one surviving node from disk and verify full metadata & log restoration from .checkpoint + suffix
            val nodeToRestartId = survivingNodeIds.last()
            val restartDir = tempDir.resolve("broker-$nodeToRestartId")
            val oldInstance = assertNotNull(nodes.remove(nodeToRestartId))
            oldInstance.shutdown()

            val restartedNode = BrokerRuntime.bootstrap(
                args = arrayOf(
                    "--node-id=$nodeToRestartId",
                    "--host=127.0.0.1",
                    "--port=0",
                    "--log-dir=$restartDir",
                    "--flush-on-produce=true",
                    "--metadata-max-records-between-snapshots=6",
                    "--log-cleanup-interval-ms=0",
                    "--metrics-interval-ms=0",
                ),
                env = emptyMap(),
            )
            restartedNode.start()
            nodes[nodeToRestartId] = restartedNode

            val restoredOrders = assertNotNull(restartedNode.metadata.getTopic(TopicName("replicated-orders")))
            assertEquals(3, restoredOrders.partitions.size)
            for (idx in 1..6) {
                assertNotNull(restartedNode.metadata.getTopic(TopicName("snap-topic-$idx")))
            }
            assertEquals(
                8L,
                restartedNode.logStore.nextOffset(TopicName("replicated-orders"), targetPartitionValue(restoredOrders, electedLeaderId)).value,
            )
        } finally {
            for (runtime in nodes.values) {
                runCatching { runtime.shutdown() }
            }
        }
    }

    @Test
    fun `multiplexes concurrent InterBrokerRpcClient calls by CorrelationId and groups follower fetchers per leader without HoL blocking`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val nodes = LinkedHashMap<Int, BrokerRuntime>()
        val nodePorts = LinkedHashMap<Int, Int>()
        val testRpcClient = InterBrokerRpcClient(
            localNodeId = 99,
            defaultRpcTimeoutMs = 4_000L,
            maxInFlightPerConnection = 16,
        )

        try {
            for (nodeId in 0..2) {
                val nodeDir = tempDir.resolve("hol-broker-$nodeId")
                val runtime = BrokerRuntime.bootstrap(
                    args = arrayOf(
                        "--node-id=$nodeId",
                        "--host=127.0.0.1",
                        "--port=0",
                        "--log-dir=$nodeDir",
                        "--flush-on-produce=false",
                        "--log-cleanup-interval-ms=0",
                        "--metrics-interval-ms=0",
                    ),
                    env = emptyMap(),
                    electionTimeoutRangeMs = 180L..340L,
                    heartbeatIntervalMs = 40L,
                    brokerHeartbeatIntervalMs = 60L,
                    brokerSessionTimeoutMs = 600L,
                    replicaLagTimeMaxMs = 500L,
                )
                runtime.start()
                nodes[nodeId] = runtime
                nodePorts[nodeId] = runtime.boundPort
            }

            val voters = (0..2).map { id ->
                QuorumVoter(nodeId = id, host = "127.0.0.1", port = nodePorts.getValue(id))
            }
            for (runtime in nodes.values) {
                runtime.joinQuorum(voters)
            }

            val controllerId = awaitCondition(timeoutMs = 8_000L) {
                val leaders = nodes.values.filter { it.kraftController.currentStatus().role == RaftRole.LEADER }
                val leader = leaders.singleOrNull() ?: return@awaitCondition null
                val id = leader.config.nodeId
                val allReady = nodes.values.all { rt ->
                    rt.kraftController.currentLeaderId() == id &&
                        rt.metadata.currentSnapshot().liveBrokers().size == 3
                }
                if (allReady) id else null
            }

            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", nodePorts.getValue(controllerId)).use { adminSock ->
                    val input = adminSock.openReadChannel()
                    val output = adminSock.openWriteChannel(autoFlush = true)

                    // Create 3 topics x 6 partitions (RF = 3) -> 18 replicated partitions (6 led by each broker)
                    for (tIdx in 1..3) {
                        val (err, _) = sendCreateTopic(
                            input = input,
                            output = output,
                            correlationId = 500 + tIdx,
                            topicName = "grouped-topic-$tIdx",
                            numPartitions = 6,
                            replicationFactor = 3,
                        )
                        assertEquals(ErrorCode.NONE.code, err)
                    }
                }

                // Wait for all 3 nodes to converge on the 18 partitions AND verify ONLY 2 follower workers per node (1 per peer leader!)
                awaitCondition(timeoutMs = 6_000L) {
                    val converged = nodes.values.all { rt ->
                        val allTopicsReady = (1..3).all { tIdx ->
                            val meta = rt.metadata.getTopic(TopicName("grouped-topic-$tIdx"))
                            meta != null && meta.partitions.size == 6 && meta.partitions.all { it.isr.size == 3 }
                        }
                        val expectedPeerLeaders = (0..2).filter { it != rt.config.nodeId }.toSet()
                        allTopicsReady &&
                            rt.replicaManager.activeFollowerWorkerCount() == 2 &&
                            rt.replicaManager.activeFollowerLeaderIds() == expectedPeerLeaders
                    }
                    if (converged) Unit else null
                }

                // 1. Verify CorrelationId multiplexing & Semaphore bounded concurrency on a single InterBrokerRpcClient lane:
                // Launch 24 concurrent Metadata v12 requests (> maxInFlightPerConnection = 16) querying distinct topic names!
                val targetPort = nodePorts.getValue(controllerId)
                val concurrentResponses = (0 until 24).map { callIdx ->
                    val queriedTopic = "grouped-topic-${(callIdx % 3) + 1}"
                    async(Dispatchers.Default) {
                        val reader = assertNotNull(
                            testRpcClient.sendFlexibleRequest(
                                host = "127.0.0.1",
                                port = targetPort,
                                lane = InterBrokerRpcClient.ChannelLane.CONTROL,
                                apiKey = ApiKey.METADATA,
                                apiVersion = 12,
                            ) {
                                writeCompactNullableArray(listOf(queriedTopic)) { name ->
                                    writeUuid(UUID(0L, 0L))
                                    writeCompactNullableString(name)
                                    writeEmptyTagBuffer()
                                }
                                writeBoolean(false)
                                writeBoolean(false)
                                writeEmptyTagBuffer()
                            },
                        )
                        reader.readInt32() // throttle_time_ms
                        reader.readCompactArray {
                            readInt32()
                            readCompactString()
                            readInt32()
                            readCompactNullableString()
                            skipTagBuffer()
                        }
                        reader.readCompactNullableString() // cluster_id
                        reader.readInt32() // controller_id
                        val returnedTopicNames = reader.readCompactArray {
                            readInt16() // error_code
                            val name = readCompactNullableString()
                            readUuid()
                            readBoolean()
                            readCompactArray {
                                readInt16()
                                readInt32()
                                readInt32()
                                readInt32()
                                readCompactArray { readInt32() }
                                readCompactArray { readInt32() }
                                readCompactArray { readInt32() }
                                skipTagBuffer()
                            }
                            readInt32()
                            skipTagBuffer()
                            name
                        }
                        queriedTopic to returnedTopicNames.single()
                    }
                }.awaitAll()

                for ((expectedTopic, actualTopic) in concurrentResponses) {
                    assertEquals(expectedTopic, actualTopic, "Mismatched CorrelationId multiplexing response")
                }

                // 2. Verify zero 120ms head-of-line blocking: while 17 partitions stay completely idle,
                // produce 8 sequential acks=-1 batches to a single active partition and assert fast quorum commits!
                val activeTopicMeta = assertNotNull(
                    nodes.getValue(controllerId).metadata.getTopic(TopicName("grouped-topic-1")),
                )
                val activePart = activeTopicMeta.partitions.first { it.leaderId == controllerId }

                aSocket(selector).tcp().connect("127.0.0.1", targetPort).use { prodSock ->
                    val input = prodSock.openReadChannel()
                    val output = prodSock.openWriteChannel(autoFlush = true)

                    val elapsedMs = measureTimeMillis {
                        repeat(8) { idx ->
                            val (err, baseOff) = sendProduceBatch(
                                input = input,
                                output = output,
                                correlationId = 700 + idx,
                                topicName = "grouped-topic-1",
                                partitionIndex = activePart.partitionId.value,
                                acks = -1,
                                records = listOf("fast-msg-$idx"),
                            )
                            assertEquals(ErrorCode.NONE.code, err)
                            assertEquals(idx.toLong(), baseOff)
                        }
                    }
                    // With 5 sibling idle partitions on the same leader, per-partition HoL blocking would stall ~8 * 120ms+;
                    // grouped multi-partition Fetch wakes reactively on every append.
                    assertTrue(elapsedMs < 1_500L, "Expected fast grouped replication without HoL blocking, took ${elapsedMs}ms")
                }

                for (rt in nodes.values) {
                    awaitCondition(timeoutMs = 3_000L) {
                        val leo = rt.logStore.nextOffset(TopicName("grouped-topic-1"), activePart.partitionId).value
                        if (leo == 8L) Unit else null
                    }
                }

                // 3. Verify clean fail-fast of in-flight InterBrokerRpcClient requests when target broker socket drops
                val victimId = (0..2).first { it != controllerId }
                val victimPort = nodePorts.getValue(victimId)
                val victimTopic = assertNotNull(nodes.getValue(victimId).metadata.getTopic(TopicName("grouped-topic-2")))
                val victimPart = victimTopic.partitions.first { it.leaderId == victimId }

                val inFlightLongPoll = async(Dispatchers.Default) {
                    testRpcClient.sendFollowerFetch(
                        host = "127.0.0.1",
                        port = victimPort,
                        replicaId = 0,
                        queries = listOf(
                            br.com.ocartaxo.kokazero.raft.FollowerPartitionFetchQuery(
                                topicId = victimTopic.topicId,
                                partitionIndex = victimPart.partitionId.value,
                                leaderEpoch = victimPart.leaderEpoch,
                                fetchOffset = 0L,
                                logStartOffset = 0L,
                                partitionMaxBytes = 65_536,
                            ),
                        ),
                        maxWaitMs = 3_500,
                        minBytes = 1,
                        timeoutMs = 4_500L,
                    )
                }

                delay(60L)
                val droppedVictim = assertNotNull(nodes.remove(victimId))
                val dropElapsedMs = measureTimeMillis {
                    droppedVictim.shutdown()
                    assertNull(inFlightLongPoll.await())
                }
                assertTrue(
                    dropElapsedMs < 2_000L,
                    "Expected pending RPC to fail fast on socket close instead of waiting 4500ms timeout (took ${dropElapsedMs}ms)",
                )
            }
        } finally {
            runCatching { testRpcClient.close() }
            for (runtime in nodes.values) {
                runCatching { runtime.shutdown() }
            }
        }
    }

    private fun targetPartitionValue(
        topic: br.com.ocartaxo.kokazero.metadata.TopicMetadata,
        offlineBrokerId: Int,
    ) = topic.partitions.first { offlineBrokerId in it.offlineReplicas && it.leaderEpoch >= 1 }.partitionId

    private suspend fun <T : Any> awaitCondition(
        timeoutMs: Long,
        pollMs: Long = 35L,
        probe: suspend () -> T?,
    ): T = withTimeout(timeoutMs) {
        while (true) {
            val value = probe()
            if (value != null) {
                return@withTimeout value
            }
            delay(pollMs)
        }
        @Suppress("UNREACHABLE_CODE")
        error("Unreachable")
    }

    private suspend fun sendCreateTopic(
        input: ByteReadChannel,
        output: ByteWriteChannel,
        correlationId: Int,
        topicName: String,
        numPartitions: Int,
        replicationFactor: Short,
    ): Pair<Short, UUID> {
        sendFrame(output) {
            RequestHeader(ApiKey.CREATE_TOPICS.code, 7, CorrelationId(correlationId), "cluster-admin").writeV2(this)
            writeCompactArray(listOf(Unit)) {
                writeCompactString(topicName)
                writeInt32(numPartitions)
                writeInt16(replicationFactor)
                writeCompactArray(emptyList<Unit>()) {} // assignments
                writeCompactArray(emptyList<Unit>()) {} // configs
                writeEmptyTagBuffer()
            }
            writeInt32(5_000) // timeout_ms
            writeBoolean(false) // validate_only
            writeEmptyTagBuffer()
        }
        val reader = BinaryReader(readFrame(input))
        ResponseHeader.readV1(reader)
        reader.readInt32() // throttle_time_ms
        val results = reader.readCompactArray {
            readCompactString() // name
            val id = readUuid()
            val err = readInt16()
            readCompactNullableString() // error_message
            readInt32() // num_partitions
            readInt16() // replication_factor
            readCompactArray { skipTagBuffer() } // configs
            skipTagBuffer()
            err to id
        }
        reader.skipTagBuffer()
        return results.single()
    }

    private data class MetadataPartitionView(
        val partitionIndex: Int,
        val leaderId: Int,
        val leaderEpoch: Int,
        val replicas: List<Int>,
        val isr: List<Int>,
        val offlineReplicas: List<Int>,
    )

    private data class ClusterMetadataView(
        val brokerIds: List<Int>,
        val controllerId: Int,
        val partitions: List<MetadataPartitionView>,
    )

    private suspend fun fetchTopicMetadata(
        input: ByteReadChannel,
        output: ByteWriteChannel,
        correlationId: Int,
        topicName: String,
    ): ClusterMetadataView {
        sendFrame(output) {
            RequestHeader(ApiKey.METADATA.code, 12, CorrelationId(correlationId), "cluster-admin").writeV2(this)
            writeCompactNullableArray(listOf(topicName)) { name ->
                writeUuid(UUID(0L, 0L))
                writeCompactNullableString(name)
                writeEmptyTagBuffer()
            }
            writeBoolean(false) // allow_auto_topic_creation
            writeBoolean(false) // include_topic_authorized_operations
            writeEmptyTagBuffer()
        }
        val reader = BinaryReader(readFrame(input))
        ResponseHeader.readV1(reader)
        reader.readInt32() // throttle_time_ms
        val brokerIds = reader.readCompactArray {
            val id = readInt32()
            readCompactString() // host
            readInt32() // port
            readCompactNullableString() // rack
            skipTagBuffer()
            id
        }
        reader.readCompactNullableString() // cluster_id
        val controllerId = reader.readInt32()
        val topics = reader.readCompactArray {
            val err = readInt16()
            assertEquals(ErrorCode.NONE.code, err)
            readCompactNullableString() // name
            readUuid() // topic_id
            readBoolean() // is_internal
            val parts = readCompactArray {
                readInt16() // partition error_code
                val pIdx = readInt32()
                val leader = readInt32()
                val epoch = readInt32()
                val replicas = readCompactArray { readInt32() }
                val isr = readCompactArray { readInt32() }
                val offline = readCompactArray { readInt32() }
                skipTagBuffer()
                MetadataPartitionView(pIdx, leader, epoch, replicas, isr, offline)
            }
            readInt32() // topic_authorized_operations
            skipTagBuffer()
            parts
        }
        reader.skipTagBuffer()
        return ClusterMetadataView(
            brokerIds = brokerIds,
            controllerId = controllerId,
            partitions = topics.single(),
        )
    }

    private suspend fun sendProduceBatch(
        input: ByteReadChannel,
        output: ByteWriteChannel,
        correlationId: Int,
        topicName: String,
        partitionIndex: Int,
        acks: Short,
        records: List<String>,
    ): Pair<Short, Long> {
        val batchBytes = RecordBatchCodec.encodeBatch(
            records = records.mapIndexed { idx, v ->
                RecordEntry(
                    key = "k-$idx".encodeToByteArray(),
                    value = v.encodeToByteArray(),
                )
            },
            baseTimestamp = 1_700_000_000_000L,
        )
        sendFrame(output) {
            RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(correlationId), "cluster-producer").writeV2(this)
            writeCompactNullableString(null) // transactional_id
            writeInt16(acks)
            writeInt32(4_000) // timeout_ms
            writeCompactArray(listOf(Unit)) {
                writeCompactString(topicName)
                writeCompactArray(listOf(Unit)) {
                    writeInt32(partitionIndex)
                    writeCompactNullableBytes(batchBytes)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writeEmptyTagBuffer()
        }
        val reader = BinaryReader(readFrame(input))
        ResponseHeader.readV1(reader)
        val partResults = reader.readCompactArray {
            readCompactString() // topic name
            val pRes = readCompactArray {
                readInt32() // partition index
                val err = readInt16()
                val baseOffset = readInt64()
                readInt64() // log_append_time_ms
                readInt64() // log_start_offset
                readCompactArray { skipTagBuffer() } // record_errors
                readCompactNullableString() // error_message
                skipTagBuffer()
                err to baseOffset
            }
            skipTagBuffer()
            pRes.single()
        }
        reader.readInt32() // throttle_time_ms
        reader.skipTagBuffer()
        return partResults.single()
    }

    private data class DecodedFetchPartition(
        val errorCode: Short,
        val highWatermark: Long,
        val values: List<String>,
    )

    private suspend fun sendFetch(
        input: ByteReadChannel,
        output: ByteWriteChannel,
        correlationId: Int,
        topicId: UUID,
        partitionIndex: Int,
        fetchOffset: Long,
        maxWaitMs: Int,
    ): DecodedFetchPartition {
        sendFrame(output) {
            RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(correlationId), "cluster-consumer").writeV2(this)
            writeInt32(maxWaitMs)
            writeInt32(1) // min_bytes
            writeInt32(1_048_576) // max_bytes
            writeInt8(0) // isolation_level = READ_UNCOMMITTED
            writeInt32(0) // session_id
            writeInt32(-1) // session_epoch
            writeCompactArray(listOf(Unit)) {
                writeUuid(topicId)
                writeCompactArray(listOf(Unit)) {
                    writeInt32(partitionIndex)
                    writeInt32(-1) // current_leader_epoch
                    writeInt64(fetchOffset)
                    writeInt32(-1) // last_fetched_epoch
                    writeInt64(0L) // log_start_offset
                    writeInt32(1_048_576) // partition_max_bytes
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writeCompactArray(emptyList<Unit>()) {} // forgotten_topics_data
            writeCompactString("") // rack_id
            writeEmptyTagBuffer()
        }
        val reader = BinaryReader(readFrame(input))
        ResponseHeader.readV1(reader)
        reader.readInt32() // throttle_time_ms
        reader.readInt16() // top-level error_code
        reader.readInt32() // session_id
        val topics = reader.readCompactArray {
            readUuid()
            val parts = readCompactArray {
                readInt32() // partition_index
                val err = readInt16()
                val hw = readInt64()
                readInt64() // last_stable_offset
                readInt64() // log_start_offset
                readCompactNullableArray {
                    readInt64()
                    readInt64()
                    skipTagBuffer()
                }
                readInt32() // preferred_read_replica
                val rawRecords = readCompactNullableBytes()
                skipTagBuffer()
                val decodedValues = if (rawRecords != null && rawRecords.isNotEmpty()) {
                    RecordBatchCodec.decodeAllBatches(rawRecords)
                        .flatMap { it.records }
                        .mapNotNull { it.value?.decodeToString() }
                } else {
                    emptyList()
                }
                DecodedFetchPartition(err, hw, decodedValues)
            }
            skipTagBuffer()
            parts.single()
        }
        reader.skipTagBuffer()
        return topics.single()
    }

    private suspend fun sendFrame(output: ByteWriteChannel, block: BinaryWriter.() -> Unit) {
        val bytes = BinaryWriter().apply { writeSizePrefixed(block) }.toByteArray()
        output.writeFully(bytes, 0, bytes.size)
        output.flush()
    }

    private suspend fun readFrame(input: ByteReadChannel): ByteArray {
        val lenBuf = ByteArray(4)
        input.readFully(lenBuf, 0, 4)
        val len = BinaryReader(lenBuf).readInt32()
        val payload = ByteArray(len)
        input.readFully(payload, 0, len)
        return payload
    }
}
