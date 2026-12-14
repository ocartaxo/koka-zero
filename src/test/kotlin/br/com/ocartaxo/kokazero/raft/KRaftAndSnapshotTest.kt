package br.com.ocartaxo.kokazero.raft

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.CorruptMetadataSnapshotException
import br.com.ocartaxo.kokazero.metadata.MetadataRecord
import br.com.ocartaxo.kokazero.metadata.MetadataSnapshotStore
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.TopicName
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import kotlin.streams.asSequence
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class KRaftAndSnapshotTest {

    @Test
    fun `writes CRC32C-verified compacted checkpoint truncates __cluster_metadata prefix and restores checkpoint plus suffix`(
        @TempDir tempDir: Path,
    ) = runTest {
        val nodeDir = tempDir.resolve("node-0")
        val logStore = PartitionLogStore(logDir = nodeDir, flushOnProduce = true)
        val snapshotStore = MetadataSnapshotStore()
        val metadata = ClusterMetadata(logStore = logStore, snapshotStore = snapshotStore)
        val rpcClient = InterBrokerRpcClient(localNodeId = 0)

        try {
            logStore.initialize()
            metadata.initialize()
            val controller = KRaftController(
                nodeId = 0,
                clusterMetadata = metadata,
                logStore = logStore,
                rpcClient = rpcClient,
                localEndpointProvider = { "127.0.0.1" to 19092 },
                maxRecordsBetweenSnapshots = 100, // manual snapshot trigger below
            )
            controller.initialize()
            controller.start(this)

            // Register 4 topics and mutate partition 0 ISR/leaderEpoch multiple times before snapshotting
            val topicIds = (1..4).associate { idx ->
                val name = TopicName("events-$idx")
                val id = UUID.randomUUID()
                metadata.registerTopic(
                    name = name,
                    topicId = id,
                    partitions = listOf(
                        PartitionMetadata(
                            partitionId = PartitionId(0),
                            topicId = id,
                            leaderId = 0,
                            leaderEpoch = 0,
                            replicas = listOf(0, 1, 2),
                            isr = listOf(0, 1, 2),
                        ),
                    ),
                )
                name to id
            }

            val events1Id = topicIds.getValue(TopicName("events-1"))
            // Apply 3 successive ISR/epoch updates on events-1 partition 0 (these intermediate mutations must compact!)
            for (epoch in 1..3) {
                controller.propose(
                    listOf(
                        MetadataRecord.PartitionRecord(
                            partitionId = PartitionId(0),
                            topicId = events1Id,
                            replicas = listOf(0, 1, 2),
                            isr = if (epoch == 3) listOf(0, 2) else listOf(0, 1, 2),
                            leaderId = 0,
                            leaderEpoch = epoch,
                            partitionEpoch = epoch,
                            offlineReplicas = if (epoch == 3) listOf(1) else emptyList(),
                        ),
                    ),
                )
            }

            val preSnapshotBatches = RecordBatchCodec.decodeAllBatches(
                logStore.read(ClusterMetadata.METADATA_TOPIC, ClusterMetadata.METADATA_PARTITION, LogOffset(0L), Int.MAX_VALUE)
                    .recordsBytes,
            )
            assertTrue(preSnapshotBatches.size >= 8, "Expected >= 8 Raft batches before snapshot, got ${preSnapshotBatches.size}")

            val createdSnap = assertNotNull(controller.createSnapshot())
            assertTrue(Files.isRegularFile(createdSnap.file))
            assertTrue(createdSnap.file.fileName.toString().endsWith(MetadataSnapshotStore.CHECKPOINT_SUFFIX))

            // Right after snapshot at tip, __cluster_metadata-0 suffix must be truncated to 0 batches!
            val postSnapshotRead = logStore.read(
                ClusterMetadata.METADATA_TOPIC,
                ClusterMetadata.METADATA_PARTITION,
                LogOffset(0L),
                Int.MAX_VALUE,
            )
            assertEquals(0, postSnapshotRead.sizeInBytes)

            // Append 1 trailing topic AFTER the snapshot so recovery must combine .checkpoint + log suffix
            val suffixTopicId = UUID.randomUUID()
            metadata.registerTopic(
                name = TopicName("post-snapshot-topic"),
                topicId = suffixTopicId,
                partitions = listOf(
                    PartitionMetadata(
                        partitionId = PartitionId(0),
                        topicId = suffixTopicId,
                        leaderId = 2,
                        leaderEpoch = 1,
                        replicas = listOf(2, 0),
                        isr = listOf(2, 0),
                    ),
                ),
            )
            val suffixBatches = RecordBatchCodec.decodeAllBatches(
                logStore.read(ClusterMetadata.METADATA_TOPIC, ClusterMetadata.METADATA_PARTITION, LogOffset(0L), Int.MAX_VALUE)
                    .recordsBytes,
            )
            assertEquals(1, suffixBatches.size)

            controller.stop()
        } finally {
            rpcClient.close()
        }

        // Cold restart from disk: verify .checkpoint + 1 suffix batch reconstructs all 5 topics and latest epochs
        val restartedStore = PartitionLogStore(logDir = nodeDir, flushOnProduce = true)
        val restartedMeta = ClusterMetadata(logStore = restartedStore)
        val restartedRpc = InterBrokerRpcClient(localNodeId = 0)
        try {
            restartedStore.initialize()
            restartedMeta.initialize()
            val restartedController = KRaftController(
                nodeId = 0,
                clusterMetadata = restartedMeta,
                logStore = restartedStore,
                rpcClient = restartedRpc,
                localEndpointProvider = { "127.0.0.1" to 19092 },
            )
            restartedController.initialize()

            assertEquals(5, restartedMeta.allTopics().size)
            val events1 = assertNotNull(restartedMeta.getTopic(TopicName("events-1")))
            val p0 = assertNotNull(events1.findPartition(PartitionId(0)))
            assertEquals(3, p0.leaderEpoch)
            assertEquals(listOf(0, 2), p0.isr)
            assertEquals(listOf(1), p0.offlineReplicas)

            val postSnap = assertNotNull(restartedMeta.getTopic(TopicName("post-snapshot-topic")))
            assertEquals(2, postSnap.partitions.single().leaderId)
            assertTrue(restartedController.currentStatus().snapshotLastIndex >= 8L)
        } finally {
            restartedRpc.close()
        }
    }

    @Test
    fun `detects corrupted checkpoint CRC32C and installs leader snapshot on lagging follower`(
        @TempDir tempDir: Path,
    ) = runTest {
        val snapshotStore = MetadataSnapshotStore()
        val snapDir = tempDir.resolve("corrupt-snap")
        val topicId = UUID.randomUUID()
        val written = snapshotStore.writeSnapshot(
            metadataPartitionDir = snapDir,
            lastIncludedIndex = 12L,
            lastIncludedTerm = 3L,
            records = listOf(
                MetadataRecord.BrokerRegistrationRecord(nodeId = 0, host = "127.0.0.1", port = 9092, epoch = 1L),
                MetadataRecord.TopicRecord(name = TopicName("payments"), topicId = topicId),
                MetadataRecord.PartitionRecord(
                    partitionId = PartitionId(0),
                    topicId = topicId,
                    replicas = listOf(0, 1),
                    isr = listOf(0, 1),
                    leaderId = 0,
                    leaderEpoch = 2,
                    partitionEpoch = 2,
                ),
            ),
        )

        // Flip a payload byte in rawCheckpointBytes and verify CRC32C rejection
        val tampered = written.rawCheckpointBytes.copyOf()
        tampered[tampered.lastIndex] = (tampered[tampered.lastIndex].toInt() xor 0x55).toByte()
        assertFailsWith<CorruptMetadataSnapshotException> {
            MetadataSnapshotStore.decodeCheckpointBytes(tampered)
        }

        // Install valid leader snapshot on an empty lagging follower via handleFetchSnapshot
        val followerDir = tempDir.resolve("follower-1")
        val followerStore = PartitionLogStore(logDir = followerDir, flushOnProduce = true)
        val followerMeta = ClusterMetadata(logStore = followerStore)
        val followerRpc = InterBrokerRpcClient(localNodeId = 1)
        try {
            followerStore.initialize()
            followerMeta.initialize()
            val followerController = KRaftController(
                nodeId = 1,
                clusterMetadata = followerMeta,
                logStore = followerStore,
                rpcClient = followerRpc,
                localEndpointProvider = { "127.0.0.1" to 19093 },
            )
            followerController.initialize()

            val resp = followerController.handleFetchSnapshot(
                FetchSnapshotRequestData(
                    clusterId = KRaftController.DEFAULT_CLUSTER_ID,
                    term = 3L,
                    leaderId = 0,
                    lastIncludedIndex = 12L,
                    lastIncludedTerm = 3L,
                    rawCheckpointBytes = written.rawCheckpointBytes,
                ),
            )
            assertEquals(ErrorCode.NONE, resp.errorCode)
            assertTrue(resp.success)
            assertEquals(12L, resp.snapshotIndex)

            val installedPayments = assertNotNull(followerMeta.getTopic(TopicName("payments")))
            assertEquals(topicId, installedPayments.topicId)
            assertEquals(2, installedPayments.partitions.single().leaderEpoch)

            val followerCheckpointFiles = Files.list(
                followerStore.partitionDirectory(ClusterMetadata.METADATA_TOPIC, ClusterMetadata.METADATA_PARTITION),
            ).use { s ->
                s.asSequence().filter { it.fileName.toString().endsWith(".checkpoint") }.toList()
            }
            assertEquals(1, followerCheckpointFiles.size)
        } finally {
            followerRpc.close()
        }
    }
}
