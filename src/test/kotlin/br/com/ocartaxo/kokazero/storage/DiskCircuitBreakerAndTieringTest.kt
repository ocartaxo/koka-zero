package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.api.CreateTopicsApiTest
import br.com.ocartaxo.kokazero.api.FetchApiTest
import br.com.ocartaxo.kokazero.api.ProduceApiTest
import br.com.ocartaxo.kokazero.config.CleanupPolicy
import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.coordinator.PartitionOffsetCommitInput
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.storage.compression.CompressionType
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.time.Clock
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class DiskCircuitBreakerAndTieringTest {

    @Test
    fun `DiskSpaceMonitor trips circuit breaker for user Produce while preserving internal topics and Fetch`(@TempDir tempDir: Path) = runBlocking {
        val logDir = tempDir.resolve("broker-logs")
        val simulatedDisk = AtomicReference(DiskUsageSnapshot(totalBytes = 1_000_000L, usableBytes = 200_000L)) // 80% used
        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--broker-id=0",
                "--port=0",
                "--log-dirs=$logDir",
                "--disk-circuit-breaker-pct=90.0",
                "--offsets-topic-replication-factor=1",
                "--transaction-state-log-replication-factor=1",
            ),
            env = emptyMap(),
            diskUsageProvider = DiskUsageProvider { simulatedDisk.get() },
        )
        runtime.start()

        try {
            val port = runtime.boundPort
            java.net.Socket("127.0.0.1", port).use { socket ->
                socket.soTimeout = 5_000
                val input = java.io.DataInputStream(socket.getInputStream())
                val output = java.io.DataOutputStream(socket.getOutputStream())

                // Create user topic while disk is healthy (80%)
                val createPayload = BinaryWriter().apply {
                    RequestHeader(ApiKey.CREATE_TOPICS.code, 7, CorrelationId(1), "breaker-test").writeV2(this)
                    writeBytes(
                        CreateTopicsApiTest.buildCreateTopicsRequestBody(
                            topics = listOf(CreateTopicsApiTest.Companion.TopicSpec("user-events", numPartitions = 1)),
                        ),
                    )
                }.toByteArray()
                writeFrame(output, createPayload)
                val createResp = CreateTopicsApiTest.decodeCreateTopicsPayload(7, 1, readFrameBytes(input))
                assertEquals(ErrorCode.NONE.code, createResp.single().errorCode)

                // Produce succeeds under threshold
                val batch0 = TestLogFixtures.singleRecordBatch(value = "before-trip")
                val prodOkPayload = BinaryWriter().apply {
                    RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(2), "breaker-test").writeV2(this)
                    writeBytes(
                        ProduceApiTest.buildProduceRequestBody(
                            topics = listOf(
                                ProduceApiTest.Companion.TopicProduceSpec(
                                    name = "user-events",
                                    partitions = listOf(ProduceApiTest.Companion.PartitionProduceSpec(0, batch0)),
                                ),
                            ),
                        ),
                    )
                }.toByteArray()
                writeFrame(output, prodOkPayload)
                val okResp = ProduceApiTest.decodeProducePayload(2, readFrameBytes(input))
                assertEquals(ErrorCode.NONE.code, okResp.single().partitions.single().errorCode)

                // Trip disk circuit breaker (>= 90%)
                simulatedDisk.set(DiskUsageSnapshot(totalBytes = 1_000_000L, usableBytes = 50_000L)) // 95% used
                val trippedStatus = runtime.diskSpaceMonitor.refreshNow()
                assertTrue(trippedStatus.tripped)

                // User Produce must be rejected with KAFKA_STORAGE_ERROR (56)
                val batch1 = TestLogFixtures.singleRecordBatch(value = "while-tripped")
                val prodRejectedPayload = BinaryWriter().apply {
                    RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(3), "breaker-test").writeV2(this)
                    writeBytes(
                        ProduceApiTest.buildProduceRequestBody(
                            topics = listOf(
                                ProduceApiTest.Companion.TopicProduceSpec(
                                    name = "user-events",
                                    partitions = listOf(ProduceApiTest.Companion.PartitionProduceSpec(0, batch1)),
                                ),
                            ),
                        ),
                    )
                }.toByteArray()
                writeFrame(output, prodRejectedPayload)
                val rejectedResp = ProduceApiTest.decodeProducePayload(3, readFrameBytes(input))
                assertEquals(
                    ErrorCode.KAFKA_STORAGE_ERROR.code,
                    rejectedResp.single().partitions.single().errorCode,
                )
                assertEquals(1L, runtime.metrics.snapshot().use.diskCircuitBreakerRejections)

                // Fetch on user topic still works while tripped
                val topicId = runtime.metadata.currentSnapshot().topicsByName[TopicName("user-events")]!!.topicId
                val fetchPayload = BinaryWriter().apply {
                    RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(4), "breaker-test").writeV2(this)
                    writeBytes(
                        FetchApiTest.buildFetchRequestBody(
                            topics = listOf(
                                FetchApiTest.Companion.TopicFetchSpec(
                                    topicId = topicId,
                                    partitions = listOf(
                                        FetchApiTest.Companion.PartitionFetchSpec(
                                            partitionIndex = 0,
                                            fetchOffset = 0L,
                                        ),
                                    ),
                                ),
                            ),
                            maxWaitMs = 0,
                        ),
                    )
                }.toByteArray()
                writeFrame(output, fetchPayload)
                val fetchResp = FetchApiTest.decodeFetchPayload(4, readFrameBytes(input))
                assertEquals(ErrorCode.NONE.code, fetchResp.responses.single().partitions.single().errorCode)

                // Internal topic operations (GroupCoordinator -> __consumer_offsets) still succeed while tripped!
                val commitOutcome = runtime.groupCoordinator.commitOffsets(
                    groupId = GroupId("cg-breaker"),
                    generationIdOrMemberEpoch = -1,
                    memberId = "",
                    groupInstanceId = null,
                    partitions = listOf(
                        PartitionOffsetCommitInput(
                            topic = TopicName("user-events"),
                            partition = PartitionId(0),
                            committedOffset = 1L,
                            committedMetadata = null,
                        ),
                    ),
                )
                assertEquals(ErrorCode.NONE, commitOutcome.single().errorCode)

                // Recover disk space below threshold (< 90%) -> user Produce succeeds again
                simulatedDisk.set(DiskUsageSnapshot(totalBytes = 1_000_000L, usableBytes = 300_000L)) // 70% used
                val clearedStatus = runtime.diskSpaceMonitor.refreshNow()
                assertFalse(clearedStatus.tripped)

                val prodRecoveredPayload = BinaryWriter().apply {
                    RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(6), "breaker-test").writeV2(this)
                    writeBytes(
                        ProduceApiTest.buildProduceRequestBody(
                            topics = listOf(
                                ProduceApiTest.Companion.TopicProduceSpec(
                                    name = "user-events",
                                    partitions = listOf(ProduceApiTest.Companion.PartitionProduceSpec(0, batch1)),
                                ),
                            ),
                        ),
                    )
                }.toByteArray()
                writeFrame(output, prodRecoveredPayload)
                val recoveredResp = ProduceApiTest.decodeProducePayload(6, readFrameBytes(input))
                assertEquals(ErrorCode.NONE.code, recoveredResp.single().partitions.single().errorCode)
            }
        } finally {
            runtime.shutdown()
        }
    }

    @Test
    fun `RemoteSegmentTierStore offloads closed segments, boots without downloading, hydrates on demand with CRC32C, and cleans up on retention`(@TempDir tempDir: Path) = runBlocking {
        val logDir = tempDir.resolve("logs")
        val s3Dir = tempDir.resolve("remote-s3")
        val metrics = BrokerMetrics()
        val tierStore = LocalRemoteSegmentTierStore(rootDir = s3Dir)

        val store1 = PartitionLogStore(
            logDir = logDir,
            segmentBytes = 200,
            indexIntervalBytes = 0,
            metrics = metrics,
            historicalIoMaxMbps = 2.0,
            logBatchCacheBytes = 0L, // force real hydration reads
            remoteTierStore = tierStore,
        )

        val topic = TopicName("tiered-events")
        val partition = PartitionId(0)

        try {
            // Append compressed & uncompressed batches across multiple segments
            repeat(6) { idx ->
                val batch = RecordBatchCodec.encodeBatch(
                    records = listOf(
                        RecordEntry(
                            key = "k-$idx".encodeToByteArray(),
                            value = "tiered-val-$idx-${"z".repeat(70)}".encodeToByteArray(),
                        ),
                    ),
                    compressionType = if (idx % 2 == 0) CompressionType.GZIP else CompressionType.NONE,
                )
                store1.append(topic, partition, batch)
            }

            val segmentsBefore = store1.listSegments(topic, partition)
            assertTrue(segmentsBefore.size >= 3, "Expected >= 3 segments, got ${segmentsBefore.size}")

            val firstBase = segmentsBefore.first().baseOffset.value
            val activeBase = segmentsBefore.last().baseOffset.value

            // Active segment and internal topics cannot be offloaded
            assertFalse(store1.offloadClosedSegment(topic, partition, activeBase))
            assertFalse(store1.offloadClosedSegment(GroupCoordinator.CONSUMER_OFFSETS_TOPIC, PartitionId(0), 0L))

            // Offload first closed segment
            assertTrue(store1.offloadClosedSegment(topic, partition, firstBase))
            assertEquals(1L, tierStore.uploadCount())
            assertEquals(1L, metrics.snapshot().use.remoteSegmentsOffloaded)

            val partDir = store1.partitionDirectory(topic, partition)
            val firstLogFile = partDir.resolve(SegmentFileNames.logFileName(firstBase))
            val firstMarkerFile = partDir.resolve(SegmentFileNames.remoteMarkerFileName(firstBase))
            assertFalse(Files.exists(firstLogFile), "Local .log should be deleted after offload")
            assertTrue(Files.isRegularFile(firstMarkerFile), ".s3 marker should exist")

            val marker = RemoteSegmentMarkerStore.readAndValidateOrNull(firstMarkerFile)
            assertNotNull(marker)
            assertEquals(firstBase, marker.baseOffset)
            assertTrue(tierStore.exists(marker.toDescriptor(TopicPartition(topic, partition))))

            val afterOffload = store1.listSegments(topic, partition)
            assertTrue(afterOffload.first().isOffloaded)
            assertFalse(afterOffload.last().isOffloaded)
        } finally {
            store1.close()
        }

        // Cold restart: boot must be O(1) without downloading remote objects
        val store2 = PartitionLogStore(
            logDir = logDir,
            segmentBytes = 200,
            indexIntervalBytes = 0,
            metrics = metrics,
            historicalIoMaxMbps = 2.0,
            logBatchCacheBytes = 0L,
            remoteTierStore = tierStore,
        )
        try {
            store2.initialize()
            assertEquals(0L, tierStore.downloadCount(), "Cold boot must not download offloaded segments")
            assertEquals(6L, store2.nextOffset(topic, partition).value)
            assertEquals(0L, store2.logStartOffset(topic, partition).value)
            assertTrue(store2.listSegments(topic, partition).first().isOffloaded)

            // Concurrent historical reads on offloaded segment coalesce via single-flight hydration
            val reads = (0..3).map {
                async {
                    store2.read(topic, partition, fetchOffset = LogOffset(0L), maxBytes = 65_536)
                }
            }.awaitAll()
            assertEquals(1L, tierStore.downloadCount(), "Single-flight hydration must download once")
            assertEquals(1L, metrics.snapshot().use.remoteSegmentsHydrated)

            for (res in reads) {
                val decoded = RecordBatchCodec.decodeAllBatches(res.recordsBytes)
                assertEquals(6, decoded.size)
                assertEquals(CompressionType.GZIP, decoded[0].compressionType)
                assertEquals("tiered-val-0-${"z".repeat(70)}", decoded[0].records.single().value?.decodeToString())
            }

            // Retention deletion on second closed segment cleans up both .s3 marker and remote object
            val segs = store2.listSegments(topic, partition)
            val secondClosedBase = segs[1].baseOffset.value
            assertTrue(store2.offloadClosedSegment(topic, partition, secondClosedBase))
            val partDir = store2.partitionDirectory(topic, partition)
            val secondMarkerFile = partDir.resolve(SegmentFileNames.remoteMarkerFileName(secondClosedBase))
            val secondMarker = assertNotNull(RemoteSegmentMarkerStore.readAndValidateOrNull(secondMarkerFile))

            val deleted = store2.deleteSizeExceededClosedSegments(topic, partition, retentionBytes = 1L)
            assertTrue(deleted >= 1)
            assertFalse(Files.exists(secondMarkerFile))
            assertFalse(tierStore.exists(secondMarker.toDescriptor(TopicPartition(topic, partition))))
        } finally {
            store2.close()
        }
    }

    @Test
    fun `tampered remote segment or s3 marker fails CRC32C validation and LogCleaner auto-offloads aged segments`(@TempDir tempDir: Path) = runBlocking {
        val logDir = tempDir.resolve("logs")
        val s3Dir = tempDir.resolve("remote-s3")
        val tierStore = LocalRemoteSegmentTierStore(rootDir = s3Dir)

        val store = PartitionLogStore(
            logDir = logDir,
            segmentBytes = 160,
            indexIntervalBytes = 0,
            logBatchCacheBytes = 0L,
            remoteTierStore = tierStore,
        )
        val topic = TopicName("tamper-tier")
        val partition = PartitionId(0)

        try {
            repeat(4) { idx ->
                store.append(
                    topic,
                    partition,
                    TestLogFixtures.singleRecordBatch(
                        value = "msg-$idx-${"a".repeat(60)}",
                        baseTimestamp = 1_000L + idx,
                    ),
                )
            }

            val cleaner = LogCleaner(
                logStore = store,
                retentionMs = -1L,
                retentionBytes = -1L,
                cleanupIntervalMs = 0L,
                cleanupPolicy = CleanupPolicy.DELETE,
                clock = Clock.fixed(java.time.Instant.ofEpochMilli(100_000L), java.time.ZoneOffset.UTC),
                remoteTierMinAgeMs = 10_000L,
            )
            val summary = cleaner.runOnce()
            assertTrue(summary.offloadedSegments >= 1)

            val firstSeg = store.listSegments(topic, partition).first()
            assertTrue(firstSeg.isOffloaded)

            val partDir = store.partitionDirectory(topic, partition)
            val markerFile = partDir.resolve(SegmentFileNames.remoteMarkerFileName(firstSeg.baseOffset.value))
            val marker = assertNotNull(RemoteSegmentMarkerStore.readAndValidateOrNull(markerFile))

            // Tamper remote object bytes -> hydration must fail with CorruptRemoteSegmentException
            val remoteObjPath = tierStore.resolveObjectPath(marker.remoteObjectKey)
            val remoteBytes = Files.readAllBytes(remoteObjPath)
            remoteBytes[remoteBytes.lastIndex] = (remoteBytes.last().toInt() xor 0xFF).toByte()
            Files.write(remoteObjPath, remoteBytes)

            assertFailsWith<CorruptRemoteSegmentException> {
                store.read(topic, partition, fetchOffset = LogOffset(0L), maxBytes = 65_536)
            }

            // Tamper .s3 marker bytes -> validation must fail with CorruptRemoteSegmentException
            val markerBytes = Files.readAllBytes(markerFile)
            markerBytes[markerBytes.lastIndex] = (markerBytes.last().toInt() xor 0xFF).toByte()
            Files.write(markerFile, markerBytes)

            assertFailsWith<CorruptRemoteSegmentException> {
                store.read(topic, partition, fetchOffset = LogOffset(0L), maxBytes = 65_536)
            }
        } finally {
            store.close()
        }
    }

    private fun writeFrame(output: java.io.DataOutputStream, payload: ByteArray) {
        output.writeInt(payload.size)
        output.write(payload)
        output.flush()
    }

    private fun readFrameBytes(input: java.io.DataInputStream): ByteArray {
        val size = input.readInt()
        val bytes = ByteArray(size)
        input.readFully(bytes)
        return bytes
    }
}
