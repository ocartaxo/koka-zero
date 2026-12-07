package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.api.FetchApi
import br.com.ocartaxo.kokazero.api.ProduceApi
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class SegmentRotationAndIndexTest {

    @Test
    fun `offsetIndex and timeIndex perform O(log N) binary searches accurately`() {
        val offsetIndex = OffsetIndex(
            listOf(
                OffsetIndexEntry(relativeOffset = 2, physicalPosition = 180),
                OffsetIndexEntry(relativeOffset = 6, physicalPosition = 540),
                OffsetIndexEntry(relativeOffset = 12, physicalPosition = 1080),
                OffsetIndexEntry(relativeOffset = 20, physicalPosition = 1800),
            ),
        )

        // Target before segment or before first sparse entry returns null (scan from byte 0)
        assertNull(offsetIndex.lookup(segmentBaseOffset = 100L, targetOffset = 99L))
        assertNull(offsetIndex.lookup(segmentBaseOffset = 100L, targetOffset = 101L))

        // Exact hit and between sparse entries
        assertEquals(
            OffsetIndexEntry(relativeOffset = 2, physicalPosition = 180),
            offsetIndex.lookup(segmentBaseOffset = 100L, targetOffset = 102L),
        )
        assertEquals(
            OffsetIndexEntry(relativeOffset = 6, physicalPosition = 540),
            offsetIndex.lookup(segmentBaseOffset = 100L, targetOffset = 110L),
        )
        assertEquals(
            OffsetIndexEntry(relativeOffset = 20, physicalPosition = 1800),
            offsetIndex.lookup(segmentBaseOffset = 100L, targetOffset = 999L),
        )

        val timeIndex = TimeIndex(
            listOf(
                TimeIndexEntry(timestamp = 1_000L, relativeOffset = 2),
                TimeIndexEntry(timestamp = 1_500L, relativeOffset = 5),
                TimeIndexEntry(timestamp = 1_500L, relativeOffset = 8),
                TimeIndexEntry(timestamp = 2_500L, relativeOffset = 14),
            ),
        )

        // Strictly < targetTimestamp so duplicate timestamps are never skipped
        assertNull(timeIndex.lookup(targetTimestamp = 1_000L))
        assertEquals(
            TimeIndexEntry(timestamp = 1_000L, relativeOffset = 2),
            timeIndex.lookup(targetTimestamp = 1_500L),
        )
        assertEquals(
            TimeIndexEntry(timestamp = 1_500L, relativeOffset = 8),
            timeIndex.lookup(targetTimestamp = 2_000L),
        )
        assertEquals(
            TimeIndexEntry(timestamp = 2_500L, relativeOffset = 14),
            timeIndex.lookup(targetTimestamp = 5_000L),
        )
    }

    @Test
    fun `rotates segments automatically when segmentBytes is reached and builds 8B offset and 12B time indices`(
        @TempDir tempDir: Path,
    ) = runTest {
        val sampleBatch = TestLogFixtures.singleRecordBatch(key = "k0", value = "payload-0000")
        // Allow ~3 single-record batches per segment and index every ~2 batches
        val segmentBytes = sampleBatch.size * 3 + 10
        val indexIntervalBytes = sampleBatch.size * 2 - 4

        val store = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = indexIntervalBytes,
        )
        val topic = TopicName("orders-segmented")
        val partition = PartitionId(0)

        val totalBatches = 10
        repeat(totalBatches) { idx ->
            val batch = TestLogFixtures.singleRecordBatch(
                key = "k-$idx",
                value = "payload-${"%04d".format(idx)}",
                baseTimestamp = 10_000L + idx * 100L,
            )
            val result = store.append(topic, partition, batch)
            assertEquals(LogOffset(idx.toLong()), result.baseOffset)
            assertEquals(LogOffset((idx + 1).toLong()), result.nextOffset)
        }

        // 10 batches with 3 per segment -> 4 segments with baseOffsets 0, 3, 6, 9
        val segments = store.listSegments(topic, partition)
        assertEquals(listOf(0L, 3L, 6L, 9L), segments.map { it.baseOffset.value })

        val partitionDir = tempDir.resolve("orders-segmented-0")
        for (base in listOf(0L, 3L, 6L, 9L)) {
            val prefix = SegmentFileNames.formatBaseOffset(base)
            val logFile = partitionDir.resolve("$prefix.log")
            val idxFile = partitionDir.resolve("$prefix.index")
            val timeIdxFile = partitionDir.resolve("$prefix.timeindex")

            assertTrue(Files.isRegularFile(logFile), "Missing $logFile")
            assertTrue(Files.isRegularFile(idxFile), "Missing $idxFile")
            assertTrue(Files.isRegularFile(timeIdxFile), "Missing $timeIdxFile")
            assertEquals(0L, Files.size(idxFile) % 8L)
            assertEquals(0L, Files.size(timeIdxFile) % 12L)
        }

        // First 3 closed segments have 3 batches each -> 1 sparse index entry at the 3rd batch (relOffset = 2)
        for (base in listOf(0L, 3L, 6L)) {
            val prefix = SegmentFileNames.formatBaseOffset(base)
            val idxBytes = Files.readAllBytes(partitionDir.resolve("$prefix.index"))
            val timeBytes = Files.readAllBytes(partitionDir.resolve("$prefix.timeindex"))
            assertEquals(8, idxBytes.size)
            assertEquals(12, timeBytes.size)

            val idxBuf = ByteBuffer.wrap(idxBytes)
            assertEquals(2, idxBuf.int) // relativeOffset = 2
            assertTrue(idxBuf.int > 0) // physicalPosition > 0

            val timeBuf = ByteBuffer.wrap(timeBytes)
            assertEquals(10_000L + (base + 2L) * 100L, timeBuf.long)
            assertEquals(2, timeBuf.int)
        }
    }

    @Test
    fun `performs O(log N) sparse lookup across multiple segments and reads seamlessly across segment boundaries`(
        @TempDir tempDir: Path,
    ) = runTest {
        val sampleBatch = TestLogFixtures.multiRecordBatch(
            listOf("k-00" to "msg-00", "k-01" to "msg-01"),
        )
        // 4 batches per segment (8 offsets per segment), sparse index every ~2 batches
        val store = PartitionLogStore(
            logDir = tempDir,
            segmentBytes = sampleBatch.size * 4 + 4,
            indexIntervalBytes = sampleBatch.size + 1,
        )
        val topic = TopicName("cross-segment")
        val partition = PartitionId(0)

        // Append 12 batches (24 records: offsets 0..23 across 3 segments: baseOffsets 0, 8, 16)
        repeat(12) { batchIdx ->
            val o1 = batchIdx * 2
            val o2 = o1 + 1
            store.append(
                topic,
                partition,
                TestLogFixtures.multiRecordBatch(
                    messages = listOf(
                        "k-${"%02d".format(o1)}" to "msg-${"%02d".format(o1)}",
                        "k-${"%02d".format(o2)}" to "msg-${"%02d".format(o2)}",
                    ),
                    baseTimestamp = 50_000L + o1 * 10L,
                ),
            )
        }

        assertEquals(listOf(0L, 8L, 16L), store.listSegments(topic, partition).map { it.baseOffset.value })

        // 1. Read across all 3 segment boundaries starting inside segment 0 (offset 5 -> batch baseOffset 4)
        val crossRead = store.read(topic, partition, fetchOffset = LogOffset(5L), maxBytes = 1_048_576)
        assertEquals(LogOffset(24L), crossRead.highWatermark)
        val decodedCross = RecordBatchCodec.decodeAllBatches(crossRead.recordsBytes)
        assertEquals((4..22 step 2).map { it.toLong() }, decodedCross.map { it.baseOffset })

        // 2. Read across segment 0 -> segment 1 boundary with a tight maxBytes budget (no offset gaps)
        val threeBatchesCap = sampleBatch.size * 3
        val boundedCross = store.read(topic, partition, fetchOffset = LogOffset(6L), maxBytes = threeBatchesCap)
        val decodedBounded = RecordBatchCodec.decodeAllBatches(boundedCross.recordsBytes)
        // Batch at 6 (end of seg 0), Batch at 8 (start of seg 1), Batch at 10 (seg 1)
        assertEquals(listOf(6L, 8L, 10L), decodedBounded.map { it.baseOffset })

        // 3. Direct lookup into the middle of segment 2 (offset 21 -> batch baseOffset 20)
        val seg2Read = store.read(topic, partition, fetchOffset = LogOffset(21L), maxBytes = 65_536)
        val decodedSeg2 = RecordBatchCodec.decodeAllBatches(seg2Read.recordsBytes)
        assertEquals(listOf(20L, 22L), decodedSeg2.map { it.baseOffset })
    }

    @Test
    fun `finds exact record offset by timestamp across multiple segments using timeindex`(
        @TempDir tempDir: Path,
    ) = runTest {
        val sampleBatch = TestLogFixtures.multiRecordBatch(listOf("a" to "1", "b" to "2"))
        val store = PartitionLogStore(
            logDir = tempDir,
            segmentBytes = sampleBatch.size * 2 + 8,
            indexIntervalBytes = 0, // index every batch
        )
        val topic = TopicName("audit-trail")
        val partition = PartitionId(0)

        // 6 batches * 2 records = 12 offsets (0..11) across 3 segments (baseOffsets 0, 4, 8)
        // Batch i has baseTimestamp = 1000 + i*100; record 0 has delta 0, record 1 has delta 1
        repeat(6) { batchIdx ->
            store.append(
                topic,
                partition,
                TestLogFixtures.multiRecordBatch(
                    messages = listOf("k0" to "v-${batchIdx * 2}", "k1" to "v-${batchIdx * 2 + 1}"),
                    baseTimestamp = 1_000L + batchIdx * 100L,
                ),
            )
        }

        // Before earliest timestamp -> offset 0 (ts 1000)
        val earliest = store.findOffsetByTimestamp(topic, partition, targetTimestamp = 500L)
        assertEquals(TimestampedOffset(offset = LogOffset(0L), timestamp = 1_000L), earliest)

        // Second record inside batch 2 (segment 1, batch baseOffset = 4, ts = 1200 and 1201)
        val midRecord = store.findOffsetByTimestamp(topic, partition, targetTimestamp = 1_201L)
        assertEquals(TimestampedOffset(offset = LogOffset(5L), timestamp = 1_201L), midRecord)

        // First record of batch 5 (segment 2, batch baseOffset = 10, ts = 1500)
        val lateRecord = store.findOffsetByTimestamp(topic, partition, targetTimestamp = 1_450L)
        assertEquals(TimestampedOffset(offset = LogOffset(10L), timestamp = 1_500L), lateRecord)

        // Beyond max timestamp -> null
        assertNull(store.findOffsetByTimestamp(topic, partition, targetTimestamp = 9_999L))
    }

    @Test
    fun `rebuilds missing truncated and corrupted index files automatically on broker startup`(
        @TempDir tempDir: Path,
    ) = runTest {
        val sampleBatch = TestLogFixtures.singleRecordBatch(key = "k", value = "v-0000")
        val segmentBytes = sampleBatch.size * 3 + 8
        val indexIntervalBytes = sampleBatch.size

        // Boot initial BrokerRuntime, create topic via metadata, and append 9 batches (3 segments: 0, 3, 6)
        val runtime1 = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--port=0",
                "--log-dirs=$tempDir",
                "--segment-bytes=$segmentBytes",
                "--index-interval-bytes=$indexIntervalBytes",
                "--metrics-interval-ms=0",
            ),
        )
        runtime1.start()

        val topic = TopicName("rebuild-test")
        val partition = PartitionId(0)
        runtime1.metadata.registerTopic(
            name = topic,
            topicId = UUID.randomUUID(),
            partitions = listOf(
                PartitionMetadata(
                    partitionId = partition,
                    topicId = UUID.randomUUID(),
                    leaderId = 0,
                    leaderEpoch = 0,
                    partitionEpoch = 0,
                    replicas = listOf(0),
                    isr = listOf(0),
                ),
            ),
        )

        repeat(9) { idx ->
            runtime1.logStore.append(
                topic,
                partition,
                TestLogFixtures.singleRecordBatch(
                    key = "k-$idx",
                    value = "v-${"%04d".format(idx)}",
                    baseTimestamp = 20_000L + idx * 50L,
                ),
            )
        }
        runtime1.shutdown()

        val partitionDir = tempDir.resolve("rebuild-test-0")
        val seg0Index = partitionDir.resolve("${SegmentFileNames.formatBaseOffset(0L)}.index")
        val seg0TimeIndex = partitionDir.resolve("${SegmentFileNames.formatBaseOffset(0L)}.timeindex")
        val seg3Index = partitionDir.resolve("${SegmentFileNames.formatBaseOffset(3L)}.index")
        val seg6TimeIndex = partitionDir.resolve("${SegmentFileNames.formatBaseOffset(6L)}.timeindex")

        val expectedSeg0IndexBytes = Files.readAllBytes(seg0Index)
        val expectedSeg0TimeBytes = Files.readAllBytes(seg0TimeIndex)
        assertTrue(expectedSeg0IndexBytes.isNotEmpty())

        // Simulate crash damage:
        // - Delete segment 0 .index and .timeindex completely
        Files.delete(seg0Index)
        Files.delete(seg0TimeIndex)
        // - Truncate segment 3 .index to a corrupt 5-byte non-aligned tail
        Files.write(seg3Index, ByteArray(5) { 0x7F }, StandardOpenOption.TRUNCATE_EXISTING)
        // - Truncate segment 6 .timeindex to 0 bytes
        Files.write(seg6TimeIndex, ByteArray(0), StandardOpenOption.TRUNCATE_EXISTING)

        // Start a new BrokerRuntime over the damaged logDir — startup must reconstruct all indices eagerly
        val runtime2 = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--port=0",
                "--log-dirs=$tempDir",
                "--segment-bytes=$segmentBytes",
                "--index-interval-bytes=$indexIntervalBytes",
                "--metrics-interval-ms=0",
            ),
        )
        runtime2.start()

        try {
            // Indices are already reconstructed on disk right after start(), before any Fetch/Produce
            assertTrue(Files.isRegularFile(seg0Index))
            assertTrue(Files.isRegularFile(seg0TimeIndex))
            assertEquals(expectedSeg0IndexBytes.toList(), Files.readAllBytes(seg0Index).toList())
            assertEquals(expectedSeg0TimeBytes.toList(), Files.readAllBytes(seg0TimeIndex).toList())
            assertTrue(Files.size(seg3Index) > 0L && Files.size(seg3Index) % 8L == 0L)
            assertTrue(Files.size(seg6TimeIndex) > 0L && Files.size(seg6TimeIndex) % 12L == 0L)

            // Verify reads and timestamp lookups across all 3 segments succeed after recovery
            val readAll = runtime2.logStore.read(topic, partition, LogOffset(0L), maxBytes = 1_048_576)
            val batches = RecordBatchCodec.decodeAllBatches(readAll.recordsBytes)
            assertEquals((0 until 9).map { it.toLong() }, batches.map { it.baseOffset })

            val tsLookup = runtime2.logStore.findOffsetByTimestamp(topic, partition, 20_250L)
            assertNotNull(tsLookup)
            assertEquals(LogOffset(5L), tsLookup.offset)
        } finally {
            runtime2.shutdown()
        }
    }

    @Test
    fun `produceApi and fetchApi stream records across rotated segments end to end`(@TempDir tempDir: Path) = runTest {
        val sampleBatch = TestLogFixtures.singleRecordBatch(key = "k", value = "val-00")
        val logStore = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = false,
            segmentBytes = sampleBatch.size * 2 + 4,
            indexIntervalBytes = sampleBatch.size,
        )
        val metadata = ClusterMetadata(logStore).also { it.initialize() }
        val topicId = UUID.randomUUID()
        metadata.registerTopic(
            name = TopicName("stream"),
            topicId = topicId,
            partitions = listOf(
                PartitionMetadata(
                    partitionId = PartitionId(0),
                    topicId = topicId,
                    leaderId = 0,
                    leaderEpoch = 0,
                    partitionEpoch = 0,
                    replicas = listOf(0),
                    isr = listOf(0),
                ),
            ),
        )

        val produceApi = ProduceApi(clusterMetadata = metadata, logStore = logStore)
        val fetchApi = FetchApi(clusterMetadata = metadata, logStore = logStore)

        // Issue 5 Produce v11 requests -> rotates into 3 segments (baseOffsets 0, 2, 4)
        repeat(5) { idx ->
            val reqBody = BinaryWriter().apply {
                writeCompactNullableString(null) // transactional_id
                writeInt16(-1) // acks
                writeInt32(5_000) // timeout_ms
                writeCompactArray(listOf(Unit)) {
                    writeCompactString("stream")
                    writeCompactArray(listOf(Unit)) {
                        writeInt32(0)
                        writeCompactNullableBytes(
                            TestLogFixtures.singleRecordBatch(key = "k-$idx", value = "val-$idx"),
                        )
                        writeEmptyTagBuffer()
                    }
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }.toByteArray()

            val resp = produceApi.handle(
                header = RequestHeader(
                    apiKeyCode = ApiKey.PRODUCE.code,
                    apiVersion = 11,
                    correlationId = CorrelationId(idx + 1),
                    clientId = "test-producer",
                ),
                reader = BinaryReader(reqBody),
            )
            assertEquals(false, resp.hasError)
        }

        assertEquals(listOf(0L, 2L, 4L), logStore.listSegments(TopicName("stream"), PartitionId(0)).map { it.baseOffset.value })

        // Issue Fetch v16 starting at offset 1 -> spans segments 0, 2, and 4
        val fetchReqBody = BinaryWriter().apply {
            writeInt32(0) // max_wait_ms
            writeInt32(1) // min_bytes
            writeInt32(1_048_576) // max_bytes
            writeInt8(0) // isolation_level
            writeInt32(0) // session_id
            writeInt32(0) // session_epoch
            writeCompactArray(listOf(Unit)) {
                writeUuid(topicId)
                writeCompactArray(listOf(Unit)) {
                    writeInt32(0) // partition
                    writeInt32(0) // current_leader_epoch
                    writeInt64(1L) // fetch_offset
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
        }.toByteArray()

        val fetchResp = fetchApi.handle(
            header = RequestHeader(
                apiKeyCode = ApiKey.FETCH.code,
                apiVersion = 16,
                correlationId = CorrelationId(99),
                clientId = "test-consumer",
            ),
            reader = BinaryReader(fetchReqBody),
        )
        val encodedBody = BinaryWriter().apply { fetchResp.writeBody(this) }.toByteArray()
        val respReader = BinaryReader(encodedBody)
        respReader.readInt32() // throttle_time_ms
        assertEquals(ErrorCode.NONE.code, respReader.readInt16())
        respReader.readInt32() // session_id
        val topics = respReader.readCompactArray(minElementBytes = 18) {
            val id = readUuid()
            val parts = readCompactArray(minElementBytes = 30) {
                val pIdx = readInt32()
                val err = readInt16()
                val hw = readInt64()
                readInt64() // lso
                val logStart = readInt64()
                readCompactNullableArray(minElementBytes = 16) {
                    readInt64()
                    readInt64()
                    skipTagBuffer()
                }
                readInt32() // preferred_read_replica
                val records = readCompactNullableBytes()
                skipTagBuffer()
                Triple(pIdx to err, hw to logStart, records)
            }
            skipTagBuffer()
            id to parts
        }

        assertEquals(1, topics.size)
        val (_, partData) = topics.single()
        val (idxAndErr, hwAndStart, recordsBytes) = partData.single()
        assertEquals(0 to ErrorCode.NONE.code, idxAndErr)
        assertEquals(5L to 0L, hwAndStart)
        assertNotNull(recordsBytes)
        val fetchedBatches = RecordBatchCodec.decodeAllBatches(recordsBytes)
        assertEquals(listOf(1L, 2L, 3L, 4L), fetchedBatches.map { it.baseOffset })
    }
}
