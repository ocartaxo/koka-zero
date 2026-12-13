package br.com.ocartaxo.kokazero.storage.compression

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.api.CreateTopicsApiTest
import br.com.ocartaxo.kokazero.api.FetchApi
import br.com.ocartaxo.kokazero.api.FetchApiTest
import br.com.ocartaxo.kokazero.api.ProduceApi
import br.com.ocartaxo.kokazero.api.ProduceApiTest
import br.com.ocartaxo.kokazero.config.CleanupPolicy
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.Crc32c
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.storage.CorruptRecordBatchException
import br.com.ocartaxo.kokazero.storage.LogCleaner
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RecordEntry
import br.com.ocartaxo.kokazero.storage.RecordHeaderEntry
import br.com.ocartaxo.kokazero.storage.TopicName
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.readInt
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.xerial.snappy.Snappy
import java.nio.file.Path
import java.util.UUID
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class BatchCompressionTest {

    private val allFourCodecs = listOf(
        CompressionType.GZIP,
        CompressionType.SNAPPY,
        CompressionType.LZ4,
        CompressionType.ZSTD,
    )

    @Test
    fun `produces and fetches end-to-end across all 4 codecs preserving zero re-serialization and exact CRC32C`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val runtime = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--broker-id=0",
                "--port=0",
                "--log-dirs=$tempDir",
                "--flush-on-produce=true",
                "--metrics-interval-ms=0",
            ),
            env = emptyMap(),
        )
        runtime.start()

        try {
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", runtime.boundPort).use { sock ->
                    val input = sock.openReadChannel()
                    val output = sock.openWriteChannel(autoFlush = true)

                    // Create a 4-partition topic (one partition per compression codec)
                    output.writeFully(
                        BinaryWriter().apply {
                            writeSizePrefixed {
                                RequestHeader(ApiKey.CREATE_TOPICS.code, 7, CorrelationId(1), "comp-admin").writeV2(this)
                                writeBytes(
                                    CreateTopicsApiTest.buildCreateTopicsRequestBody(
                                        topics = listOf(
                                            CreateTopicsApiTest.Companion.TopicSpec("compressed-events", numPartitions = 4),
                                        ),
                                    ),
                                )
                            }
                        }.toByteArray(),
                    )
                    val ctLen = input.readInt()
                    val ctBytes = ByteArray(ctLen).also { input.readFully(it, 0, ctLen) }
                    val topicId = CreateTopicsApiTest.decodeCreateTopicsPayload(7, 1, ctBytes).single().topicId

                    val repetitivePayloadPrefix = "koka-zero-structured-coroutines-compressed-event-".repeat(12)

                    for ((partitionIdx, codec) in allFourCodecs.withIndex()) {
                        val records = (0 until 10).map { i ->
                            RecordEntry(
                                key = "key-$codec-$i".encodeToByteArray(),
                                value = "$repetitivePayloadPrefix#$i".encodeToByteArray(),
                                timestampDelta = i * 5L,
                                headers = listOf(RecordHeaderEntry("codec", codec.codecName.encodeToByteArray())),
                            )
                        }

                        val uncompressedReference = RecordBatchCodec.encodeBatch(
                            records = records,
                            baseOffset = 0L,
                            baseTimestamp = 1_710_000_000_000L,
                            compressionType = CompressionType.NONE,
                        )
                        // Encode client batch with arbitrary initial baseOffset (777L) to verify zero re-compression on offset assignment!
                        val clientBatch1 = RecordBatchCodec.encodeBatch(
                            records = records,
                            baseOffset = 777L,
                            baseTimestamp = 1_710_000_000_000L,
                            compressionType = codec,
                        )
                        val clientBatch2 = RecordBatchCodec.encodeBatch(
                            records = listOf(
                                RecordEntry(
                                    key = "tail-$codec".encodeToByteArray(),
                                    value = "final-$codec".encodeToByteArray(),
                                ),
                            ),
                            baseOffset = 0L,
                            baseTimestamp = 1_710_000_001_000L,
                            compressionType = codec,
                        )

                        // Verify actual compression achieved smaller wire footprint than uncompressed batch
                        assertTrue(
                            clientBatch1.size < uncompressedReference.size,
                            "Expected ${codec.codecName} batch (${clientBatch1.size}B) < uncompressed (${uncompressedReference.size}B)",
                        )
                        val originalCrc1 = RecordBatchCodec.readBatchCrc(clientBatch1)
                        val originalBodySlice1 = clientBatch1.copyOfRange(
                            RecordBatchCodec.BATCH_LENGTH_OFFSET,
                            clientBatch1.size,
                        )

                        // Produce batch 1 (offsets 0..9) and batch 2 (offset 10) over TCP
                        output.writeFully(
                            BinaryWriter().apply {
                                writeSizePrefixed {
                                    RequestHeader(
                                        ApiKey.PRODUCE.code,
                                        11,
                                        CorrelationId(100 + partitionIdx),
                                        "comp-prod",
                                    ).writeV2(this)
                                    writeBytes(
                                        ProduceApiTest.buildProduceRequestBody(
                                            topics = listOf(
                                                ProduceApiTest.Companion.TopicProduceSpec(
                                                    name = "compressed-events",
                                                    partitions = listOf(
                                                        ProduceApiTest.Companion.PartitionProduceSpec(
                                                            partitionIndex = partitionIdx,
                                                            recordsBytes = clientBatch1 + clientBatch2,
                                                        ),
                                                    ),
                                                ),
                                            ),
                                        ),
                                    )
                                }
                            }.toByteArray(),
                        )
                        val pLen = input.readInt()
                        val pRespBytes = ByteArray(pLen).also { input.readFully(it, 0, pLen) }
                        val pPart = ProduceApiTest.decodeProducePayload(100 + partitionIdx, pRespBytes)
                            .single()
                            .partitions
                            .single()
                        assertEquals(ErrorCode.NONE.code, pPart.errorCode)
                        assertEquals(0L, pPart.baseOffset)

                        // Fetch back over TCP (v16) and verify ZERO re-serialization + intact CRC32C + exact records
                        output.writeFully(
                            BinaryWriter().apply {
                                writeSizePrefixed {
                                    RequestHeader(
                                        ApiKey.FETCH.code,
                                        16,
                                        CorrelationId(200 + partitionIdx),
                                        "comp-cons",
                                    ).writeV2(this)
                                    writeBytes(
                                        FetchApiTest.buildFetchRequestBody(
                                            apiVersion = 16,
                                            topics = listOf(
                                                FetchApiTest.Companion.TopicFetchSpec(
                                                    topicId = topicId,
                                                    partitions = listOf(
                                                        FetchApiTest.Companion.PartitionFetchSpec(partitionIdx, 0L),
                                                    ),
                                                ),
                                            ),
                                        ),
                                    )
                                }
                            }.toByteArray(),
                        )
                        val fLen = input.readInt()
                        val fRespBytes = ByteArray(fLen).also { input.readFully(it, 0, fLen) }
                        val fetchedPart = FetchApiTest.decodeFetchPayload(200 + partitionIdx, fRespBytes)
                            .responses
                            .single()
                            .partitions
                            .single()

                        assertEquals(ErrorCode.NONE.code, fetchedPart.errorCode)
                        assertEquals(11L, fetchedPart.highWatermark)
                        val fetchedRaw = assertNotNull(fetchedPart.recordsBytes)

                        // Byte-for-byte zero re-serialization proof: bytes [8..batch1.size) (including CRC32C and compressed stream) are identical!
                        assertEquals(originalCrc1, RecordBatchCodec.readBatchCrc(fetchedRaw, 0))
                        assertTrue(RecordBatchCodec.verifyBatchCrc(fetchedRaw, 0))
                        assertContentEquals(
                            originalBodySlice1,
                            fetchedRaw.copyOfRange(RecordBatchCodec.BATCH_LENGTH_OFFSET, clientBatch1.size),
                        )

                        val decodedBatches = RecordBatchCodec.decodeAllBatches(fetchedRaw)
                        assertEquals(2, decodedBatches.size)
                        assertEquals(codec, decodedBatches[0].compressionType)
                        assertEquals(0L, decodedBatches[0].baseOffset)
                        assertEquals(9, decodedBatches[0].lastOffsetDelta)
                        assertEquals(10, decodedBatches[0].records.size)
                        assertEquals("$repetitivePayloadPrefix#0", decodedBatches[0].records.first().value?.decodeToString())
                        assertEquals("$repetitivePayloadPrefix#9", decodedBatches[0].records.last().value?.decodeToString())
                        assertEquals(codec.codecName, decodedBatches[0].records.first().headers.single().value?.decodeToString())

                        assertEquals(10L, decodedBatches[1].baseOffset)
                        assertEquals("final-$codec", decodedBatches[1].records.single().value?.decodeToString())
                    }
                }
            }
        } finally {
            runtime.shutdown()
        }
    }

    @Test
    fun `supports raw unframed Snappy payloads and compacts compressed closed segments cleanly`(
        @TempDir tempDir: Path,
    ) = runTest {
        val store = PartitionLogStore(
            logDir = tempDir,
            segmentBytes = 240,
            indexIntervalBytes = 64,
        )
        val topic = TopicName("compacted-compressed")
        val partition = PartitionId(0)

        // 1. Construct a batch using raw block Snappy (non-Xerial framing used by librdkafka/Go clients)
        val dummyUncompressed = RecordBatchCodec.encodeBatch(
            records = listOf(RecordEntry(key = "k-snappy".encodeToByteArray(), value = "v1-raw-snappy".encodeToByteArray())),
            compressionType = CompressionType.NONE,
        )
        val rawRecordsSection = dummyUncompressed.copyOfRange(RecordBatchCodec.HEADER_SIZE_BYTES, dummyUncompressed.size)
        val rawSnappyPayload = Snappy.compress(rawRecordsSection)
        val rawSnappyBatch = buildCustomCompressedBatch(
            attributes = CompressionType.SNAPPY.id.toShort(),
            lastOffsetDelta = 0,
            recordsCount = 1,
            compressedRecords = rawSnappyPayload,
        )

        store.append(topic, partition, rawSnappyBatch)

        // 2. Append compressed GZIP, LZ4, and ZSTD updates for the same keys so segments roll and LogCleaner compacts them
        for ((idx, codec) in listOf(CompressionType.GZIP, CompressionType.LZ4, CompressionType.ZSTD).withIndex()) {
            val batch = RecordBatchCodec.encodeBatch(
                records = listOf(
                    RecordEntry(
                        key = "k-snappy".encodeToByteArray(),
                        value = "v-updated-$idx-${"x".repeat(80)}".encodeToByteArray(),
                    ),
                    RecordEntry(
                        key = "k-keep".encodeToByteArray(),
                        value = "keep-$idx-${"y".repeat(80)}".encodeToByteArray(),
                    ),
                ),
                compressionType = codec,
            )
            store.append(topic, partition, batch)
        }

        assertTrue(store.listSegments(topic, partition).size >= 3)

        val cleaner = LogCleaner(
            logStore = store,
            cleanupPolicy = CleanupPolicy.COMPACT,
        )
        val summary = cleaner.runOnce()
        assertTrue(summary.compactedSegments >= 1)

        val afterCompaction = RecordBatchCodec.decodeAllBatches(
            store.read(topic, partition, LogOffset(0L), Int.MAX_VALUE).recordsBytes,
        )
        val latestByKey = LinkedHashMap<String, String?>()
        for (b in afterCompaction) {
            for (r in b.records) {
                latestByKey[r.key?.decodeToString().orEmpty()] = r.value?.decodeToString()
            }
        }
        assertEquals("v-updated-2-${"x".repeat(80)}", latestByKey["k-snappy"])
        assertEquals("keep-2-${"y".repeat(80)}", latestByKey["k-keep"])
    }

    @Test
    fun `defends against decompression bombs across all 4 codecs and rejects corrupted or unknown compression frames`(
        @TempDir tempDir: Path,
    ) = runTest {
        // Strict ceiling: max 8 KiB uncompressed per batch
        val strictLimitBytes = 8_192
        val store = PartitionLogStore(
            logDir = tempDir,
            maxUncompressedBatchBytes = strictLimitBytes,
        )
        val metadata = ClusterMetadata(store).also { it.initialize() }
        val topicId = UUID.randomUUID()
        val topic = TopicName("defensive-topic")
        metadata.registerTopic(
            name = topic,
            topicId = topicId,
            partitions = listOf(PartitionMetadata(PartitionId(0), topicId, 0, 0, 0, listOf(0), listOf(0))),
        )
        val produceApi = ProduceApi(clusterMetadata = metadata, logStore = store)
        val fetchApi = FetchApi(clusterMetadata = metadata, logStore = store)

        // 1. Decompression bomb defense: 64 KiB of zeros compresses to <= ~3.2 KiB on the wire (smaller than strictLimitBytes!),
        //    passing outer byte-size checks, yet expands 8x past strictLimitBytes (8 KiB)!
        val bombRecords = listOf(
            RecordEntry(
                key = "bomb".encodeToByteArray(),
                value = ByteArray(64 * 1024), // 64 KiB of 0x00
            ),
        )

        for (codec in allFourCodecs) {
            val bombBatch = RecordBatchCodec.encodeBatch(
                records = bombRecords,
                compressionType = codec,
            )
            // Confirm compressed wire size is well below strictLimitBytes (8 KiB) while expanding to > 64 KiB
            assertTrue(
                bombBatch.size < strictLimitBytes,
                "Expected compressed bomb for $codec (${bombBatch.size}B) < strictLimitBytes (${strictLimitBytes}B)",
            )

            assertFailsWith<DecompressionLimitExceededException> {
                store.append(topic, PartitionId(0), bombBatch)
            }

            // Via ProduceApi wire handler -> cleanly mapped to ErrorCode.CORRUPT_MESSAGE (2) without writing to disk!
            val prodResp = ProduceApiTest.decodeProduceResponse(
                expectedCorrelationId = 500 + codec.id,
                response = produceApi.handle(
                    RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(500 + codec.id), "attacker"),
                    BinaryReader(
                        ProduceApiTest.buildProduceRequestBody(
                            topics = listOf(
                                ProduceApiTest.Companion.TopicProduceSpec(
                                    name = topic.value,
                                    partitions = listOf(ProduceApiTest.Companion.PartitionProduceSpec(0, bombBatch)),
                                ),
                            ),
                        ),
                    ),
                ),
            )
            assertEquals(ErrorCode.CORRUPT_MESSAGE.code, prodResp.single().partitions.single().errorCode)
        }

        // Also test raw unframed Snappy bomb against DecompressionLimitExceededException
        val rawSnappyBomb = buildCustomCompressedBatch(
            attributes = CompressionType.SNAPPY.id.toShort(),
            lastOffsetDelta = 0,
            recordsCount = 1,
            compressedRecords = Snappy.compress(ByteArray(64 * 1024)),
        )
        assertFailsWith<DecompressionLimitExceededException> {
            store.append(topic, PartitionId(0), rawSnappyBomb)
        }

        // 2. Corrupted compressed streams (valid outer RecordBatch CRC32C, garbage inner compressed bytes)
        val garbageCompressed = byteArrayOf(0x13, 0x37, 0x42, 0x00, 0x7F, 0x55, 0x19, 0x01)
        for (codec in allFourCodecs) {
            val corruptInnerBatch = buildCustomCompressedBatch(
                attributes = codec.id.toShort(),
                lastOffsetDelta = 0,
                recordsCount = 1,
                compressedRecords = garbageCompressed,
            )
            assertFailsWith<CorruptRecordBatchException> {
                store.append(topic, PartitionId(0), corruptInnerBatch)
            }
            assertFailsWith<CorruptRecordBatchException> {
                RecordBatchCodec.decodeAllBatches(corruptInnerBatch)
            }
        }

        // 3. Reserved / unknown compression code (e.g. attributes & 0x07 == 6) with valid outer CRC32C
        val unknownCodecBatch = buildCustomCompressedBatch(
            attributes = 6,
            lastOffsetDelta = 0,
            recordsCount = 1,
            compressedRecords = byteArrayOf(1, 2, 3, 4),
        )
        assertFailsWith<CorruptRecordBatchException> {
            store.append(topic, PartitionId(0), unknownCodecBatch)
        }

        // 4. Valid small compressed batch still succeeds under the strict 2 KiB limit
        val validSmallBatch = RecordBatchCodec.encodeBatch(
            records = listOf(RecordEntry(key = "safe".encodeToByteArray(), value = "hello-zstd".encodeToByteArray())),
            compressionType = CompressionType.ZSTD,
        )
        val appended = store.append(topic, PartitionId(0), validSmallBatch)
        assertEquals(LogOffset(0L), appended.baseOffset)

        val fetchResp = FetchApiTest.decodeFetchResponse(
            expectedCorrelationId = 600,
            response = fetchApi.handle(
                RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(600), "safe-reader"),
                BinaryReader(
                    FetchApiTest.buildFetchRequestBody(
                        apiVersion = 16,
                        topics = listOf(
                            FetchApiTest.Companion.TopicFetchSpec(
                                topicId = topicId,
                                partitions = listOf(FetchApiTest.Companion.PartitionFetchSpec(0, 0L)),
                            ),
                        ),
                    ),
                ),
            ),
        )
        val decodedSafe = RecordBatchCodec.decodeAllBatches(
            assertNotNull(fetchResp.responses.single().partitions.single().recordsBytes),
            maxUncompressedBatchBytes = strictLimitBytes,
        )
        assertEquals("hello-zstd", decodedSafe.single().records.single().value?.decodeToString())
    }

    private fun buildCustomCompressedBatch(
        attributes: Short,
        lastOffsetDelta: Int,
        recordsCount: Int,
        compressedRecords: ByteArray,
    ): ByteArray {
        val batchLength = RecordBatchCodec.MIN_BATCH_LENGTH + compressedRecords.size
        val bytes = BinaryWriter(initialCapacity = RecordBatchCodec.BATCH_OVERHEAD_BYTES + batchLength).apply {
            writeInt64(0L) // baseOffset
            writeInt32(batchLength)
            writeInt32(0) // partitionLeaderEpoch
            writeInt8(RecordBatchCodec.MAGIC_V2)
            writeInt32(0) // CRC placeholder
            writeInt16(attributes)
            writeInt32(lastOffsetDelta)
            writeInt64(1_700_000_000_000L)
            writeInt64(1_700_000_000_000L)
            writeInt64(-1L)
            writeInt16((-1).toShort())
            writeInt32(-1)
            writeInt32(recordsCount)
            writeBytes(compressedRecords)
        }.toByteArray()

        val crc = Crc32c.computeInt(
            bytes = bytes,
            offset = RecordBatchCodec.ATTRIBUTES_OFFSET,
            length = bytes.size - RecordBatchCodec.ATTRIBUTES_OFFSET,
        )
        bytes[RecordBatchCodec.CRC_OFFSET] = (crc ushr 24).toByte()
        bytes[RecordBatchCodec.CRC_OFFSET + 1] = (crc ushr 16).toByte()
        bytes[RecordBatchCodec.CRC_OFFSET + 2] = (crc ushr 8).toByte()
        bytes[RecordBatchCodec.CRC_OFFSET + 3] = crc.toByte()
        return bytes
    }
}
