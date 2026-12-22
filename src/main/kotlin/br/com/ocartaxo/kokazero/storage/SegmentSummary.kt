package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.Crc32c
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption

/**
 * Compact sequence & offset descriptor of a single idempotent/transactional `RecordBatch` v2
 * retained inside a producer's 5-batch sliding deduplication window.
 */
data class ProducerBatchSequenceSummary(
    val baseSequence: Int,
    val lastSequence: Int,
    val baseOffset: Long,
    val lastOffset: Long,
)

/**
 * Per-producer sequence and fencing epoch state captured at a segment boundary or retention floor.
 */
data class ProducerSequenceSummary(
    val producerId: Long,
    val producerEpoch: Short,
    val lastSequence: Int,
    val hasEpochHistory: Boolean,
    val recentBatches: List<ProducerBatchSequenceSummary>,
)

/**
 * Control marker (`COMMIT` or `ABORT`) inside a segment that terminates a transaction opened in a prior segment.
 */
data class SegmentControlMarkerSummary(
    val producerId: Long,
    val producerEpoch: Short,
    val isCommit: Boolean,
    val controlBatchOffset: Long,
)

/**
 * Aborted transaction interval `[firstOffset..lastOffset]` completely contained within a single segment.
 */
data class SegmentAbortedTxnSummary(
    val producerId: Long,
    val firstOffset: Long,
    val lastOffset: Long,
)

/**
 * Uncommitted transaction opened at [firstOffset] inside a segment and still open when the segment closed.
 */
data class SegmentOpenTxnSummary(
    val producerId: Long,
    val firstOffset: Long,
)

/**
 * Immutable summary (`<20-digit-baseOffset>.sum`) of a closed partition segment enabling $O(1)$ startup
 * without scanning closed `.log` files while preserving full 5-batch idempotent sequence windows,
 * producer epochs, and `READ_COMMITTED` aborted/open transaction boundaries.
 */
data class SegmentSummary(
    val baseOffset: Long,
    val nextOffset: Long,
    val logSizeBytes: Long,
    val bytesSinceLastIndexEntry: Int,
    val maxTimestamp: Long,
    val offsetIndexEntryCount: Int,
    val offsetIndexCrc32c: Int,
    val timeIndexEntryCount: Int,
    val timeIndexCrc32c: Int,
    val producers: List<ProducerSequenceSummary> = emptyList(),
    val leadingControlMarkers: List<SegmentControlMarkerSummary> = emptyList(),
    val abortedTransactions: List<SegmentAbortedTxnSummary> = emptyList(),
    val openTransactions: List<SegmentOpenTxnSummary> = emptyList(),
)

/**
 * Persistent floor (`<partitionDir>/producer-floors.bin`) capturing producer fencing epochs,
 * 5-batch deduplication windows, and open transaction starts across closed segments deleted by retention
 * or dropped during compaction.
 */
data class ProducerFloorSnapshot(
    val upToOffsetExclusive: Long,
    val producers: Map<Long, ProducerSequenceSummary>,
    val openTransactions: Map<Long, Long> = emptyMap(),
) {
    companion object {
        fun foldRemovedSegments(
            existing: ProducerFloorSnapshot?,
            removedSummaries: List<SegmentSummary>,
            newLogStartOffset: Long,
        ): ProducerFloorSnapshot {
            val mergedProducers = LinkedHashMap<Long, MutableProducerWindow>()
            val mergedOpenTxns = LinkedHashMap<Long, Long>()

            if (existing != null) {
                for ((pid, summary) in existing.producers) {
                    mergedProducers[pid] = MutableProducerWindow.fromSummary(summary)
                }
                mergedOpenTxns.putAll(existing.openTransactions)
            }

            for (seg in removedSummaries.sortedBy { it.baseOffset }) {
                for (marker in seg.leadingControlMarkers) {
                    if (marker.producerId >= 0L) {
                        val win = mergedProducers[marker.producerId]
                        if (win != null) {
                            win.bumpEpochFromControlMarker(marker.producerEpoch)
                        } else {
                            mergedProducers[marker.producerId] = MutableProducerWindow(
                                producerId = marker.producerId,
                                producerEpoch = marker.producerEpoch,
                                lastSequence = RecordBatchCodec.NO_SEQUENCE,
                                hasEpochHistory = false,
                            )
                        }
                        mergedOpenTxns.remove(marker.producerId)
                    }
                }

                for (prod in seg.producers) {
                    if (prod.producerId < 0L) continue
                    val win = mergedProducers[prod.producerId]
                    if (win == null) {
                        mergedProducers[prod.producerId] = MutableProducerWindow.fromSummary(prod)
                    } else {
                        win.mergeSubsequentSummary(prod)
                    }
                }

                for (openTxn in seg.openTransactions) {
                    if (openTxn.producerId >= 0L) {
                        mergedOpenTxns.putIfAbsent(openTxn.producerId, openTxn.firstOffset)
                    }
                }
            }

            val finalProducers = LinkedHashMap<Long, ProducerSequenceSummary>(mergedProducers.size)
            for ((pid, win) in mergedProducers) {
                finalProducers[pid] = win.toSummary()
            }

            val maxRemovedNext = removedSummaries.maxOfOrNull { it.nextOffset } ?: 0L
            val effectiveCeiling = maxOf(
                existing?.upToOffsetExclusive ?: 0L,
                maxRemovedNext,
                newLogStartOffset,
            )

            return ProducerFloorSnapshot(
                upToOffsetExclusive = effectiveCeiling,
                producers = finalProducers,
                openTransactions = mergedOpenTxns,
            )
        }
    }
}

/**
 * Incremental builder tracking producer 5-batch sequence windows and transactional intervals across
 * sequential batches of a single segment.
 */
internal class SegmentSummaryBuilder {
    private val producers = LinkedHashMap<Long, MutableProducerWindow>()
    private val leadingControlMarkers = ArrayList<SegmentControlMarkerSummary>()
    private val abortedInSegment = ArrayList<SegmentAbortedTxnSummary>()
    private val openInSegment = LinkedHashMap<Long, Long>()

    fun onDataBatch(
        baseOffset: Long,
        lastOffsetDelta: Int,
        isTransactional: Boolean,
        producerId: Long,
        producerEpoch: Short,
        baseSequence: Int,
    ) {
        val lastOffset = baseOffset + lastOffsetDelta.toLong()
        if (producerId >= 0L && baseSequence >= 0) {
            val lastSequence = RecordBatchCodec.addSequenceNumber(baseSequence, lastOffsetDelta)
            val win = producers.getOrPut(producerId) {
                MutableProducerWindow(
                    producerId = producerId,
                    producerEpoch = producerEpoch,
                    lastSequence = lastSequence,
                    hasEpochHistory = false,
                )
            }
            win.recordBatch(
                epoch = producerEpoch,
                baseSequence = baseSequence,
                lastSequence = lastSequence,
                baseOffset = baseOffset,
                lastOffset = lastOffset,
            )
        }
        if (isTransactional && producerId >= 0L) {
            openInSegment.putIfAbsent(producerId, baseOffset)
        }
    }

    fun onControlBatch(
        controlBatchOffset: Long,
        producerId: Long,
        producerEpoch: Short,
        isCommit: Boolean?,
    ) {
        if (producerId >= 0L) {
            val win = producers[producerId]
            if (win != null) {
                win.bumpEpochFromControlMarker(producerEpoch)
            } else {
                producers[producerId] = MutableProducerWindow(
                    producerId = producerId,
                    producerEpoch = producerEpoch,
                    lastSequence = RecordBatchCodec.NO_SEQUENCE,
                    hasEpochHistory = false,
                )
            }

            if (isCommit != null) {
                val startedInThisSegment = openInSegment.remove(producerId)
                if (startedInThisSegment != null) {
                    if (!isCommit) {
                        abortedInSegment.add(
                            SegmentAbortedTxnSummary(
                                producerId = producerId,
                                firstOffset = startedInThisSegment,
                                lastOffset = controlBatchOffset,
                            ),
                        )
                    }
                } else {
                    leadingControlMarkers.add(
                        SegmentControlMarkerSummary(
                            producerId = producerId,
                            producerEpoch = producerEpoch,
                            isCommit = isCommit,
                            controlBatchOffset = controlBatchOffset,
                        ),
                    )
                }
            }
        }
    }

    fun build(
        baseOffset: Long,
        nextOffset: Long,
        logSizeBytes: Long,
        bytesSinceLastIndexEntry: Int,
        maxTimestamp: Long,
        offsetEntries: List<OffsetIndexEntry>,
        timeEntries: List<TimeIndexEntry>,
        offsetIndexCrc32c: Int = OffsetIndex.computeEntriesCrc32c(offsetEntries),
        timeIndexCrc32c: Int = TimeIndex.computeEntriesCrc32c(timeEntries),
    ): SegmentSummary = SegmentSummary(
        baseOffset = baseOffset,
        nextOffset = maxOf(baseOffset, nextOffset),
        logSizeBytes = logSizeBytes,
        bytesSinceLastIndexEntry = bytesSinceLastIndexEntry,
        maxTimestamp = maxTimestamp,
        offsetIndexEntryCount = offsetEntries.size,
        offsetIndexCrc32c = offsetIndexCrc32c,
        timeIndexEntryCount = timeEntries.size,
        timeIndexCrc32c = timeIndexCrc32c,
        producers = producers.values.map { it.toSummary() },
        leadingControlMarkers = leadingControlMarkers.toList(),
        abortedTransactions = abortedInSegment.toList(),
        openTransactions = openInSegment.entries.map { (pid, firstOff) ->
            SegmentOpenTxnSummary(producerId = pid, firstOffset = firstOff)
        },
    )
}

private class MutableProducerWindow(
    val producerId: Long,
    var producerEpoch: Short,
    var lastSequence: Int,
    var hasEpochHistory: Boolean,
) {
    val recentBatches = ArrayDeque<ProducerBatchSequenceSummary>(SegmentSummaryStore.MAX_RETAINED_PRODUCER_BATCHES)

    fun recordBatch(
        epoch: Short,
        baseSequence: Int,
        lastSequence: Int,
        baseOffset: Long,
        lastOffset: Long,
    ) {
        if (epoch != producerEpoch) {
            recentBatches.clear()
            producerEpoch = epoch
        }
        this.lastSequence = lastSequence
        this.hasEpochHistory = true
        if (recentBatches.size >= SegmentSummaryStore.MAX_RETAINED_PRODUCER_BATCHES) {
            recentBatches.removeFirst()
        }
        recentBatches.addLast(
            ProducerBatchSequenceSummary(
                baseSequence = baseSequence,
                lastSequence = lastSequence,
                baseOffset = baseOffset,
                lastOffset = lastOffset,
            ),
        )
    }

    fun bumpEpochFromControlMarker(markerEpoch: Short) {
        if (markerEpoch > producerEpoch) {
            recentBatches.clear()
            producerEpoch = markerEpoch
            lastSequence = RecordBatchCodec.NO_SEQUENCE
            hasEpochHistory = false
        }
    }

    fun mergeSubsequentSummary(next: ProducerSequenceSummary) {
        if (next.producerEpoch < producerEpoch) {
            return
        }
        if (next.recentBatches.isNotEmpty()) {
            for (batch in next.recentBatches) {
                recordBatch(
                    epoch = next.producerEpoch,
                    baseSequence = batch.baseSequence,
                    lastSequence = batch.lastSequence,
                    baseOffset = batch.baseOffset,
                    lastOffset = batch.lastOffset,
                )
            }
        } else if (next.producerEpoch > producerEpoch) {
            bumpEpochFromControlMarker(next.producerEpoch)
            if (next.hasEpochHistory) {
                lastSequence = next.lastSequence
                hasEpochHistory = true
            }
        } else if (next.hasEpochHistory && !hasEpochHistory) {
            lastSequence = next.lastSequence
            hasEpochHistory = true
        }
    }

    fun toSummary(): ProducerSequenceSummary = ProducerSequenceSummary(
        producerId = producerId,
        producerEpoch = producerEpoch,
        lastSequence = lastSequence,
        hasEpochHistory = hasEpochHistory,
        recentBatches = recentBatches.toList(),
    )

    companion object {
        fun fromSummary(summary: ProducerSequenceSummary): MutableProducerWindow =
            MutableProducerWindow(
                producerId = summary.producerId,
                producerEpoch = summary.producerEpoch,
                lastSequence = summary.lastSequence,
                hasEpochHistory = summary.hasEpochHistory,
            ).also { win ->
                for (batch in summary.recentBatches.takeLast(SegmentSummaryStore.MAX_RETAINED_PRODUCER_BATCHES)) {
                    win.recentBatches.addLast(batch)
                }
            }
    }
}

/**
 * Atomic binary codec & persistence helper for `<20-digit-baseOffset>.sum` files
 * (`magic = "KZSS"`, Castagnoli `CRC32C`, `.tmp` + `fsync` + `ATOMIC_MOVE`).
 */
object SegmentSummaryStore {
    const val MAGIC_KZSS: Int = 0x4B5A5353 // "KZSS"
    const val FORMAT_VERSION: Short = 1
    const val MAX_RETAINED_PRODUCER_BATCHES: Int = 5

    private const val HEADER_PREFIX_BYTES: Int = 8 // magic(4) + crc32c(4)
    private const val MIN_SUMMARY_BYTES: Int = HEADER_PREFIX_BYTES + 2 + 8 + 8 + 8 + 4 + 8 + 16 + 16
    private const val MAX_PRODUCERS_PER_SUMMARY: Int = 1_000_000
    private const val MAX_MARKERS_PER_SUMMARY: Int = 1_000_000

    fun writeAtomically(summaryFile: Path, summary: SegmentSummary) {
        val encoded = encode(summary)
        writeBytesAtomicallyWithFsync(summaryFile, encoded)
    }

    fun readAndValidateOrNull(summaryFile: Path): SegmentSummary? {
        if (!Files.isRegularFile(summaryFile)) return null
        val raw = runCatching { Files.readAllBytes(summaryFile) }.getOrNull() ?: return null
        return runCatching { decodeOrNull(raw) }.getOrNull()
    }

    fun encode(summary: SegmentSummary): ByteArray {
        val bodyBytes = BinaryWriter(initialCapacity = 128).apply {
            writeInt16(FORMAT_VERSION)
            writeInt64(summary.baseOffset)
            writeInt64(summary.nextOffset)
            writeInt64(summary.logSizeBytes)
            writeInt32(summary.bytesSinceLastIndexEntry)
            writeInt64(summary.maxTimestamp)
            writeInt32(summary.offsetIndexEntryCount)
            writeInt32(summary.offsetIndexCrc32c)
            writeInt32(summary.timeIndexEntryCount)
            writeInt32(summary.timeIndexCrc32c)

            writeProducerList(this, summary.producers)

            writeInt32(summary.leadingControlMarkers.size)
            for (marker in summary.leadingControlMarkers) {
                writeInt64(marker.producerId)
                writeInt16(marker.producerEpoch)
                writeBoolean(marker.isCommit)
                writeInt64(marker.controlBatchOffset)
            }

            writeInt32(summary.abortedTransactions.size)
            for (aborted in summary.abortedTransactions) {
                writeInt64(aborted.producerId)
                writeInt64(aborted.firstOffset)
                writeInt64(aborted.lastOffset)
            }

            writeInt32(summary.openTransactions.size)
            for (open in summary.openTransactions) {
                writeInt64(open.producerId)
                writeInt64(open.firstOffset)
            }
        }.toByteArray()

        val crc = Crc32c.computeInt(bodyBytes)
        return BinaryWriter(initialCapacity = HEADER_PREFIX_BYTES + bodyBytes.size).apply {
            writeInt32(MAGIC_KZSS)
            writeInt32(crc)
            writeBytes(bodyBytes)
        }.toByteArray()
    }

    fun decodeOrNull(rawBytes: ByteArray): SegmentSummary? {
        if (rawBytes.size < MIN_SUMMARY_BYTES) return null
        val reader = BinaryReader(rawBytes)
        if (reader.readInt32() != MAGIC_KZSS) return null
        val expectedCrc = reader.readInt32()
        if (!Crc32c.verify(rawBytes, offset = HEADER_PREFIX_BYTES, length = rawBytes.size - HEADER_PREFIX_BYTES, expectedCrc = expectedCrc)) {
            return null
        }

        val version = reader.readInt16()
        if (version != FORMAT_VERSION) return null

        val baseOffset = reader.readInt64()
        val nextOffset = reader.readInt64()
        val logSizeBytes = reader.readInt64()
        val bytesSinceLastIndex = reader.readInt32()
        val maxTimestamp = reader.readInt64()
        val offsetIndexCount = reader.readInt32()
        val offsetIndexCrc = reader.readInt32()
        val timeIndexCount = reader.readInt32()
        val timeIndexCrc = reader.readInt32()

        if (
            baseOffset < 0L ||
            nextOffset < baseOffset ||
            logSizeBytes < 0L ||
            bytesSinceLastIndex < 0 ||
            offsetIndexCount < 0 ||
            timeIndexCount < 0
        ) {
            return null
        }

        val producers = readProducerListOrNull(reader) ?: return null

        if (reader.remaining < 4) return null
        val leadingCount = reader.readInt32()
        if (leadingCount < 0 || leadingCount > MAX_MARKERS_PER_SUMMARY || reader.remaining < leadingCount.toLong() * 19L) {
            return null
        }
        val leadingMarkers = ArrayList<SegmentControlMarkerSummary>(leadingCount)
        repeat(leadingCount) {
            val pid = reader.readInt64()
            val epoch = reader.readInt16()
            val isCommit = reader.readBoolean()
            val ctrlOffset = reader.readInt64()
            leadingMarkers.add(
                SegmentControlMarkerSummary(
                    producerId = pid,
                    producerEpoch = epoch,
                    isCommit = isCommit,
                    controlBatchOffset = ctrlOffset,
                ),
            )
        }

        if (reader.remaining < 4) return null
        val abortedCount = reader.readInt32()
        if (abortedCount < 0 || abortedCount > MAX_MARKERS_PER_SUMMARY || reader.remaining < abortedCount.toLong() * 24L) {
            return null
        }
        val abortedTxns = ArrayList<SegmentAbortedTxnSummary>(abortedCount)
        repeat(abortedCount) {
            val pid = reader.readInt64()
            val firstOff = reader.readInt64()
            val lastOff = reader.readInt64()
            if (firstOff < 0L || lastOff < firstOff) return null
            abortedTxns.add(SegmentAbortedTxnSummary(producerId = pid, firstOffset = firstOff, lastOffset = lastOff))
        }

        if (reader.remaining < 4) return null
        val openCount = reader.readInt32()
        if (openCount < 0 || openCount > MAX_MARKERS_PER_SUMMARY || reader.remaining < openCount.toLong() * 16L) {
            return null
        }
        val openTxns = ArrayList<SegmentOpenTxnSummary>(openCount)
        repeat(openCount) {
            val pid = reader.readInt64()
            val firstOff = reader.readInt64()
            if (firstOff < 0L) return null
            openTxns.add(SegmentOpenTxnSummary(producerId = pid, firstOffset = firstOff))
        }

        if (reader.hasRemaining()) return null

        return SegmentSummary(
            baseOffset = baseOffset,
            nextOffset = nextOffset,
            logSizeBytes = logSizeBytes,
            bytesSinceLastIndexEntry = bytesSinceLastIndex,
            maxTimestamp = maxTimestamp,
            offsetIndexEntryCount = offsetIndexCount,
            offsetIndexCrc32c = offsetIndexCrc,
            timeIndexEntryCount = timeIndexCount,
            timeIndexCrc32c = timeIndexCrc,
            producers = producers,
            leadingControlMarkers = leadingMarkers,
            abortedTransactions = abortedTxns,
            openTransactions = openTxns,
        )
    }

    internal fun writeProducerList(writer: BinaryWriter, producers: List<ProducerSequenceSummary>) {
        writer.writeInt32(producers.size)
        for (prod in producers) {
            writer.writeInt64(prod.producerId)
            writer.writeInt16(prod.producerEpoch)
            writer.writeInt32(prod.lastSequence)
            writer.writeBoolean(prod.hasEpochHistory)
            val capped = prod.recentBatches.takeLast(MAX_RETAINED_PRODUCER_BATCHES)
            writer.writeInt32(capped.size)
            for (batch in capped) {
                writer.writeInt32(batch.baseSequence)
                writer.writeInt32(batch.lastSequence)
                writer.writeInt64(batch.baseOffset)
                writer.writeInt64(batch.lastOffset)
            }
        }
    }

    internal fun readProducerListOrNull(reader: BinaryReader): List<ProducerSequenceSummary>? {
        if (reader.remaining < 4) return null
        val count = reader.readInt32()
        if (count < 0 || count > MAX_PRODUCERS_PER_SUMMARY || reader.remaining < count.toLong() * 19L) {
            return null
        }
        val producers = ArrayList<ProducerSequenceSummary>(count)
        repeat(count) {
            if (reader.remaining < 19) return null
            val pid = reader.readInt64()
            val epoch = reader.readInt16()
            val lastSeq = reader.readInt32()
            val hasHistory = reader.readBoolean()
            val batchCount = reader.readInt32()
            if (batchCount < 0 || batchCount > MAX_RETAINED_PRODUCER_BATCHES || reader.remaining < batchCount.toLong() * 24L) {
                return null
            }
            val batches = ArrayList<ProducerBatchSequenceSummary>(batchCount)
            repeat(batchCount) {
                val baseSeq = reader.readInt32()
                val bLastSeq = reader.readInt32()
                val baseOff = reader.readInt64()
                val lastOff = reader.readInt64()
                batches.add(
                    ProducerBatchSequenceSummary(
                        baseSequence = baseSeq,
                        lastSequence = bLastSeq,
                        baseOffset = baseOff,
                        lastOffset = lastOff,
                    ),
                )
            }
            producers.add(
                ProducerSequenceSummary(
                    producerId = pid,
                    producerEpoch = epoch,
                    lastSequence = lastSeq,
                    hasEpochHistory = hasHistory,
                    recentBatches = batches,
                ),
            )
        }
        return producers
    }
}

/**
 * Atomic binary codec & persistence helper for `<partitionDir>/producer-floors.bin`
 * (`magic = "KZPF"`, Castagnoli `CRC32C`, `.tmp` + `fsync` + `ATOMIC_MOVE`).
 */
object ProducerFloorStore {
    const val PRODUCER_FLOORS_FILE_NAME: String = "producer-floors.bin"
    const val MAGIC_KZPF: Int = 0x4B5A5046 // "KZPF"
    const val FORMAT_VERSION: Short = 1

    private const val HEADER_PREFIX_BYTES: Int = 8
    private const val MIN_FLOOR_BYTES: Int = HEADER_PREFIX_BYTES + 2 + 8 + 4 + 4
    private const val MAX_OPEN_TXNS: Int = 1_000_000

    fun resolveFloorFile(partitionDir: Path): Path {
        val resolved = partitionDir.resolve(PRODUCER_FLOORS_FILE_NAME).normalize()
        require(resolved.parent == partitionDir.normalize()) {
            "Invalid producer-floors.bin path: $resolved"
        }
        return resolved
    }

    fun writeAtomically(partitionDir: Path, snapshot: ProducerFloorSnapshot) {
        Files.createDirectories(partitionDir)
        val targetFile = resolveFloorFile(partitionDir)
        val encoded = encode(snapshot)
        writeBytesAtomicallyWithFsync(targetFile, encoded)
    }

    fun readAndValidateOrNull(partitionDir: Path): ProducerFloorSnapshot? {
        if (!Files.isDirectory(partitionDir)) return null
        val targetFile = resolveFloorFile(partitionDir)
        if (!Files.isRegularFile(targetFile)) return null
        val raw = runCatching { Files.readAllBytes(targetFile) }.getOrNull() ?: return null
        return runCatching { decodeOrNull(raw) }.getOrNull()
    }

    fun encode(snapshot: ProducerFloorSnapshot): ByteArray {
        val bodyBytes = BinaryWriter(initialCapacity = 96).apply {
            writeInt16(FORMAT_VERSION)
            writeInt64(snapshot.upToOffsetExclusive)
            SegmentSummaryStore.writeProducerList(this, snapshot.producers.values.toList())
            writeInt32(snapshot.openTransactions.size)
            for ((pid, firstOff) in snapshot.openTransactions) {
                writeInt64(pid)
                writeInt64(firstOff)
            }
        }.toByteArray()

        val crc = Crc32c.computeInt(bodyBytes)
        return BinaryWriter(initialCapacity = HEADER_PREFIX_BYTES + bodyBytes.size).apply {
            writeInt32(MAGIC_KZPF)
            writeInt32(crc)
            writeBytes(bodyBytes)
        }.toByteArray()
    }

    fun decodeOrNull(rawBytes: ByteArray): ProducerFloorSnapshot? {
        if (rawBytes.size < MIN_FLOOR_BYTES) return null
        val reader = BinaryReader(rawBytes)
        if (reader.readInt32() != MAGIC_KZPF) return null
        val expectedCrc = reader.readInt32()
        if (!Crc32c.verify(rawBytes, offset = HEADER_PREFIX_BYTES, length = rawBytes.size - HEADER_PREFIX_BYTES, expectedCrc = expectedCrc)) {
            return null
        }
        val version = reader.readInt16()
        if (version != FORMAT_VERSION) return null

        val upToOffset = reader.readInt64()
        if (upToOffset < 0L) return null

        val producerList = SegmentSummaryStore.readProducerListOrNull(reader) ?: return null
        if (reader.remaining < 4) return null
        val openCount = reader.readInt32()
        if (openCount < 0 || openCount > MAX_OPEN_TXNS || reader.remaining < openCount.toLong() * 16L) {
            return null
        }
        val openMap = LinkedHashMap<Long, Long>(openCount)
        repeat(openCount) {
            val pid = reader.readInt64()
            val firstOff = reader.readInt64()
            if (firstOff < 0L) return null
            openMap[pid] = firstOff
        }
        if (reader.hasRemaining()) return null

        return ProducerFloorSnapshot(
            upToOffsetExclusive = upToOffset,
            producers = producerList.associateBy { it.producerId },
            openTransactions = openMap,
        )
    }
}

private fun writeBytesAtomicallyWithFsync(targetFile: Path, bytes: ByteArray) {
    val tmpFile = targetFile.resolveSibling("${targetFile.fileName}.tmp")
    try {
        FileChannel.open(
            tmpFile,
            StandardOpenOption.CREATE,
            StandardOpenOption.WRITE,
            StandardOpenOption.TRUNCATE_EXISTING,
        ).use { channel ->
            val buf = ByteBuffer.wrap(bytes)
            while (buf.hasRemaining()) {
                channel.write(buf)
            }
            channel.force(true)
        }
        moveAtomicallyWithFallback(tmpFile, targetFile)
    } catch (t: Throwable) {
        runCatching { Files.deleteIfExists(tmpFile) }
        throw t
    }
}
