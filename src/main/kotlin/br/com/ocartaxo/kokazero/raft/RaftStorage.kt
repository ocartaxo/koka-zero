package br.com.ocartaxo.kokazero.raft

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.LoadedMetadataSnapshot
import br.com.ocartaxo.kokazero.metadata.MetadataException
import br.com.ocartaxo.kokazero.metadata.MetadataRecord
import br.com.ocartaxo.kokazero.metadata.MetadataRecordCodec
import br.com.ocartaxo.kokazero.metadata.MetadataSnapshotStore
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.Crc32c
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RecordEntry
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.AtomicMoveNotSupportedException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption

class CorruptQuorumStateException(message: String) : MetadataException(message)

/**
 * Persistent storage manager for KRaft hard state (`quorum-state.bin`), replicated `RaftLogEntry`
 * batches in `__cluster_metadata-0`, and compacted `.checkpoint` snapshots with prefix log truncation.
 */
class RaftStorage(
    private val logStore: PartitionLogStore,
    private val snapshotStore: MetadataSnapshotStore = MetadataSnapshotStore(),
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
) {
    private val metadataDir: Path = logStore.partitionDirectory(
        ClusterMetadata.METADATA_TOPIC,
        ClusterMetadata.METADATA_PARTITION,
    )
    private val entries = ArrayList<RaftLogEntry>()

    var hardState: RaftHardState = RaftHardState()
        private set

    var latestLoadedSnapshot: LoadedMetadataSnapshot? = null
        private set

    suspend fun initialize() {
        val loadedHard = loadQuorumStateFile() ?: RaftHardState()
        val loadedSnapshot = snapshotStore.loadLatestSnapshot(metadataDir)
        latestLoadedSnapshot = loadedSnapshot

        val effectiveSnapIndex = loadedSnapshot?.snapshot?.lastIncludedIndex ?: loadedHard.snapshotLastIndex
        val effectiveSnapTerm = loadedSnapshot?.snapshot?.lastIncludedTerm ?: loadedHard.snapshotLastTerm
        val effectiveTerm = maxOf(loadedHard.currentTerm, effectiveSnapTerm)

        hardState = RaftHardState(
            currentTerm = effectiveTerm,
            votedFor = if (effectiveTerm == loadedHard.currentTerm) loadedHard.votedFor else null,
            snapshotLastIndex = effectiveSnapIndex,
            snapshotLastTerm = effectiveSnapTerm,
        )

        entries.clear()
        val logStart = logStore.logStartOffset(ClusterMetadata.METADATA_TOPIC, ClusterMetadata.METADATA_PARTITION)
        val rawLog = logStore.read(
            topic = ClusterMetadata.METADATA_TOPIC,
            partition = ClusterMetadata.METADATA_PARTITION,
            fetchOffset = logStart,
            maxBytes = Int.MAX_VALUE,
        )

        if (rawLog.sizeInBytes > 0) {
            val batches = RecordBatchCodec.decodeAllBatches(rawLog.recordsBytes)
            var syntheticIndex = effectiveSnapIndex + 1L
            val fallbackTerm = maxOf(1L, hardState.currentTerm)

            for (batch in batches) {
                if (batch.records.isEmpty()) continue
                val firstKey = batch.records.first().key
                val entryIndex = ClusterMetadata.extractRaftIndexFromKey(firstKey) ?: syntheticIndex++
                val entryTerm = ClusterMetadata.extractRaftTermFromKey(firstKey) ?: fallbackTerm
                if (entryIndex <= effectiveSnapIndex) {
                    continue
                }
                val decodedRecords = batch.records.mapNotNull { rec ->
                    val valBytes = rec.value
                    if (valBytes != null && valBytes.isNotEmpty()) {
                        MetadataRecordCodec.decode(valBytes)
                    } else {
                        null
                    }
                }
                if (decodedRecords.isNotEmpty()) {
                    entries.add(
                        RaftLogEntry(
                            index = entryIndex,
                            term = entryTerm,
                            records = decodedRecords,
                        ),
                    )
                    if (entryIndex >= syntheticIndex) {
                        syntheticIndex = entryIndex + 1L
                    }
                }
            }
        }
    }

    fun lastLogIndex(): Long =
        entries.lastOrNull()?.index ?: hardState.snapshotLastIndex

    fun lastLogTerm(): Long =
        entries.lastOrNull()?.term ?: hardState.snapshotLastTerm

    fun snapshotLastIndex(): Long = hardState.snapshotLastIndex

    fun snapshotLastTerm(): Long = hardState.snapshotLastTerm

    fun suffixEntryCount(): Int = entries.size

    fun termAt(index: Long): Long? = when {
        index == 0L -> 0L
        index == hardState.snapshotLastIndex -> hardState.snapshotLastTerm
        index < hardState.snapshotLastIndex -> null
        else -> entryAt(index)?.term
    }

    fun entryAt(index: Long): RaftLogEntry? {
        val baseIndex = hardState.snapshotLastIndex + 1L
        if (index < baseIndex) return null
        val pos = (index - baseIndex).toInt()
        if (pos in entries.indices && entries[pos].index == index) {
            return entries[pos]
        }
        return entries.firstOrNull { it.index == index }
    }

    fun entriesFrom(fromIndexInclusive: Long, maxEntries: Int = MAX_APPEND_ENTRIES_PER_RPC): List<RaftLogEntry> {
        if (entries.isEmpty() || fromIndexInclusive > lastLogIndex()) return emptyList()
        val result = ArrayList<RaftLogEntry>(minOf(entries.size, maxEntries))
        for (entry in entries) {
            if (entry.index >= fromIndexInclusive) {
                result.add(entry)
                if (result.size >= maxEntries) break
            }
        }
        return result
    }

    fun entriesInRange(fromInclusive: Long, toInclusive: Long): List<RaftLogEntry> {
        if (fromInclusive > toInclusive || entries.isEmpty()) return emptyList()
        val result = ArrayList<RaftLogEntry>((toInclusive - fromInclusive + 1L).coerceAtMost(entries.size.toLong()).toInt())
        for (entry in entries) {
            if (entry.index in fromInclusive..toInclusive) {
                result.add(entry)
            } else if (entry.index > toInclusive) {
                break
            }
        }
        return result
    }

    suspend fun saveHardState(currentTerm: Long, votedFor: Int?) {
        val updated = hardState.copy(
            currentTerm = currentTerm,
            votedFor = votedFor,
        )
        persistQuorumStateFile(updated)
        hardState = updated
    }

    suspend fun appendEntries(newEntries: List<RaftLogEntry>) {
        if (newEntries.isEmpty()) return
        val concatenatedBatches = encodeEntriesAsBatches(newEntries)
        logStore.append(
            topic = ClusterMetadata.METADATA_TOPIC,
            partition = ClusterMetadata.METADATA_PARTITION,
            rawRecordsBytes = concatenatedBatches,
        )
        entries.addAll(newEntries)
    }

    suspend fun truncateSuffixFrom(fromIndexInclusive: Long) {
        val surviving = entries.filter { it.index < fromIndexInclusive }
        if (surviving.size == entries.size) return
        val rewrittenBytes = encodeEntriesAsBatches(surviving)
        logStore.replacePartitionBatches(
            topic = ClusterMetadata.METADATA_TOPIC,
            partition = ClusterMetadata.METADATA_PARTITION,
            rawBatchesBytes = rewrittenBytes,
            startingOffset = 0L,
        )
        entries.clear()
        entries.addAll(surviving)
    }

    suspend fun createCompactedSnapshot(
        upToIndex: Long,
        upToTerm: Long,
        compactedRecords: List<MetadataRecord>,
    ): LoadedMetadataSnapshot {
        require(upToIndex >= hardState.snapshotLastIndex) {
            "Snapshot index $upToIndex cannot regress below ${hardState.snapshotLastIndex}"
        }
        val written = snapshotStore.writeSnapshot(
            metadataPartitionDir = metadataDir,
            lastIncludedIndex = upToIndex,
            lastIncludedTerm = upToTerm,
            records = compactedRecords,
        )
        val updatedHard = hardState.copy(
            snapshotLastIndex = upToIndex,
            snapshotLastTerm = upToTerm,
        )
        persistQuorumStateFile(updatedHard)
        hardState = updatedHard
        latestLoadedSnapshot = written

        val remainingSuffix = entries.filter { it.index > upToIndex }
        val rewrittenBytes = encodeEntriesAsBatches(remainingSuffix)
        logStore.replacePartitionBatches(
            topic = ClusterMetadata.METADATA_TOPIC,
            partition = ClusterMetadata.METADATA_PARTITION,
            rawBatchesBytes = rewrittenBytes,
            startingOffset = 0L,
        )
        entries.clear()
        entries.addAll(remainingSuffix)
        return written
    }

    suspend fun installExternalSnapshot(
        rawCheckpointBytes: ByteArray,
        leaderTerm: Long,
    ): LoadedMetadataSnapshot {
        val installed = snapshotStore.installRawCheckpoint(
            metadataPartitionDir = metadataDir,
            rawCheckpointBytes = rawCheckpointBytes,
        )
        val snap = installed.snapshot
        val newTerm = maxOf(hardState.currentTerm, leaderTerm, snap.lastIncludedTerm)
        val newVotedFor = if (newTerm == hardState.currentTerm) hardState.votedFor else null
        val updatedHard = RaftHardState(
            currentTerm = newTerm,
            votedFor = newVotedFor,
            snapshotLastIndex = snap.lastIncludedIndex,
            snapshotLastTerm = snap.lastIncludedTerm,
        )
        persistQuorumStateFile(updatedHard)
        hardState = updatedHard
        latestLoadedSnapshot = installed

        val matchingAtBoundary = entries.any {
            it.index == snap.lastIncludedIndex && it.term == snap.lastIncludedTerm
        }
        val remainingSuffix = if (matchingAtBoundary) {
            entries.filter { it.index > snap.lastIncludedIndex }
        } else {
            emptyList()
        }
        val rewrittenBytes = encodeEntriesAsBatches(remainingSuffix)
        logStore.replacePartitionBatches(
            topic = ClusterMetadata.METADATA_TOPIC,
            partition = ClusterMetadata.METADATA_PARTITION,
            rawBatchesBytes = rewrittenBytes,
            startingOffset = 0L,
        )
        entries.clear()
        entries.addAll(remainingSuffix)
        return installed
    }

    private fun encodeEntriesAsBatches(entriesToEncode: List<RaftLogEntry>): ByteArray {
        if (entriesToEncode.isEmpty()) return ByteArray(0)
        val nowMs = System.currentTimeMillis()
        val writer = BinaryWriter()
        for (entry in entriesToEncode) {
            val raftKey = ClusterMetadata.encodeRaftKey(entry.index, entry.term)
            val recordEntries = entry.records.map { record ->
                RecordEntry(
                    key = raftKey,
                    value = MetadataRecordCodec.encode(record),
                )
            }
            if (recordEntries.isNotEmpty()) {
                val batchBytes = RecordBatchCodec.encodeBatch(
                    records = recordEntries,
                    baseTimestamp = nowMs,
                )
                writer.writeBytes(batchBytes)
            }
        }
        return writer.toByteArray()
    }

    private suspend fun persistQuorumStateFile(state: RaftHardState) = withContext(ioDispatcher) {
        Files.createDirectories(metadataDir)
        val body = BinaryWriter(initialCapacity = 28).apply {
            writeInt64(state.currentTerm)
            writeInt32(state.votedFor ?: NO_VOTED_FOR)
            writeInt64(state.snapshotLastIndex)
            writeInt64(state.snapshotLastTerm)
        }.toByteArray()
        val crc = Crc32c.compute(body).toInt()
        val fullBytes = BinaryWriter(initialCapacity = 36).apply {
            writeInt32(QUORUM_STATE_MAGIC)
            writeInt32(crc)
            writeBytes(body)
        }.toByteArray()

        val target = metadataDir.resolve(QUORUM_STATE_FILE_NAME).normalize()
        val tmp = metadataDir.resolve("$QUORUM_STATE_FILE_NAME.tmp").normalize()
        FileChannel.open(
            tmp,
            StandardOpenOption.CREATE,
            StandardOpenOption.WRITE,
            StandardOpenOption.TRUNCATE_EXISTING,
        ).use { channel ->
            val buf = ByteBuffer.wrap(fullBytes)
            while (buf.hasRemaining()) {
                channel.write(buf)
            }
            channel.force(true)
        }
        try {
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
        } catch (_: AtomicMoveNotSupportedException) {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING)
        }
    }

    private suspend fun loadQuorumStateFile(): RaftHardState? = withContext(ioDispatcher) {
        val target = metadataDir.resolve(QUORUM_STATE_FILE_NAME).normalize()
        if (!Files.isRegularFile(target)) return@withContext null

        val raw = Files.readAllBytes(target)
        if (raw.size != QUORUM_STATE_BYTES) {
            throw CorruptQuorumStateException(
                "Invalid quorum-state.bin size: ${raw.size} bytes (expected $QUORUM_STATE_BYTES)",
            )
        }
        val reader = BinaryReader(raw)
        val magic = reader.readInt32()
        if (magic != QUORUM_STATE_MAGIC) {
            throw CorruptQuorumStateException("Invalid quorum-state.bin magic: 0x${magic.toUInt().toString(16)}")
        }
        val expectedCrc = reader.readInt32().toUInt()
        val actualCrc = Crc32c.compute(raw, offset = 8, length = raw.size - 8)
        if (expectedCrc != actualCrc) {
            throw CorruptQuorumStateException(
                "quorum-state.bin CRC32C mismatch: expected=0x${expectedCrc.toString(16)}, actual=0x${actualCrc.toString(16)}",
            )
        }
        val currentTerm = reader.readInt64()
        val votedForRaw = reader.readInt32()
        val snapIdx = reader.readInt64()
        val snapTerm = reader.readInt64()
        RaftHardState(
            currentTerm = currentTerm,
            votedFor = if (votedForRaw == NO_VOTED_FOR) null else votedForRaw,
            snapshotLastIndex = snapIdx,
            snapshotLastTerm = snapTerm,
        )
    }

    companion object {
        const val QUORUM_STATE_FILE_NAME: String = "quorum-state.bin"
        private const val QUORUM_STATE_MAGIC: Int = 0x4B5A5153 // "KZQS"
        private const val QUORUM_STATE_BYTES: Int = 36
        private const val NO_VOTED_FOR: Int = -1
        private const val MAX_APPEND_ENTRIES_PER_RPC: Int = 128
    }
}
