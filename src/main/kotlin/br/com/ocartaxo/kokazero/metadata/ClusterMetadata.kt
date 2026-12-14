package br.com.ocartaxo.kokazero.metadata

import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RecordEntry
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicValidator
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.UUID

private val logger = KotlinLogging.logger {}

/**
 * Durable KRaft-style cluster metadata store backed by `<log-dir>/__cluster_metadata-0/00000000000000000000.log`.
 *
 * - **Read path**: completely lock-free via immutable [MetadataSnapshot] published through [snapshot] (`StateFlow`).
 * - **Write / replay path**: serialized via a non-blocking coroutine [Mutex], persisting `TOPIC_RECORD` and
 *   `PARTITION_RECORD` batches before atomically publishing the next snapshot.
 */
class ClusterMetadata(
    private val logStore: PartitionLogStore,
    private val snapshotStore: MetadataSnapshotStore = MetadataSnapshotStore(),
) {
    private val writeMutex = Mutex()
    private val registrationMutex = Mutex()
    private val _snapshot = MutableStateFlow(MetadataSnapshot.EMPTY)

    @Volatile
    private var consensusProposer: (suspend (List<MetadataRecord>) -> Unit)? = null

    val snapshot: StateFlow<MetadataSnapshot> = _snapshot.asStateFlow()

    fun currentSnapshot(): MetadataSnapshot = _snapshot.value

    fun getTopic(name: TopicName): TopicMetadata? = _snapshot.value.topicsByName[name]

    fun getTopicById(topicId: UUID): TopicMetadata? = _snapshot.value.topicsById[topicId]

    fun allTopics(): List<TopicMetadata> =
        _snapshot.value.topicsByName.values.sortedBy { it.name.value }

    internal fun attachConsensusProposer(proposer: (suspend (List<MetadataRecord>) -> Unit)?) {
        consensusProposer = proposer
    }

    /**
     * Replays the latest `.checkpoint` snapshot (if present) followed by all subsequent records persisted
     * in `__cluster_metadata-0` into an immutable in-memory [MetadataSnapshot].
     */
    suspend fun initialize() {
        writeMutex.withLock {
            val metadataDir = logStore.partitionDirectory(METADATA_TOPIC, METADATA_PARTITION)
            val loadedCheckpoint = snapshotStore.loadLatestSnapshot(metadataDir)
            val snapshotLastIndex = loadedCheckpoint?.snapshot?.lastIncludedIndex ?: 0L
            var workingSnapshot = if (loadedCheckpoint != null) {
                MetadataSnapshot.EMPTY.applyRecords(loadedCheckpoint.snapshot.records)
            } else {
                MetadataSnapshot.EMPTY
            }

            val logStart = logStore.logStartOffset(METADATA_TOPIC, METADATA_PARTITION)
            val rawLog = logStore.read(
                topic = METADATA_TOPIC,
                partition = METADATA_PARTITION,
                fetchOffset = logStart,
                maxBytes = Int.MAX_VALUE,
            )

            if (rawLog.sizeInBytes == 0 && loadedCheckpoint == null) {
                _snapshot.value = MetadataSnapshot.EMPTY
                logger.info { "Initialized empty ClusterMetadata snapshot (no existing __cluster_metadata-0 segment)" }
                return
            }

            if (rawLog.sizeInBytes > 0) {
                val batches = RecordBatchCodec.decodeAllBatches(rawLog.recordsBytes)
                val suffixRecords = ArrayList<MetadataRecord>()

                for (batch in batches) {
                    if ((batch.attributes.toInt() and CONTROL_BATCH_MASK) != 0) {
                        continue
                    }
                    for (entry in batch.records) {
                        val raftIndex = extractRaftIndexFromKey(entry.key)
                        if (raftIndex != null && raftIndex <= snapshotLastIndex) {
                            continue
                        }
                        val valueBytes = entry.value ?: continue
                        if (valueBytes.isEmpty()) continue
                        suffixRecords.add(MetadataRecordCodec.decode(valueBytes))
                    }
                }
                workingSnapshot = workingSnapshot.applyRecords(suffixRecords)
            }

            _snapshot.value = workingSnapshot
            logger.info {
                "Replayed ClusterMetadata: loaded ${workingSnapshot.topicsByName.size} topic(s) and " +
                    "${workingSnapshot.brokersById.size} broker(s) (checkpointIndex=$snapshotLastIndex)"
            }
        }
    }

    /**
     * Applies committed [MetadataRecord]s replicated by KRaft into the in-memory [MetadataSnapshot].
     */
    suspend fun applyCommittedRecords(records: List<MetadataRecord>): MetadataSnapshot =
        writeMutex.withLock {
            if (records.isEmpty()) return@withLock _snapshot.value
            val updated = _snapshot.value.applyRecords(records)
            _snapshot.value = updated
            updated
        }

    /**
     * Atomically replaces the in-memory [MetadataSnapshot] when installing a compacted `.checkpoint` snapshot.
     */
    suspend fun installCompactedSnapshot(records: List<MetadataRecord>): MetadataSnapshot =
        writeMutex.withLock {
            val installed = MetadataSnapshot.EMPTY.applyRecords(records)
            _snapshot.value = installed
            installed
        }

    /**
     * Atomically commits a `TOPIC_RECORD` and its `PARTITION_RECORD`s (via the attached KRaft proposer when
     * clustered, or directly to `__cluster_metadata-0` in standalone mode) and returns the registered [TopicMetadata].
     */
    suspend fun registerTopic(
        name: TopicName,
        topicId: UUID,
        partitions: List<PartitionMetadata>,
    ): TopicMetadata {
        TopicValidator.validateTopicName(name)
        require(partitions.isNotEmpty()) { "Topic '${name.value}' must have at least one partition" }
        partitions.forEach { TopicValidator.validatePartitionId(it.partitionId) }

        val sortedPartitions = partitions.sortedBy { it.partitionId.value }
        val recordsToCommit = buildList {
            add(MetadataRecord.TopicRecord(name = name, topicId = topicId))
            for (partition in sortedPartitions) {
                add(
                    MetadataRecord.PartitionRecord(
                        partitionId = partition.partitionId,
                        topicId = topicId,
                        replicas = partition.replicas,
                        isr = partition.isr,
                        leaderId = partition.leaderId,
                        leaderEpoch = partition.leaderEpoch,
                        partitionEpoch = partition.partitionEpoch,
                        offlineReplicas = partition.offlineReplicas,
                    ),
                )
            }
        }

        val proposer = consensusProposer
        if (proposer != null) {
            return registrationMutex.withLock {
                if (_snapshot.value.topicsByName.containsKey(name)) {
                    throw TopicAlreadyExistsException(name)
                }
                proposer(recordsToCommit)
                val registered = _snapshot.value.topicsByName[name]
                    ?: throw IllegalStateException("Topic '${name.value}' missing from snapshot after KRaft commit")
                if (registered.topicId != topicId) {
                    throw TopicAlreadyExistsException(name)
                }
                registered
            }
        }

        return writeMutex.withLock {
            val current = _snapshot.value
            if (current.topicsByName.containsKey(name)) {
                throw TopicAlreadyExistsException(name)
            }

            val recordEntries = recordsToCommit.map { rec ->
                RecordEntry(key = null, value = MetadataRecordCodec.encode(rec))
            }
            val batchBytes = RecordBatchCodec.encodeBatch(
                records = recordEntries,
                baseTimestamp = System.currentTimeMillis(),
            )
            logStore.append(
                topic = METADATA_TOPIC,
                partition = METADATA_PARTITION,
                rawRecordsBytes = batchBytes,
            )

            val updatedSnapshot = current.applyRecords(recordsToCommit)
            _snapshot.value = updatedSnapshot
            val created = updatedSnapshot.topicsByName[name]
                ?: TopicMetadata(topicId = topicId, name = name, partitions = sortedPartitions)
            logger.info {
                "Registered topic '${name.value}' (id=$topicId, partitions=${sortedPartitions.size}) in __cluster_metadata-0"
            }
            created
        }
    }

    companion object {
        val METADATA_TOPIC = TopicName("__cluster_metadata")
        val METADATA_PARTITION = PartitionId(0)
        private const val CONTROL_BATCH_MASK: Int = 0x20
        internal const val RAFT_KEY_BYTES: Int = 16

        internal fun encodeRaftKey(raftIndex: Long, raftTerm: Long): ByteArray {
            val out = ByteArray(RAFT_KEY_BYTES)
            RecordBatchCodec.writeInt64BigEndian(out, 0, raftIndex)
            RecordBatchCodec.writeInt64BigEndian(out, 8, raftTerm)
            return out
        }

        internal fun extractRaftIndexFromKey(key: ByteArray?): Long? {
            if (key == null || key.size != RAFT_KEY_BYTES) return null
            return RecordBatchCodec.readInt64BigEndian(key, 0)
        }

        internal fun extractRaftTermFromKey(key: ByteArray?): Long? {
            if (key == null || key.size != RAFT_KEY_BYTES) return null
            return RecordBatchCodec.readInt64BigEndian(key, 8)
        }
    }
}
