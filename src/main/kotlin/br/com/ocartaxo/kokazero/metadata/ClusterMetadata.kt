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
) {
    private val writeMutex = Mutex()
    private val _snapshot = MutableStateFlow(MetadataSnapshot.EMPTY)

    val snapshot: StateFlow<MetadataSnapshot> = _snapshot.asStateFlow()

    fun currentSnapshot(): MetadataSnapshot = _snapshot.value

    fun getTopic(name: TopicName): TopicMetadata? = _snapshot.value.topicsByName[name]

    fun getTopicById(topicId: UUID): TopicMetadata? = _snapshot.value.topicsById[topicId]

    fun allTopics(): List<TopicMetadata> =
        _snapshot.value.topicsByName.values.sortedBy { it.name.value }

    /**
     * Replays all records persisted in `__cluster_metadata-0` into an immutable in-memory snapshot.
     */
    suspend fun initialize() {
        writeMutex.withLock {
            val rawLog = logStore.read(
                topic = METADATA_TOPIC,
                partition = METADATA_PARTITION,
                fetchOffset = LogOffset(0L),
                maxBytes = Int.MAX_VALUE,
            )
            if (rawLog.sizeInBytes == 0) {
                _snapshot.value = MetadataSnapshot.EMPTY
                logger.info { "Initialized empty ClusterMetadata snapshot (no existing __cluster_metadata-0 segment)" }
                return
            }

            val batches = RecordBatchCodec.decodeAllBatches(rawLog.recordsBytes)
            val topicNamesById = linkedMapOf<UUID, TopicName>()
            val partitionsByTopicId = linkedMapOf<UUID, MutableMap<Int, PartitionMetadata>>()

            for (batch in batches) {
                if ((batch.attributes.toInt() and CONTROL_BATCH_MASK) != 0) {
                    continue
                }
                for (entry in batch.records) {
                    val valueBytes = entry.value ?: continue
                    if (valueBytes.isEmpty()) continue

                    when (val decoded = MetadataRecordCodec.decode(valueBytes)) {
                        is MetadataRecord.TopicRecord -> {
                            topicNamesById[decoded.topicId] = decoded.name
                            partitionsByTopicId.putIfAbsent(decoded.topicId, linkedMapOf())
                        }
                        is MetadataRecord.PartitionRecord -> {
                            val partitionMap = partitionsByTopicId.getOrPut(decoded.topicId) { linkedMapOf() }
                            partitionMap[decoded.partitionId.value] = PartitionMetadata(
                                partitionId = decoded.partitionId,
                                topicId = decoded.topicId,
                                leaderId = decoded.leaderId,
                                leaderEpoch = decoded.leaderEpoch,
                                partitionEpoch = decoded.partitionEpoch,
                                replicas = decoded.replicas,
                                isr = decoded.isr,
                            )
                        }
                        is MetadataRecord.UnknownMetadataRecord -> {
                            logger.debug {
                                "Skipping non-topic metadata record (type=${decoded.recordType}, version=${decoded.version})"
                            }
                        }
                    }
                }
            }

            val topicsByName = linkedMapOf<TopicName, TopicMetadata>()
            val topicsById = linkedMapOf<UUID, TopicMetadata>()

            for ((topicId, topicName) in topicNamesById) {
                val partitions = partitionsByTopicId[topicId]
                    ?.values
                    ?.sortedBy { it.partitionId.value }
                    .orEmpty()
                val topicMeta = TopicMetadata(
                    topicId = topicId,
                    name = topicName,
                    partitions = partitions,
                )
                topicsByName[topicName] = topicMeta
                topicsById[topicId] = topicMeta
            }

            _snapshot.value = MetadataSnapshot(
                topicsByName = topicsByName.toMap(),
                topicsById = topicsById.toMap(),
            )
            logger.info { "Replayed ClusterMetadata: loaded ${topicsByName.size} topic(s) from __cluster_metadata-0" }
        }
    }

    /**
     * Atomically appends a `TOPIC_RECORD` and its `PARTITION_RECORD`s to `__cluster_metadata-0`
     * and publishes a new immutable [MetadataSnapshot].
     */
    suspend fun registerTopic(
        name: TopicName,
        topicId: UUID,
        partitions: List<PartitionMetadata>,
    ): TopicMetadata {
        TopicValidator.validateTopicName(name)
        require(partitions.isNotEmpty()) { "Topic '${name.value}' must have at least one partition" }
        partitions.forEach { TopicValidator.validatePartitionId(it.partitionId) }

        return writeMutex.withLock {
            val current = _snapshot.value
            if (current.topicsByName.containsKey(name)) {
                throw TopicAlreadyExistsException(name)
            }

            val sortedPartitions = partitions.sortedBy { it.partitionId.value }
            val recordEntries = buildList {
                add(
                    RecordEntry(
                        key = null,
                        value = MetadataRecordCodec.encode(
                            MetadataRecord.TopicRecord(name = name, topicId = topicId),
                        ),
                    ),
                )
                for (partition in sortedPartitions) {
                    add(
                        RecordEntry(
                            key = null,
                            value = MetadataRecordCodec.encode(
                                MetadataRecord.PartitionRecord(
                                    partitionId = partition.partitionId,
                                    topicId = topicId,
                                    replicas = partition.replicas,
                                    isr = partition.isr,
                                    leaderId = partition.leaderId,
                                    leaderEpoch = partition.leaderEpoch,
                                    partitionEpoch = partition.partitionEpoch,
                                ),
                            ),
                        ),
                    )
                }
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

            val created = TopicMetadata(
                topicId = topicId,
                name = name,
                partitions = sortedPartitions,
            )
            _snapshot.value = current.withTopic(created)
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
    }
}
