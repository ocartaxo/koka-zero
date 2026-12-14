package br.com.ocartaxo.kokazero.metadata

import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import java.util.UUID

/**
 * Immutable metadata state of a single topic partition.
 */
data class PartitionMetadata(
    val partitionId: PartitionId,
    val topicId: UUID,
    val leaderId: Int,
    val leaderEpoch: Int = 0,
    val partitionEpoch: Int = 0,
    val replicas: List<Int>,
    val isr: List<Int>,
    val offlineReplicas: List<Int> = emptyList(),
)

/**
 * Immutable metadata state of a registered Kafka topic and its ordered partitions.
 */
data class TopicMetadata(
    val topicId: UUID,
    val name: TopicName,
    val partitions: List<PartitionMetadata>,
    val isInternal: Boolean = name.value.startsWith("__"),
) {
    private val partitionsByIndex: Map<Int, PartitionMetadata> =
        partitions.associateBy { it.partitionId.value }

    fun findPartition(partitionId: PartitionId): PartitionMetadata? =
        partitionsByIndex[partitionId.value]
}

/**
 * Immutable registration entry of a broker node in the KRaft cluster metadata snapshot.
 */
data class RegisteredBroker(
    val nodeId: Int,
    val host: String,
    val port: Int,
    val epoch: Long = 0L,
    val fenced: Boolean = false,
)

/**
 * Immutable point-in-time snapshot of all cluster brokers, topics, and partitions, enabling
 * lock-free concurrent reads across API handlers.
 */
data class MetadataSnapshot(
    val topicsByName: Map<TopicName, TopicMetadata>,
    val topicsById: Map<UUID, TopicMetadata>,
    val brokersById: Map<Int, RegisteredBroker> = emptyMap(),
) {
    fun liveBrokers(): List<RegisteredBroker> =
        brokersById.values.filterNot { it.fenced }.sortedBy { it.nodeId }

    fun withTopic(topic: TopicMetadata): MetadataSnapshot {
        val sortedTopic = topic.copy(
            partitions = topic.partitions.sortedBy { it.partitionId.value },
        )
        return MetadataSnapshot(
            topicsByName = topicsByName + (sortedTopic.name to sortedTopic),
            topicsById = topicsById + (sortedTopic.topicId to sortedTopic),
            brokersById = brokersById,
        )
    }

    fun withBroker(broker: RegisteredBroker): MetadataSnapshot =
        copy(brokersById = brokersById + (broker.nodeId to broker))

    fun applyRecords(records: List<MetadataRecord>): MetadataSnapshot {
        if (records.isEmpty()) return this

        val mutableBrokers = LinkedHashMap<Int, RegisteredBroker>(brokersById)
        val topicNamesById = LinkedHashMap<UUID, TopicName>(topicsById.size + 4)
        val topicIdsByName = HashMap<TopicName, UUID>(topicsByName.size + 4)
        val partitionsByTopicId = LinkedHashMap<UUID, MutableMap<Int, PartitionMetadata>>(topicsById.size + 4)

        for (topic in topicsById.values) {
            topicNamesById[topic.topicId] = topic.name
            topicIdsByName[topic.name] = topic.topicId
            val partMap = LinkedHashMap<Int, PartitionMetadata>(topic.partitions.size)
            for (part in topic.partitions) {
                partMap[part.partitionId.value] = part
            }
            partitionsByTopicId[topic.topicId] = partMap
        }

        for (record in records) {
            when (record) {
                is MetadataRecord.BrokerRegistrationRecord -> {
                    mutableBrokers[record.nodeId] = RegisteredBroker(
                        nodeId = record.nodeId,
                        host = record.host,
                        port = record.port,
                        epoch = record.epoch,
                        fenced = record.fenced,
                    )
                }
                is MetadataRecord.TopicRecord -> {
                    val existingId = topicIdsByName[record.name]
                    if (existingId == null || existingId == record.topicId) {
                        topicIdsByName[record.name] = record.topicId
                        topicNamesById[record.topicId] = record.name
                        partitionsByTopicId.putIfAbsent(record.topicId, LinkedHashMap())
                    }
                }
                is MetadataRecord.PartitionRecord -> {
                    if (record.topicId in topicNamesById || partitionsByTopicId.containsKey(record.topicId)) {
                        val partMap = partitionsByTopicId.getOrPut(record.topicId) { LinkedHashMap() }
                        partMap[record.partitionId.value] = PartitionMetadata(
                            partitionId = record.partitionId,
                            topicId = record.topicId,
                            leaderId = record.leaderId,
                            leaderEpoch = record.leaderEpoch,
                            partitionEpoch = record.partitionEpoch,
                            replicas = record.replicas,
                            isr = record.isr,
                            offlineReplicas = record.offlineReplicas,
                        )
                    }
                }
                is MetadataRecord.UnknownMetadataRecord -> Unit
            }
        }

        val updatedByName = LinkedHashMap<TopicName, TopicMetadata>(topicNamesById.size)
        val updatedById = LinkedHashMap<UUID, TopicMetadata>(topicNamesById.size)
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
            updatedByName[topicName] = topicMeta
            updatedById[topicId] = topicMeta
        }

        return MetadataSnapshot(
            topicsByName = updatedByName,
            topicsById = updatedById,
            brokersById = mutableBrokers.entries
                .sortedBy { it.key }
                .associate { it.key to it.value },
        )
    }

    /**
     * Exports the minimal compacted representation of this snapshot (all registered brokers,
     * followed by each topic's `TopicRecord` and latest `PartitionRecord` per partition).
     */
    fun toCompactedRecords(): List<MetadataRecord> = buildList {
        for (broker in brokersById.values.sortedBy { it.nodeId }) {
            add(
                MetadataRecord.BrokerRegistrationRecord(
                    nodeId = broker.nodeId,
                    host = broker.host,
                    port = broker.port,
                    epoch = broker.epoch,
                    fenced = broker.fenced,
                ),
            )
        }
        for (topic in topicsByName.values.sortedBy { it.name.value }) {
            add(MetadataRecord.TopicRecord(name = topic.name, topicId = topic.topicId))
            for (partition in topic.partitions.sortedBy { it.partitionId.value }) {
                add(
                    MetadataRecord.PartitionRecord(
                        partitionId = partition.partitionId,
                        topicId = partition.topicId,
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
    }

    companion object {
        val EMPTY = MetadataSnapshot(
            topicsByName = emptyMap(),
            topicsById = emptyMap(),
            brokersById = emptyMap(),
        )
    }
}

/**
 * Closed hierarchy of KRaft metadata records stored in `__cluster_metadata-0`.
 */
sealed interface MetadataRecord {

    data class BrokerRegistrationRecord(
        val nodeId: Int,
        val host: String,
        val port: Int,
        val epoch: Long = 0L,
        val fenced: Boolean = false,
    ) : MetadataRecord

    data class TopicRecord(
        val name: TopicName,
        val topicId: UUID,
    ) : MetadataRecord

    data class PartitionRecord(
        val partitionId: PartitionId,
        val topicId: UUID,
        val replicas: List<Int>,
        val isr: List<Int>,
        val removingReplicas: List<Int> = emptyList(),
        val addingReplicas: List<Int> = emptyList(),
        val leaderId: Int,
        val leaderEpoch: Int = 0,
        val partitionEpoch: Int = 0,
        val directories: List<UUID> = emptyList(),
        val offlineReplicas: List<Int> = emptyList(),
    ) : MetadataRecord

    data class UnknownMetadataRecord(
        val recordType: Int,
        val version: Int,
    ) : MetadataRecord
}

open class MetadataException(message: String) : RuntimeException(message)

class TopicAlreadyExistsException(val topicName: TopicName) :
    MetadataException("Topic '${topicName.value}' already exists")
