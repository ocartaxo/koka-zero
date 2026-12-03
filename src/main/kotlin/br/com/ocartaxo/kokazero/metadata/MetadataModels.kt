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
 * Immutable point-in-time snapshot of all cluster topics and partitions, enabling
 * lock-free concurrent reads across API handlers.
 */
data class MetadataSnapshot(
    val topicsByName: Map<TopicName, TopicMetadata>,
    val topicsById: Map<UUID, TopicMetadata>,
) {
    fun withTopic(topic: TopicMetadata): MetadataSnapshot {
        val sortedTopic = topic.copy(
            partitions = topic.partitions.sortedBy { it.partitionId.value },
        )
        return MetadataSnapshot(
            topicsByName = topicsByName + (sortedTopic.name to sortedTopic),
            topicsById = topicsById + (sortedTopic.topicId to sortedTopic),
        )
    }

    companion object {
        val EMPTY = MetadataSnapshot(
            topicsByName = emptyMap(),
            topicsById = emptyMap(),
        )
    }
}

/**
 * Closed hierarchy of KRaft metadata records stored in `__cluster_metadata-0`.
 */
sealed interface MetadataRecord {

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
    ) : MetadataRecord

    data class UnknownMetadataRecord(
        val recordType: Int,
        val version: Int,
    ) : MetadataRecord
}

sealed class MetadataException(message: String) : RuntimeException(message)

class TopicAlreadyExistsException(val topicName: TopicName) :
    MetadataException("Topic '${topicName.value}' already exists")
