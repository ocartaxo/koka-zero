package br.com.ocartaxo.kokazero.coordinator

import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition

@JvmInline
value class GroupId(val value: String)

/**
 * Standard Kafka classic consumer group lifecycle states.
 */
enum class GroupState {
    EMPTY,
    PREPARING_REBALANCE,
    COMPLETING_REBALANCE,
    STABLE,
    DEAD,
}

/**
 * Named protocol proposal submitted by a consumer during `JoinGroup` (e.g. `range`, `cooperative-sticky`).
 */
data class GroupProtocolMetadata(
    val name: String,
    val metadata: ByteArray,
) {
    override fun equals(other: Any?): Boolean =
        this === other || (other is GroupProtocolMetadata && name == other.name && metadata.contentEquals(other.metadata))

    override fun hashCode(): Int = 31 * name.hashCode() + metadata.contentHashCode()
}

/**
 * Immutable point-in-time snapshot of a group member.
 */
data class GroupMemberSnapshot(
    val memberId: String,
    val groupInstanceId: String?,
    val clientId: String,
    val sessionTimeoutMs: Int,
    val rebalanceTimeoutMs: Int,
    val lastHeartbeatMs: Long,
    val protocols: List<GroupProtocolMetadata>,
    val assignment: ByteArray,
) {
    fun metadataForProtocol(protocolName: String): ByteArray =
        protocols.firstOrNull { it.name == protocolName }?.metadata ?: ByteArray(0)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is GroupMemberSnapshot) return false
        return memberId == other.memberId &&
            groupInstanceId == other.groupInstanceId &&
            clientId == other.clientId &&
            sessionTimeoutMs == other.sessionTimeoutMs &&
            rebalanceTimeoutMs == other.rebalanceTimeoutMs &&
            lastHeartbeatMs == other.lastHeartbeatMs &&
            protocols == other.protocols &&
            assignment.contentEquals(other.assignment)
    }

    override fun hashCode(): Int {
        var result = memberId.hashCode()
        result = 31 * result + (groupInstanceId?.hashCode() ?: 0)
        result = 31 * result + clientId.hashCode()
        result = 31 * result + sessionTimeoutMs
        result = 31 * result + rebalanceTimeoutMs
        result = 31 * result + lastHeartbeatMs.hashCode()
        result = 31 * result + protocols.hashCode()
        result = 31 * result + assignment.contentHashCode()
        return result
    }
}

/**
 * Immutable point-in-time snapshot of an active or empty Consumer Group.
 */
data class GroupSnapshot(
    val groupId: GroupId,
    val state: GroupState,
    val generationId: Int,
    val protocolType: String?,
    val protocolName: String?,
    val leaderId: String?,
    val members: List<GroupMemberSnapshot>,
)

/**
 * Durable committed offset entry stored in `__consumer_offsets` and indexed in memory.
 */
data class CommittedOffsetRecord(
    val offset: Long,
    val leaderEpoch: Int = -1,
    val metadata: String? = null,
    val commitTimestampMs: Long,
)

/**
 * Key identifying a single committed consumer group offset in `__consumer_offsets`.
 */
data class GroupTopicPartitionKey(
    val groupId: GroupId,
    val topicPartition: TopicPartition,
) {
    constructor(groupId: GroupId, topic: TopicName, partition: PartitionId) :
        this(groupId, TopicPartition(topic, partition))
}

data class JoinGroupMemberSummary(
    val memberId: String,
    val groupInstanceId: String?,
    val metadata: ByteArray,
) {
    override fun equals(other: Any?): Boolean =
        this === other || (
            other is JoinGroupMemberSummary &&
                memberId == other.memberId &&
                groupInstanceId == other.groupInstanceId &&
                metadata.contentEquals(other.metadata)
            )

    override fun hashCode(): Int {
        var result = memberId.hashCode()
        result = 31 * result + (groupInstanceId?.hashCode() ?: 0)
        result = 31 * result + metadata.contentHashCode()
        return result
    }
}

data class JoinGroupOutcome(
    val errorCode: ErrorCode,
    val generationId: Int = -1,
    val protocolType: String? = null,
    val protocolName: String? = null,
    val leaderId: String = "",
    val memberId: String = "",
    val skipAssignment: Boolean = false,
    val members: List<JoinGroupMemberSummary> = emptyList(),
)

data class SyncGroupAssignmentInput(
    val memberId: String,
    val assignment: ByteArray,
) {
    override fun equals(other: Any?): Boolean =
        this === other || (other is SyncGroupAssignmentInput && memberId == other.memberId && assignment.contentEquals(other.assignment))

    override fun hashCode(): Int = 31 * memberId.hashCode() + assignment.contentHashCode()
}

data class SyncGroupOutcome(
    val errorCode: ErrorCode,
    val protocolType: String? = null,
    val protocolName: String? = null,
    val assignment: ByteArray = ByteArray(0),
) {
    override fun equals(other: Any?): Boolean =
        this === other || (
            other is SyncGroupOutcome &&
                errorCode == other.errorCode &&
                protocolType == other.protocolType &&
                protocolName == other.protocolName &&
                assignment.contentEquals(other.assignment)
            )

    override fun hashCode(): Int {
        var result = errorCode.hashCode()
        result = 31 * result + (protocolType?.hashCode() ?: 0)
        result = 31 * result + (protocolName?.hashCode() ?: 0)
        result = 31 * result + assignment.contentHashCode()
        return result
    }
}

data class LeaveMemberInput(
    val memberId: String,
    val groupInstanceId: String? = null,
)

data class LeaveMemberResult(
    val memberId: String,
    val groupInstanceId: String?,
    val errorCode: ErrorCode,
)

data class LeaveGroupOutcome(
    val errorCode: ErrorCode,
    val members: List<LeaveMemberResult> = emptyList(),
)

data class PartitionOffsetCommitInput(
    val topic: TopicName,
    val partition: PartitionId,
    val committedOffset: Long,
    val committedLeaderEpoch: Int = -1,
    val committedMetadata: String? = null,
)

data class PartitionOffsetCommitResult(
    val topic: TopicName,
    val partition: PartitionId,
    val errorCode: ErrorCode,
)

data class PartitionOffsetFetchResult(
    val topic: TopicName,
    val partition: PartitionId,
    val committedOffset: Long,
    val committedLeaderEpoch: Int,
    val metadata: String?,
    val errorCode: ErrorCode,
)
