package br.com.ocartaxo.kokazero.coordinator

import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition

/**
 * Binary codec for `__consumer_offsets` log records following Kafka's `OffsetCommitKey` (v1),
 * `OffsetCommitValue` (v3), `GroupMetadataKey` (v2), and `GroupMetadataValue` (v3) schemas.
 *
 * - **OffsetCommit Key layout (Version 1)**:
 *   `version: INT16 (1)` + `group: STRING` + `topic: STRING` + `partition: INT32`
 * - **OffsetCommit Value layout (Version 3)**:
 *   `version: INT16 (3)` + `offset: INT64` + `leader_epoch: INT32` +
 *   `metadata: NULLABLE_STRING` + `commit_timestamp: INT64`
 * - **GroupMetadata Key layout (Version 2)**:
 *   `version: INT16 (2)` + `group: STRING`
 * - **Tombstone (`value == null`)**: removes a previously committed offset or group metadata during compaction / replay.
 */
object ConsumerOffsetsCodec {

    const val OFFSET_COMMIT_KEY_VERSION: Short = 1
    const val OFFSET_COMMIT_VALUE_VERSION: Short = 3
    const val GROUP_METADATA_KEY_VERSION: Short = 2
    const val GROUP_METADATA_VALUE_VERSION: Short = 3

    data class PersistedGroupMember(
        val memberId: String,
        val groupInstanceId: String?,
        val clientId: String,
        val sessionTimeoutMs: Int,
        val rebalanceTimeoutMs: Int,
        val protocols: List<GroupProtocolMetadata>,
        val assignment: ByteArray,
    ) {
        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is PersistedGroupMember) return false
            return memberId == other.memberId &&
                groupInstanceId == other.groupInstanceId &&
                clientId == other.clientId &&
                sessionTimeoutMs == other.sessionTimeoutMs &&
                rebalanceTimeoutMs == other.rebalanceTimeoutMs &&
                protocols == other.protocols &&
                assignment.contentEquals(other.assignment)
        }

        override fun hashCode(): Int {
            var result = memberId.hashCode()
            result = 31 * result + (groupInstanceId?.hashCode() ?: 0)
            result = 31 * result + clientId.hashCode()
            result = 31 * result + sessionTimeoutMs
            result = 31 * result + rebalanceTimeoutMs
            result = 31 * result + protocols.hashCode()
            result = 31 * result + assignment.contentHashCode()
            return result
        }
    }

    data class PersistedGroupMetadata(
        val generationId: Int,
        val protocolType: String?,
        val protocolName: String?,
        val leaderId: String?,
        val members: List<PersistedGroupMember>,
    )

    sealed interface DecodedOffsetsKey {
        data class OffsetCommit(val key: GroupTopicPartitionKey) : DecodedOffsetsKey
        data class GroupMetadata(val groupId: GroupId) : DecodedOffsetsKey
        data class Unknown(val version: Short) : DecodedOffsetsKey
    }

    fun encodeOffsetCommitKey(key: GroupTopicPartitionKey): ByteArray =
        BinaryWriter(initialCapacity = 64).apply {
            writeInt16(OFFSET_COMMIT_KEY_VERSION)
            writeString(key.groupId.value)
            writeString(key.topicPartition.topic.value)
            writeInt32(key.topicPartition.partition.value)
        }.toByteArray()

    fun encodeGroupMetadataKey(groupId: GroupId): ByteArray =
        BinaryWriter(initialCapacity = 32).apply {
            writeInt16(GROUP_METADATA_KEY_VERSION)
            writeString(groupId.value)
        }.toByteArray()

    fun decodeKey(bytes: ByteArray): DecodedOffsetsKey {
        if (bytes.size < 2) return DecodedOffsetsKey.Unknown(-1)
        val reader = BinaryReader(bytes)
        val version = reader.readInt16()
        return when (version.toInt()) {
            0, 1 -> {
                val group = reader.readString()
                val topic = reader.readString()
                val partition = reader.readInt32()
                DecodedOffsetsKey.OffsetCommit(
                    GroupTopicPartitionKey(
                        groupId = GroupId(group),
                        topicPartition = TopicPartition(TopicName(topic), PartitionId(partition)),
                    ),
                )
            }
            2 -> {
                val group = reader.readString()
                DecodedOffsetsKey.GroupMetadata(GroupId(group))
            }
            else -> DecodedOffsetsKey.Unknown(version)
        }
    }

    fun encodeGroupMetadataValue(meta: PersistedGroupMetadata): ByteArray =
        BinaryWriter(initialCapacity = 128).apply {
            writeInt16(GROUP_METADATA_VALUE_VERSION)
            writeInt32(meta.generationId)
            writeNullableString(meta.protocolType)
            writeNullableString(meta.protocolName)
            writeNullableString(meta.leaderId)
            writeInt32(meta.members.size)
            for (member in meta.members) {
                writeString(member.memberId)
                writeNullableString(member.groupInstanceId)
                writeString(member.clientId)
                writeInt32(member.sessionTimeoutMs)
                writeInt32(member.rebalanceTimeoutMs)
                writeInt32(member.protocols.size)
                for (proto in member.protocols) {
                    writeString(proto.name)
                    writeInt32(proto.metadata.size)
                    writeBytes(proto.metadata)
                }
                writeInt32(member.assignment.size)
                writeBytes(member.assignment)
            }
        }.toByteArray()

    fun decodeGroupMetadataValue(bytes: ByteArray): PersistedGroupMetadata? {
        if (bytes.size < 2) return null
        val reader = BinaryReader(bytes)
        val version = reader.readInt16().toInt()
        if (version != GROUP_METADATA_VALUE_VERSION.toInt()) return null
        val generationId = reader.readInt32()
        val protocolType = reader.readNullableString()
        val protocolName = reader.readNullableString()
        val leaderId = reader.readNullableString()
        val memberCount = reader.readInt32()
        if (memberCount < 0) return null
        val members = ArrayList<PersistedGroupMember>(memberCount.coerceAtMost(1024))
        repeat(memberCount) {
            val memberId = reader.readString()
            val groupInstanceId = reader.readNullableString()
            val clientId = reader.readString()
            val sessionTimeoutMs = reader.readInt32()
            val rebalanceTimeoutMs = reader.readInt32()
            val protocolCount = reader.readInt32()
            if (protocolCount < 0) return null
            val protocols = ArrayList<GroupProtocolMetadata>(protocolCount.coerceAtMost(64))
            repeat(protocolCount) {
                val protoName = reader.readString()
                val protoMetaLen = reader.readInt32()
                val protoMeta = if (protoMetaLen <= 0) ByteArray(0) else reader.readBytes(protoMetaLen)
                protocols.add(GroupProtocolMetadata(name = protoName, metadata = protoMeta))
            }
            val assignmentLen = reader.readInt32()
            val assignment = if (assignmentLen <= 0) ByteArray(0) else reader.readBytes(assignmentLen)
            members.add(
                PersistedGroupMember(
                    memberId = memberId,
                    groupInstanceId = groupInstanceId,
                    clientId = clientId,
                    sessionTimeoutMs = sessionTimeoutMs,
                    rebalanceTimeoutMs = rebalanceTimeoutMs,
                    protocols = protocols,
                    assignment = assignment,
                ),
            )
        }
        return PersistedGroupMetadata(
            generationId = generationId,
            protocolType = protocolType,
            protocolName = protocolName,
            leaderId = leaderId,
            members = members,
        )
    }

    fun encodeOffsetCommitValue(record: CommittedOffsetRecord): ByteArray =
        BinaryWriter(initialCapacity = 48).apply {
            writeInt16(OFFSET_COMMIT_VALUE_VERSION)
            writeInt64(record.offset)
            writeInt32(record.leaderEpoch)
            writeNullableString(record.metadata)
            writeInt64(record.commitTimestampMs)
        }.toByteArray()

    fun decodeOffsetCommitValue(bytes: ByteArray): CommittedOffsetRecord? {
        if (bytes.size < 2) return null
        val reader = BinaryReader(bytes)
        val version = reader.readInt16().toInt()
        return when (version) {
            0 -> {
                val offset = reader.readInt64()
                val metadata = reader.readNullableString()
                val commitTs = reader.readInt64()
                CommittedOffsetRecord(
                    offset = offset,
                    leaderEpoch = -1,
                    metadata = metadata,
                    commitTimestampMs = commitTs,
                )
            }
            1, 2 -> {
                val offset = reader.readInt64()
                val metadata = reader.readNullableString()
                val commitTs = reader.readInt64()
                // v1/v2 carry expire_timestamp after commit_timestamp
                if (reader.remaining >= 8) {
                    reader.readInt64()
                }
                CommittedOffsetRecord(
                    offset = offset,
                    leaderEpoch = -1,
                    metadata = metadata,
                    commitTimestampMs = commitTs,
                )
            }
            3 -> {
                val offset = reader.readInt64()
                val leaderEpoch = reader.readInt32()
                val metadata = reader.readNullableString()
                val commitTs = reader.readInt64()
                CommittedOffsetRecord(
                    offset = offset,
                    leaderEpoch = leaderEpoch,
                    metadata = metadata,
                    commitTimestampMs = commitTs,
                )
            }
            else -> null
        }
    }
}
