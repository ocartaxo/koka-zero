package br.com.ocartaxo.kokazero.coordinator

import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition

/**
 * Binary codec for `__consumer_offsets` log records following Kafka's `OffsetCommitKey` (v1)
 * and `OffsetCommitValue` (v3) schemas.
 *
 * - **Key layout (Version 1)**:
 *   `version: INT16 (1)` + `group: STRING` + `topic: STRING` + `partition: INT32`
 * - **Value layout (Version 3)**:
 *   `version: INT16 (3)` + `offset: INT64` + `leader_epoch: INT32` +
 *   `metadata: NULLABLE_STRING` + `commit_timestamp: INT64`
 * - **Tombstone (`value == null`)**: removes a previously committed offset during log compaction / replay.
 */
object ConsumerOffsetsCodec {

    const val OFFSET_COMMIT_KEY_VERSION: Short = 1
    const val OFFSET_COMMIT_VALUE_VERSION: Short = 3

    sealed interface DecodedOffsetsKey {
        data class OffsetCommit(val key: GroupTopicPartitionKey) : DecodedOffsetsKey
        data class Unknown(val version: Short) : DecodedOffsetsKey
    }

    fun encodeOffsetCommitKey(key: GroupTopicPartitionKey): ByteArray =
        BinaryWriter(initialCapacity = 64).apply {
            writeInt16(OFFSET_COMMIT_KEY_VERSION)
            writeString(key.groupId.value)
            writeString(key.topicPartition.topic.value)
            writeInt32(key.topicPartition.partition.value)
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
            else -> DecodedOffsetsKey.Unknown(version)
        }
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
