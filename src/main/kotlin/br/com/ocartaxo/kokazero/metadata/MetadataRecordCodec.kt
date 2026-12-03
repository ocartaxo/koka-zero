package br.com.ocartaxo.kokazero.metadata

import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import java.util.UUID

/**
 * Binary serializer/deserializer for KRaft `__cluster_metadata` record values
 * (`frameVersion = 1`, `TOPIC_RECORD = 2`, `PARTITION_RECORD = 3`).
 */
object MetadataRecordCodec {
    const val FRAME_VERSION: UInt = 1u
    const val TOPIC_RECORD_TYPE: UInt = 2u
    const val PARTITION_RECORD_TYPE: UInt = 3u

    private const val TOPIC_RECORD_VERSION: UInt = 0u
    private const val PARTITION_RECORD_VERSION_V1: UInt = 1u
    private val UNASSIGNED_DIRECTORY_UUID = UUID(0L, 0L)

    fun encode(record: MetadataRecord): ByteArray = BinaryWriter().apply {
        when (record) {
            is MetadataRecord.TopicRecord -> {
                writeUnsignedVarint(FRAME_VERSION)
                writeUnsignedVarint(TOPIC_RECORD_TYPE)
                writeUnsignedVarint(TOPIC_RECORD_VERSION)
                writeCompactString(record.name.value)
                writeUuid(record.topicId)
                writeEmptyTagBuffer()
            }
            is MetadataRecord.PartitionRecord -> {
                writeUnsignedVarint(FRAME_VERSION)
                writeUnsignedVarint(PARTITION_RECORD_TYPE)
                writeUnsignedVarint(PARTITION_RECORD_VERSION_V1)
                writeInt32(record.partitionId.value)
                writeUuid(record.topicId)
                writeCompactArray(record.replicas) { writeInt32(it) }
                writeCompactArray(record.isr) { writeInt32(it) }
                writeCompactArray(record.removingReplicas) { writeInt32(it) }
                writeCompactArray(record.addingReplicas) { writeInt32(it) }
                writeInt32(record.leaderId)
                writeInt32(record.leaderEpoch)
                writeInt32(record.partitionEpoch)
                val dirs = record.directories.ifEmpty {
                    List(record.replicas.size) { UNASSIGNED_DIRECTORY_UUID }
                }
                writeCompactArray(dirs) { writeUuid(it) }
                writeEmptyTagBuffer()
            }
            is MetadataRecord.UnknownMetadataRecord -> {
                error("Cannot encode UnknownMetadataRecord(type=${record.recordType})")
            }
        }
    }.toByteArray()

    fun decode(valueBytes: ByteArray): MetadataRecord {
        val reader = BinaryReader(valueBytes)
        reader.readUnsignedVarint() // frame_version
        val recordType = reader.readUnsignedVarint()
        val version = reader.readUnsignedVarint()

        return when (recordType) {
            TOPIC_RECORD_TYPE -> {
                val topicName = TopicName(reader.readCompactString())
                val topicId = reader.readUuid()
                reader.skipTagBuffer()
                MetadataRecord.TopicRecord(name = topicName, topicId = topicId)
            }
            PARTITION_RECORD_TYPE -> {
                val partitionId = PartitionId(reader.readInt32())
                val topicId = reader.readUuid()
                val replicas = reader.readCompactArray(minElementBytes = 4) { readInt32() }
                val isr = reader.readCompactArray(minElementBytes = 4) { readInt32() }
                val removingReplicas = reader.readCompactArray(minElementBytes = 4) { readInt32() }
                val addingReplicas = reader.readCompactArray(minElementBytes = 4) { readInt32() }
                val leaderId = reader.readInt32()
                val leaderEpoch = reader.readInt32()
                val partitionEpoch = reader.readInt32()
                val directories = if (version >= 1u) {
                    reader.readCompactArray(minElementBytes = 16) { readUuid() }
                } else {
                    emptyList()
                }
                reader.skipTagBuffer()
                MetadataRecord.PartitionRecord(
                    partitionId = partitionId,
                    topicId = topicId,
                    replicas = replicas,
                    isr = isr,
                    removingReplicas = removingReplicas,
                    addingReplicas = addingReplicas,
                    leaderId = leaderId,
                    leaderEpoch = leaderEpoch,
                    partitionEpoch = partitionEpoch,
                    directories = directories,
                )
            }
            else -> MetadataRecord.UnknownMetadataRecord(
                recordType = recordType.toInt(),
                version = version.toInt(),
            )
        }
    }
}
