package br.com.ocartaxo.kokazero.raft

import br.com.ocartaxo.kokazero.metadata.MetadataRecord
import br.com.ocartaxo.kokazero.metadata.MetadataRecordCodec
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import java.util.UUID

/**
 * Role of a broker node in the KRaft controller consensus state machine.
 */
enum class RaftRole {
    FOLLOWER,
    PROSPECTIVE,
    CANDIDATE,
    LEADER,
}

/**
 * Single replicated KRaft log entry persisted in `__cluster_metadata-0`.
 */
data class RaftLogEntry(
    val index: Long,
    val term: Long,
    val records: List<MetadataRecord>,
)

/**
 * Durable Raft hard state (`currentTerm`, `votedFor`, and latest `.checkpoint` boundary).
 */
data class RaftHardState(
    val currentTerm: Long = 0L,
    val votedFor: Int? = null,
    val snapshotLastIndex: Long = 0L,
    val snapshotLastTerm: Long = 0L,
)

/**
 * Immutable point-in-time diagnostic view of a node's KRaft consensus state.
 */
data class RaftStatusSnapshot(
    val nodeId: Int,
    val role: RaftRole,
    val currentTerm: Long,
    val leaderId: Int?,
    val commitIndex: Long,
    val lastApplied: Long,
    val lastLogIndex: Long,
    val lastLogTerm: Long,
    val snapshotLastIndex: Long,
)

class NotControllerException(
    val activeLeaderId: Int?,
    message: String = "Node is not the active KRaft controller leader (leaderId=$activeLeaderId)",
) : RuntimeException(message)

/**
 * Wire payload for `Vote` (`ApiKey.VOTE = 52`, `v0..v1` with KIP-996 `preVote`).
 */
data class VoteRequestData(
    val clusterId: String,
    val candidateTerm: Long,
    val candidateId: Int,
    val lastLogIndex: Long,
    val lastLogTerm: Long,
    val preVote: Boolean = false,
) {
    fun writeTo(writer: BinaryWriter, apiVersion: Short = 1) {
        writer.writeCompactString(clusterId)
        writer.writeInt64(candidateTerm)
        writer.writeInt32(candidateId)
        writer.writeInt64(lastLogIndex)
        writer.writeInt64(lastLogTerm)
        if (apiVersion >= 1) {
            writer.writeBoolean(preVote)
        }
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader, apiVersion: Short = 0): VoteRequestData {
            val clusterId = reader.readCompactString()
            val candidateTerm = reader.readInt64()
            val candidateId = reader.readInt32()
            val lastLogIndex = reader.readInt64()
            val lastLogTerm = reader.readInt64()
            val preVote = if (apiVersion >= 1) reader.readBoolean() else false
            reader.skipTagBuffer()
            return VoteRequestData(
                clusterId = clusterId,
                candidateTerm = candidateTerm,
                candidateId = candidateId,
                lastLogIndex = lastLogIndex,
                lastLogTerm = lastLogTerm,
                preVote = preVote,
            )
        }
    }
}

data class VoteResponseData(
    val errorCode: ErrorCode,
    val term: Long,
    val voteGranted: Boolean,
    val leaderId: Int,
) {
    fun writeTo(writer: BinaryWriter) {
        writer.writeInt16(errorCode.code)
        writer.writeInt64(term)
        writer.writeBoolean(voteGranted)
        writer.writeInt32(leaderId)
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader): VoteResponseData {
            val errorCode = ErrorCode.fromCode(reader.readInt16()) ?: ErrorCode.UNKNOWN_SERVER_ERROR
            val term = reader.readInt64()
            val voteGranted = reader.readBoolean()
            val leaderId = reader.readInt32()
            reader.skipTagBuffer()
            return VoteResponseData(
                errorCode = errorCode,
                term = term,
                voteGranted = voteGranted,
                leaderId = leaderId,
            )
        }
    }
}

/**
 * Wire payload for `RaftAppend` (`ApiKey.RAFT_APPEND = 53`, `v0` — AppendEntries + Heartbeat).
 */
data class RaftAppendRequestData(
    val clusterId: String,
    val term: Long,
    val leaderId: Int,
    val prevLogIndex: Long,
    val prevLogTerm: Long,
    val leaderCommit: Long,
    val entries: List<RaftLogEntry>,
) {
    fun writeTo(writer: BinaryWriter) {
        writer.writeCompactString(clusterId)
        writer.writeInt64(term)
        writer.writeInt32(leaderId)
        writer.writeInt64(prevLogIndex)
        writer.writeInt64(prevLogTerm)
        writer.writeInt64(leaderCommit)
        writer.writeCompactArray(entries) { entry ->
            writeInt64(entry.index)
            writeInt64(entry.term)
            writeCompactArray(entry.records) { rec ->
                writeCompactBytes(MetadataRecordCodec.encode(rec))
            }
            writeEmptyTagBuffer()
        }
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader): RaftAppendRequestData {
            val clusterId = reader.readCompactString()
            val term = reader.readInt64()
            val leaderId = reader.readInt32()
            val prevLogIndex = reader.readInt64()
            val prevLogTerm = reader.readInt64()
            val leaderCommit = reader.readInt64()
            val entries = reader.readCompactArray(minElementBytes = 18) {
                val index = readInt64()
                val entryTerm = readInt64()
                val records = readCompactArray(minElementBytes = 2) {
                    val recBytes = readCompactBytes()
                    MetadataRecordCodec.decode(recBytes)
                }
                skipTagBuffer()
                RaftLogEntry(index = index, term = entryTerm, records = records)
            }
            reader.skipTagBuffer()
            return RaftAppendRequestData(
                clusterId = clusterId,
                term = term,
                leaderId = leaderId,
                prevLogIndex = prevLogIndex,
                prevLogTerm = prevLogTerm,
                leaderCommit = leaderCommit,
                entries = entries,
            )
        }
    }
}

data class RaftAppendResponseData(
    val errorCode: ErrorCode,
    val term: Long,
    val success: Boolean,
    val matchIndex: Long,
    val conflictIndex: Long,
) {
    fun writeTo(writer: BinaryWriter) {
        writer.writeInt16(errorCode.code)
        writer.writeInt64(term)
        writer.writeBoolean(success)
        writer.writeInt64(matchIndex)
        writer.writeInt64(conflictIndex)
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader): RaftAppendResponseData {
            val errorCode = ErrorCode.fromCode(reader.readInt16()) ?: ErrorCode.UNKNOWN_SERVER_ERROR
            val term = reader.readInt64()
            val success = reader.readBoolean()
            val matchIndex = reader.readInt64()
            val conflictIndex = reader.readInt64()
            reader.skipTagBuffer()
            return RaftAppendResponseData(
                errorCode = errorCode,
                term = term,
                success = success,
                matchIndex = matchIndex,
                conflictIndex = conflictIndex,
            )
        }
    }
}

/**
 * Wire payload for `FetchSnapshot` / `InstallSnapshot` (`ApiKey.FETCH_SNAPSHOT = 59`, `v0`).
 */
data class FetchSnapshotRequestData(
    val clusterId: String,
    val term: Long,
    val leaderId: Int,
    val lastIncludedIndex: Long,
    val lastIncludedTerm: Long,
    val rawCheckpointBytes: ByteArray,
) {
    fun writeTo(writer: BinaryWriter) {
        writer.writeCompactString(clusterId)
        writer.writeInt64(term)
        writer.writeInt32(leaderId)
        writer.writeInt64(lastIncludedIndex)
        writer.writeInt64(lastIncludedTerm)
        writer.writeCompactBytes(rawCheckpointBytes)
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader): FetchSnapshotRequestData {
            val clusterId = reader.readCompactString()
            val term = reader.readInt64()
            val leaderId = reader.readInt32()
            val lastIncludedIndex = reader.readInt64()
            val lastIncludedTerm = reader.readInt64()
            val rawCheckpointBytes = reader.readCompactBytes()
            reader.skipTagBuffer()
            return FetchSnapshotRequestData(
                clusterId = clusterId,
                term = term,
                leaderId = leaderId,
                lastIncludedIndex = lastIncludedIndex,
                lastIncludedTerm = lastIncludedTerm,
                rawCheckpointBytes = rawCheckpointBytes,
            )
        }
    }
}

data class FetchSnapshotResponseData(
    val errorCode: ErrorCode,
    val term: Long,
    val success: Boolean,
    val snapshotIndex: Long,
) {
    fun writeTo(writer: BinaryWriter) {
        writer.writeInt16(errorCode.code)
        writer.writeInt64(term)
        writer.writeBoolean(success)
        writer.writeInt64(snapshotIndex)
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader): FetchSnapshotResponseData {
            val errorCode = ErrorCode.fromCode(reader.readInt16()) ?: ErrorCode.UNKNOWN_SERVER_ERROR
            val term = reader.readInt64()
            val success = reader.readBoolean()
            val snapshotIndex = reader.readInt64()
            reader.skipTagBuffer()
            return FetchSnapshotResponseData(
                errorCode = errorCode,
                term = term,
                success = success,
                snapshotIndex = snapshotIndex,
            )
        }
    }
}

/**
 * Wire payload for `BrokerHeartbeat` (`ApiKey.BROKER_HEARTBEAT = 63`, `v0`).
 */
data class BrokerHeartbeatRequestData(
    val brokerId: Int,
    val host: String,
    val port: Int,
    val currentMetadataOffset: Long,
    val wantShutDown: Boolean = false,
) {
    fun writeTo(writer: BinaryWriter) {
        writer.writeInt32(brokerId)
        writer.writeCompactString(host)
        writer.writeInt32(port)
        writer.writeInt64(currentMetadataOffset)
        writer.writeBoolean(wantShutDown)
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader): BrokerHeartbeatRequestData {
            val brokerId = reader.readInt32()
            val host = reader.readCompactString()
            val port = reader.readInt32()
            val currentMetadataOffset = reader.readInt64()
            val wantShutDown = reader.readBoolean()
            reader.skipTagBuffer()
            return BrokerHeartbeatRequestData(
                brokerId = brokerId,
                host = host,
                port = port,
                currentMetadataOffset = currentMetadataOffset,
                wantShutDown = wantShutDown,
            )
        }
    }
}

data class BrokerHeartbeatResponseData(
    val errorCode: ErrorCode,
    val isCaughtUp: Boolean,
    val isFenced: Boolean,
    val leaderId: Int,
) {
    fun writeTo(writer: BinaryWriter) {
        writer.writeInt32(0) // throttle_time_ms
        writer.writeInt16(errorCode.code)
        writer.writeBoolean(isCaughtUp)
        writer.writeBoolean(isFenced)
        writer.writeInt32(leaderId)
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader): BrokerHeartbeatResponseData {
            reader.readInt32() // throttle_time_ms
            val errorCode = ErrorCode.fromCode(reader.readInt16()) ?: ErrorCode.UNKNOWN_SERVER_ERROR
            val isCaughtUp = reader.readBoolean()
            val isFenced = reader.readBoolean()
            val leaderId = reader.readInt32()
            reader.skipTagBuffer()
            return BrokerHeartbeatResponseData(
                errorCode = errorCode,
                isCaughtUp = isCaughtUp,
                isFenced = isFenced,
                leaderId = leaderId,
            )
        }
    }
}

/**
 * Wire payload for `AlterPartition` (`ApiKey.ALTER_PARTITION = 56`, `v0`) used by partition leaders
 * to dynamically shrink or expand the In-Sync Replica (`ISR`) set through the KRaft controller.
 */
data class AlterPartitionRequestData(
    val brokerId: Int,
    val topicId: UUID,
    val partitionIndex: Int,
    val leaderEpoch: Int,
    val partitionEpoch: Int,
    val newIsr: List<Int>,
) {
    fun writeTo(writer: BinaryWriter) {
        writer.writeInt32(brokerId)
        writer.writeUuid(topicId)
        writer.writeInt32(partitionIndex)
        writer.writeInt32(leaderEpoch)
        writer.writeInt32(partitionEpoch)
        writer.writeCompactArray(newIsr) { writeInt32(it) }
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader): AlterPartitionRequestData {
            val brokerId = reader.readInt32()
            val topicId = reader.readUuid()
            val partitionIndex = reader.readInt32()
            val leaderEpoch = reader.readInt32()
            val partitionEpoch = reader.readInt32()
            val newIsr = reader.readCompactArray(minElementBytes = 4) { readInt32() }
            reader.skipTagBuffer()
            return AlterPartitionRequestData(
                brokerId = brokerId,
                topicId = topicId,
                partitionIndex = partitionIndex,
                leaderEpoch = leaderEpoch,
                partitionEpoch = partitionEpoch,
                newIsr = newIsr,
            )
        }
    }
}

data class AlterPartitionResponseData(
    val errorCode: ErrorCode,
    val leaderId: Int,
    val leaderEpoch: Int,
    val partitionEpoch: Int,
    val isr: List<Int>,
) {
    fun writeTo(writer: BinaryWriter) {
        writer.writeInt32(0) // throttle_time_ms
        writer.writeInt16(errorCode.code)
        writer.writeInt32(leaderId)
        writer.writeInt32(leaderEpoch)
        writer.writeInt32(partitionEpoch)
        writer.writeCompactArray(isr) { writeInt32(it) }
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader): AlterPartitionResponseData {
            reader.readInt32() // throttle_time_ms
            val errorCode = ErrorCode.fromCode(reader.readInt16()) ?: ErrorCode.UNKNOWN_SERVER_ERROR
            val leaderId = reader.readInt32()
            val leaderEpoch = reader.readInt32()
            val partitionEpoch = reader.readInt32()
            val isr = reader.readCompactArray(minElementBytes = 4) { readInt32() }
            reader.skipTagBuffer()
            return AlterPartitionResponseData(
                errorCode = errorCode,
                leaderId = leaderId,
                leaderEpoch = leaderEpoch,
                partitionEpoch = partitionEpoch,
                isr = isr,
            )
        }
    }
}
