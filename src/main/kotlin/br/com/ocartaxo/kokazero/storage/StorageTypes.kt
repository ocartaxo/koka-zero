package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.protocol.ErrorCode

/**
 * Strongly-typed Kafka topic identifier.
 */
@JvmInline
value class TopicName(val value: String) {
    override fun toString(): String = value
}

/**
 * Strongly-typed zero-based Kafka partition index.
 */
@JvmInline
value class PartitionId(val value: Int) {
    override fun toString(): String = value.toString()
}

/**
 * Strongly-typed 64-bit monotonic log offset within a partition.
 */
@JvmInline
value class LogOffset(val value: Long) : Comparable<LogOffset> {
    override fun compareTo(other: LogOffset): Int = value.compareTo(other.value)
    override fun toString(): String = value.toString()
}

/**
 * Composite key uniquely identifying a partition inside the broker.
 */
data class TopicPartition(
    val topic: TopicName,
    val partition: PartitionId,
)

/**
 * Result returned after appending one or more `RecordBatch` v2 frames to a partition log.
 */
data class AppendResult(
    val baseOffset: LogOffset,
    val nextOffset: LogOffset,
    val logStartOffset: LogOffset = LogOffset(0L),
    val deduplicated: Boolean = false,
)

/**
 * Offset and record timestamp resolved from a timestamp-based index lookup.
 */
data class TimestampedOffset(
    val offset: LogOffset,
    val timestamp: Long,
)

/**
 * Immutable read-only metadata view of an active or closed partition segment.
 */
data class SegmentSnapshot(
    val baseOffset: LogOffset,
    val sizeBytes: Long,
    val offsetIndexEntries: Int,
    val timeIndexEntries: Int,
    val maxTimestamp: Long,
    val isOffloaded: Boolean = false,
)

/**
 * Immutable result of reading sequential `RecordBatch` v2 frames from a partition log.
 */
class LogReadResult(
    recordsBytes: ByteArray,
    val highWatermark: LogOffset,
    val logStartOffset: LogOffset = LogOffset(0L),
) {
    private val payload: ByteArray = recordsBytes.copyOf()

    val recordsBytes: ByteArray
        get() = payload.copyOf()

    val sizeInBytes: Int
        get() = payload.size

    fun writeRecordsTo(destination: br.com.ocartaxo.kokazero.protocol.BinaryWriter) {
        destination.writeCompactBytes(payload)
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is LogReadResult) return false
        return highWatermark == other.highWatermark &&
            logStartOffset == other.logStartOffset &&
            payload.contentEquals(other.payload)
    }

    override fun hashCode(): Int {
        var result = payload.contentHashCode()
        result = 31 * result + highWatermark.hashCode()
        result = 31 * result + logStartOffset.hashCode()
        return result
    }
}

sealed class StorageException(
    message: String,
    cause: Throwable? = null,
) : RuntimeException(message, cause)

class InvalidTopicPartitionException(message: String) : StorageException(message)

open class CorruptRecordBatchException(
    message: String,
    cause: Throwable? = null,
) : StorageException(message, cause)

class BatchAppendRejectedException(
    val errorCode: ErrorCode,
    message: String,
) : StorageException(message)

internal sealed interface PreAppendDecision {
    data object Proceed : PreAppendDecision
    data class Deduplicated(val existingBaseOffset: LogOffset) : PreAppendDecision
    data class Rejected(val errorCode: ErrorCode, val message: String) : PreAppendDecision
}

/**
 * Validates Kafka topic names and partition indices against illegal characters and path traversal.
 */
object TopicValidator {
    const val MAX_TOPIC_NAME_LENGTH: Int = 249
    private val LEGAL_TOPIC_CHARS = Regex("^[a-zA-Z0-9._-]+$")

    fun validateTopicName(topic: TopicName) {
        val raw = topic.value
        if (raw.isEmpty()) {
            throw InvalidTopicPartitionException("Topic name must not be empty")
        }
        if (raw == "." || raw == "..") {
            throw InvalidTopicPartitionException("Topic name cannot be '.' or '..'")
        }
        if (raw.length > MAX_TOPIC_NAME_LENGTH) {
            throw InvalidTopicPartitionException(
                "Topic name exceeds maximum length of $MAX_TOPIC_NAME_LENGTH characters: ${raw.length}",
            )
        }
        if (!LEGAL_TOPIC_CHARS.matches(raw)) {
            throw InvalidTopicPartitionException(
                "Topic name '$raw' contains illegal characters; allowed pattern is [a-zA-Z0-9._-]",
            )
        }
    }

    fun validatePartitionId(partition: PartitionId) {
        if (partition.value < 0) {
            throw InvalidTopicPartitionException("Partition index must be non-negative, got: ${partition.value}")
        }
    }
}
