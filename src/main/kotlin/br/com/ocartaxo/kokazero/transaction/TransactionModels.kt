package br.com.ocartaxo.kokazero.transaction

import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.storage.DecodedRecordBatch
import br.com.ocartaxo.kokazero.storage.RecordEntry
import br.com.ocartaxo.kokazero.storage.TopicPartition

/**
 * Strongly-typed Kafka transactional producer identifier.
 */
@JvmInline
value class TransactionalId(val value: String) {
    override fun toString(): String = value
}

/**
 * Assigned producer identity and fencing epoch returned by `InitProducerId`.
 */
data class ProducerIdAndEpoch(
    val producerId: Long,
    val producerEpoch: Short,
)

/**
 * Consumer fetch isolation level (`FetchRequest.isolation_level`).
 */
enum class IsolationLevel(val code: Byte) {
    READ_UNCOMMITTED(0),
    READ_COMMITTED(1),
    ;

    companion object {
        fun fromCode(code: Byte): IsolationLevel = when (code.toInt()) {
            1 -> READ_COMMITTED
            else -> READ_UNCOMMITTED
        }
    }
}

/**
 * Server-side transaction lifecycle state persisted in `__transaction_state`.
 */
enum class TransactionState(val code: Byte) {
    EMPTY(0),
    ONGOING(1),
    PREPARE_COMMIT(2),
    PREPARE_ABORT(3),
    COMPLETE_COMMIT(4),
    COMPLETE_ABORT(5),
    DEAD(6),
    ;

    companion object {
        private val BY_CODE: Map<Byte, TransactionState> = entries.associateBy(TransactionState::code)

        fun fromCode(code: Byte): TransactionState? = BY_CODE[code]
    }
}

/**
 * Control record marker type inside a Kafka v2 control `RecordBatch` (`attributes & 0x20 != 0`).
 */
enum class ControlRecordType(val code: Short) {
    ABORT(0),
    COMMIT(1),
    ;

    companion object {
        fun decodeKey(keyBytes: ByteArray?): ControlRecordType? {
            if (keyBytes == null || keyBytes.size < 4) return null
            val reader = BinaryReader(keyBytes)
            val version = reader.readInt16()
            if (version != 0.toShort()) return null
            return when (reader.readInt16().toInt()) {
                0 -> ABORT
                1 -> COMMIT
                else -> null
            }
        }

        fun decodeCoordinatorEpoch(valueBytes: ByteArray?): Int? {
            if (valueBytes == null || valueBytes.size < 6) return null
            val reader = BinaryReader(valueBytes)
            val version = reader.readInt16()
            if (version != 0.toShort()) return null
            return reader.readInt32()
        }
    }
}

/**
 * Wire-level `FetchResponse` entry reporting the starting offset of an aborted transaction.
 */
data class AbortedTransactionEntry(
    val producerId: Long,
    val firstOffset: Long,
)

/**
 * Partition-level index entry bounding an aborted transaction `[firstOffset..lastOffset]`
 * (where [lastOffset] is the offset of the `ABORT` control batch).
 */
data class CompletedAbortedTransaction(
    val producerId: Long,
    val firstOffset: Long,
    val lastOffset: Long,
)

/**
 * Immutable diagnostic snapshot of a registered `transactional.id`.
 */
data class TransactionSnapshot(
    val transactionalId: TransactionalId,
    val producerId: Long,
    val producerEpoch: Short,
    val transactionTimeoutMs: Int,
    val state: TransactionState,
    val partitions: Set<TopicPartition>,
    val txnStartTimestampMs: Long,
    val txnLastUpdateTimestampMs: Long,
)

data class InitProducerIdOutcome(
    val errorCode: ErrorCode,
    val producerId: Long = -1L,
    val producerEpoch: Short = -1,
)

data class AddPartitionsToTxnOutcome(
    val topLevelError: ErrorCode = ErrorCode.NONE,
    val partitionErrors: Map<TopicPartition, ErrorCode> = emptyMap(),
)

data class EndTxnOutcome(
    val errorCode: ErrorCode,
)

data class AddOffsetsToTxnOutcome(
    val errorCode: ErrorCode,
)

/**
 * Wire payload for `WriteTxnMarkers` (`ApiKey.WRITE_TXN_MARKERS = 27`, flexible `v1`).
 */
data class WriteTxnMarkerTopicWire(
    val name: String,
    val partitionIndexes: List<Int>,
)

data class WriteTxnMarkerEntryWire(
    val producerId: Long,
    val producerEpoch: Short,
    val transactionResult: Boolean,
    val topics: List<WriteTxnMarkerTopicWire>,
    val coordinatorEpoch: Int,
)

data class WriteTxnMarkersRequestData(
    val markers: List<WriteTxnMarkerEntryWire>,
) {
    fun writeTo(writer: BinaryWriter) {
        writer.writeCompactArray(markers) { marker ->
            writeInt64(marker.producerId)
            writeInt16(marker.producerEpoch)
            writeBoolean(marker.transactionResult)
            writeCompactArray(marker.topics) { topic ->
                writeCompactString(topic.name)
                writeCompactArray(topic.partitionIndexes) { writeInt32(it) }
                writeEmptyTagBuffer()
            }
            writeInt32(marker.coordinatorEpoch)
            writeEmptyTagBuffer()
        }
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader): WriteTxnMarkersRequestData {
            val markers = reader.readCompactArray(minElementBytes = 16) {
                val producerId = readInt64()
                val producerEpoch = readInt16()
                val transactionResult = readBoolean()
                val topics = readCompactArray(minElementBytes = 3) {
                    val name = readCompactString()
                    val partitions = readCompactArray(minElementBytes = 4) { readInt32() }
                    skipTagBuffer()
                    WriteTxnMarkerTopicWire(name = name, partitionIndexes = partitions)
                }
                val coordinatorEpoch = readInt32()
                skipTagBuffer()
                WriteTxnMarkerEntryWire(
                    producerId = producerId,
                    producerEpoch = producerEpoch,
                    transactionResult = transactionResult,
                    topics = topics,
                    coordinatorEpoch = coordinatorEpoch,
                )
            }
            reader.skipTagBuffer()
            return WriteTxnMarkersRequestData(markers = markers)
        }
    }
}

data class WriteTxnMarkerPartitionResultWire(
    val partitionIndex: Int,
    val errorCode: ErrorCode,
)

data class WriteTxnMarkerTopicResultWire(
    val name: String,
    val partitions: List<WriteTxnMarkerPartitionResultWire>,
)

data class WriteTxnMarkerResultWire(
    val producerId: Long,
    val topics: List<WriteTxnMarkerTopicResultWire>,
)

data class WriteTxnMarkersResponseData(
    val markers: List<WriteTxnMarkerResultWire>,
) {
    val hasError: Boolean
        get() = markers.any { m -> m.topics.any { t -> t.partitions.any { it.errorCode != ErrorCode.NONE } } }

    fun writeTo(writer: BinaryWriter) {
        writer.writeCompactArray(markers) { marker ->
            writeInt64(marker.producerId)
            writeCompactArray(marker.topics) { topic ->
                writeCompactString(topic.name)
                writeCompactArray(topic.partitions) { part ->
                    writeInt32(part.partitionIndex)
                    writeInt16(part.errorCode.code)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writeEmptyTagBuffer()
        }
        writer.writeEmptyTagBuffer()
    }

    companion object {
        fun readFrom(reader: BinaryReader): WriteTxnMarkersResponseData {
            val markers = reader.readCompactArray(minElementBytes = 10) {
                val producerId = readInt64()
                val topics = readCompactArray(minElementBytes = 3) {
                    val name = readCompactString()
                    val partitions = readCompactArray(minElementBytes = 7) {
                        val partIdx = readInt32()
                        val err = ErrorCode.fromCode(readInt16()) ?: ErrorCode.UNKNOWN_SERVER_ERROR
                        skipTagBuffer()
                        WriteTxnMarkerPartitionResultWire(partitionIndex = partIdx, errorCode = err)
                    }
                    skipTagBuffer()
                    WriteTxnMarkerTopicResultWire(name = name, partitions = partitions)
                }
                skipTagBuffer()
                WriteTxnMarkerResultWire(producerId = producerId, topics = topics)
            }
            reader.skipTagBuffer()
            return WriteTxnMarkersResponseData(markers = markers)
        }
    }
}

/**
 * Standard Kafka `READ_COMMITTED` batch/record visibility filter matching `CompletedFetch` semantics:
 * - Consumes [AbortedTransactionEntry] markers as batch offsets reach `firstOffset`.
 * - Skips transactional data batches belonging to active aborted `producerId`s until their `ABORT` control batch.
 * - Strips all control batches (`COMMIT` and `ABORT` markers) from application-visible records.
 */
object TransactionReadFilter {

    fun filterVisibleDataBatches(
        batches: List<DecodedRecordBatch>,
        abortedTransactions: List<AbortedTransactionEntry>,
    ): List<DecodedRecordBatch> {
        if (batches.isEmpty()) return emptyList()
        val sortedAborted = abortedTransactions.sortedBy { it.firstOffset }
        val activeAbortedProducers = HashSet<Long>()
        val visible = ArrayList<DecodedRecordBatch>(batches.size)
        var abortedCursor = 0

        for (batch in batches) {
            while (abortedCursor < sortedAborted.size && sortedAborted[abortedCursor].firstOffset <= batch.baseOffset) {
                activeAbortedProducers.add(sortedAborted[abortedCursor].producerId)
                abortedCursor += 1
            }

            if (batch.isControlBatch) {
                val controlType = batch.records.firstOrNull()?.key?.let(ControlRecordType::decodeKey)
                if (controlType == ControlRecordType.ABORT) {
                    activeAbortedProducers.remove(batch.producerId)
                }
                continue
            }

            if (batch.isTransactional && batch.producerId in activeAbortedProducers) {
                continue
            }

            visible.add(batch)
        }

        return visible
    }

    fun extractVisibleRecords(
        batches: List<DecodedRecordBatch>,
        abortedTransactions: List<AbortedTransactionEntry>,
    ): List<RecordEntry> =
        filterVisibleDataBatches(batches, abortedTransactions).flatMap { it.records }
}
