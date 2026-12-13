package br.com.ocartaxo.kokazero.transaction

import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ProtocolDecodeException
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition

/**
 * Compact binary key/value codec for durable records persisted in the internal compacted topic `__transaction_state`.
 *
 * Supports two record types keyed for log compaction:
 * - Key version `0`: transactional producer metadata (`transactional_id -> state, pid, epoch, partitions, timeouts`).
 * - Key version `1`: monotonic producer ID allocation watermark (`producer_id_block -> nextAllocatedCeiling`).
 */
internal object TransactionStateCodec {

    private const val KEY_TYPE_TXN_METADATA: Short = 0
    private const val KEY_TYPE_PRODUCER_ID_BLOCK: Short = 1
    private const val VALUE_SCHEMA_V0: Short = 0
    private const val PRODUCER_ID_BLOCK_SINGLETON_ID: String = "__pid_block__"

    sealed interface DecodedStateKey {
        data class TxnMetadata(val transactionalId: TransactionalId) : DecodedStateKey
        data object ProducerIdBlock : DecodedStateKey
    }

    data class PersistedTxnMetadata(
        val producerId: Long,
        val producerEpoch: Short,
        val transactionTimeoutMs: Int,
        val state: TransactionState,
        val partitions: Set<TopicPartition>,
        val txnStartTimestampMs: Long,
        val txnLastUpdateTimestampMs: Long,
    )

    data class PersistedProducerIdBlock(
        val brokerId: Int,
        val nextProducerIdCeiling: Long,
    )

    fun encodeTxnMetadataKey(transactionalId: TransactionalId): ByteArray =
        BinaryWriter(initialCapacity = 4 + transactionalId.value.length).apply {
            writeInt16(KEY_TYPE_TXN_METADATA)
            writeString(transactionalId.value)
        }.toByteArray()

    fun encodeProducerIdBlockKey(): ByteArray =
        BinaryWriter(initialCapacity = 20).apply {
            writeInt16(KEY_TYPE_PRODUCER_ID_BLOCK)
            writeString(PRODUCER_ID_BLOCK_SINGLETON_ID)
        }.toByteArray()

    fun decodeKey(bytes: ByteArray): DecodedStateKey? {
        if (bytes.size < 4) return null
        return try {
            val reader = BinaryReader(bytes)
            when (reader.readInt16()) {
                KEY_TYPE_TXN_METADATA -> {
                    val txnId = reader.readString()
                    if (txnId.isBlank()) null else DecodedStateKey.TxnMetadata(TransactionalId(txnId))
                }
                KEY_TYPE_PRODUCER_ID_BLOCK -> {
                    val tag = reader.readString()
                    if (tag == PRODUCER_ID_BLOCK_SINGLETON_ID) DecodedStateKey.ProducerIdBlock else null
                }
                else -> null
            }
        } catch (_: ProtocolDecodeException) {
            null
        }
    }

    fun encodeTxnMetadataValue(metadata: PersistedTxnMetadata): ByteArray {
        val grouped = metadata.partitions
            .groupBy({ it.topic.value }, { it.partition.value })
            .toSortedMap()

        return BinaryWriter(initialCapacity = 64 + metadata.partitions.size * 8).apply {
            writeInt16(VALUE_SCHEMA_V0)
            writeInt64(metadata.producerId)
            writeInt16(metadata.producerEpoch)
            writeInt32(metadata.transactionTimeoutMs)
            writeInt8(metadata.state.code)
            writeInt32(grouped.size)
            for ((topicName, partIndices) in grouped) {
                writeString(topicName)
                val sortedParts = partIndices.sorted()
                writeInt32(sortedParts.size)
                for (partIdx in sortedParts) {
                    writeInt32(partIdx)
                }
            }
            writeInt64(metadata.txnStartTimestampMs)
            writeInt64(metadata.txnLastUpdateTimestampMs)
        }.toByteArray()
    }

    fun decodeTxnMetadataValue(bytes: ByteArray): PersistedTxnMetadata? {
        if (bytes.size < 37) return null
        return try {
            val reader = BinaryReader(bytes)
            val version = reader.readInt16()
            if (version != VALUE_SCHEMA_V0) return null

            val producerId = reader.readInt64()
            val producerEpoch = reader.readInt16()
            val timeoutMs = reader.readInt32()
            val state = TransactionState.fromCode(reader.readInt8()) ?: return null

            val topicCount = reader.readInt32()
            if (topicCount < 0 || topicCount > reader.remaining) return null
            val partitions = LinkedHashSet<TopicPartition>()
            repeat(topicCount) {
                val topicName = TopicName(reader.readString())
                val partCount = reader.readInt32()
                if (partCount < 0 || partCount > reader.remaining / 4) return null
                repeat(partCount) {
                    partitions.add(TopicPartition(topicName, PartitionId(reader.readInt32())))
                }
            }

            val startTs = reader.readInt64()
            val lastUpdateTs = reader.readInt64()

            PersistedTxnMetadata(
                producerId = producerId,
                producerEpoch = producerEpoch,
                transactionTimeoutMs = timeoutMs,
                state = state,
                partitions = partitions,
                txnStartTimestampMs = startTs,
                txnLastUpdateTimestampMs = lastUpdateTs,
            )
        } catch (_: ProtocolDecodeException) {
            null
        }
    }

    fun encodeProducerIdBlockValue(block: PersistedProducerIdBlock): ByteArray =
        BinaryWriter(initialCapacity = 14).apply {
            writeInt16(VALUE_SCHEMA_V0)
            writeInt32(block.brokerId)
            writeInt64(block.nextProducerIdCeiling)
        }.toByteArray()

    fun decodeProducerIdBlockValue(bytes: ByteArray): PersistedProducerIdBlock? {
        if (bytes.size < 14) return null
        return try {
            val reader = BinaryReader(bytes)
            if (reader.readInt16() != VALUE_SCHEMA_V0) return null
            val brokerId = reader.readInt32()
            val ceiling = reader.readInt64()
            if (ceiling < 1L) return null
            PersistedProducerIdBlock(brokerId = brokerId, nextProducerIdCeiling = ceiling)
        } catch (_: ProtocolDecodeException) {
            null
        }
    }
}
