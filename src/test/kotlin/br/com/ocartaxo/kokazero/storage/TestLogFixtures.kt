package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.protocol.BinaryWriter

/**
 * Reusable test fixtures for constructing valid and malformed Kafka `RecordBatch` v2 payloads.
 */
object TestLogFixtures {

    fun singleRecordBatch(
        value: String,
        key: String? = null,
        baseOffset: Long = 0L,
        baseTimestamp: Long = 1_700_000_000_000L,
    ): ByteArray = RecordBatchCodec.encodeBatch(
        records = listOf(
            RecordEntry(
                key = key?.encodeToByteArray(),
                value = value.encodeToByteArray(),
                timestampDelta = 0L,
            ),
        ),
        baseOffset = baseOffset,
        baseTimestamp = baseTimestamp,
    )

    fun multiRecordBatch(
        messages: List<Pair<String?, String>>,
        baseOffset: Long = 0L,
        baseTimestamp: Long = 1_700_000_000_000L,
    ): ByteArray = nullableMultiRecordBatch(
        messages = messages,
        baseOffset = baseOffset,
        baseTimestamp = baseTimestamp,
    )

    fun nullableMultiRecordBatch(
        messages: List<Pair<String?, String?>>,
        baseOffset: Long = 0L,
        baseTimestamp: Long = 1_700_000_000_000L,
    ): ByteArray = RecordBatchCodec.encodeBatch(
        records = messages.mapIndexed { idx, (key, value) ->
            RecordEntry(
                key = key?.encodeToByteArray(),
                value = value?.encodeToByteArray(),
                timestampDelta = idx.toLong(),
            )
        },
        baseOffset = baseOffset,
        baseTimestamp = baseTimestamp,
    )

    fun tombstoneBatch(
        key: String,
        baseOffset: Long = 0L,
        baseTimestamp: Long = 1_700_000_000_000L,
    ): ByteArray = nullableMultiRecordBatch(
        messages = listOf(key to null),
        baseOffset = baseOffset,
        baseTimestamp = baseTimestamp,
    )

    /**
     * Produces a structurally valid `RecordBatch` v2 whose CRC field is zeroed out, simulating
     * a batch requiring CRC32C recalculation on append.
     */
    fun batchWithZeroedCrc(value: String): ByteArray {
        val batch = singleRecordBatch(value = value)
        batch[RecordBatchCodec.CRC_OFFSET] = 0
        batch[RecordBatchCodec.CRC_OFFSET + 1] = 0
        batch[RecordBatchCodec.CRC_OFFSET + 2] = 0
        batch[RecordBatchCodec.CRC_OFFSET + 3] = 0
        return batch
    }

    /**
     * Produces a malformed `RecordBatch` with unsupported magic byte `1` (MessageSet v1).
     */
    fun batchWithInvalidMagic(): ByteArray {
        val batch = singleRecordBatch(value = "legacy")
        batch[RecordBatchCodec.MAGIC_OFFSET] = 1
        return batch
    }

    /**
     * Produces a truncated byte array shorter than the 61-byte `RecordBatch` v2 header.
     */
    fun truncatedBatchBytes(): ByteArray =
        BinaryWriter().apply {
            writeInt64(0L)
            writeInt32(49)
            writeInt32(0)
        }.toByteArray()
}
