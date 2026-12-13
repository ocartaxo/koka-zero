package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator

/**
 * Handler for `AddPartitionsToTxn` (API Key 24, flexible versions `3..4`).
 *
 * Supports both single-transaction client framing (`v3`) and KIP-890 batched transaction framing (`v4`),
 * registering participating partitions in the active transaction and persisting metadata to `__transaction_state`.
 */
class AddPartitionsToTxnApi(
    private val transactionCoordinator: TransactionCoordinator,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.ADD_PARTITIONS_TO_TXN
    override val minVersion: Short = 3
    override val maxVersion: Short = 4

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        return if (header.apiVersion <= 3) {
            handleV3(header, reader)
        } else {
            handleV4(header, reader)
        }
    }

    private suspend fun handleV3(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val transactionalId = reader.readCompactString()
        val producerId = reader.readInt64()
        val producerEpoch = reader.readInt16()
        val topics = readTopicsWire(reader)
        reader.skipTagBuffer()

        val topicResults = executeSingleTxnAdd(
            transactionalId = transactionalId,
            producerId = producerId,
            producerEpoch = producerEpoch,
            verifyOnly = false,
            topics = topics,
        )

        return AddPartitionsToTxnV3Response(
            header = ResponseHeader.V1(header.correlationId),
            topics = topicResults,
        )
    }

    private suspend fun handleV4(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val transactions = reader.readCompactArray(minElementBytes = 14) {
            val transactionalId = readCompactString()
            val producerId = readInt64()
            val producerEpoch = readInt16()
            val verifyOnly = readBoolean()
            val topics = readTopicsWire(this)
            skipTagBuffer()
            SingleTxnWire(
                transactionalId = transactionalId,
                producerId = producerId,
                producerEpoch = producerEpoch,
                verifyOnly = verifyOnly,
                topics = topics,
            )
        }
        reader.skipTagBuffer()

        val txnResults = ArrayList<TxnResultWire>(transactions.size)
        for (txn in transactions) {
            val topicResults = executeSingleTxnAdd(
                transactionalId = txn.transactionalId,
                producerId = txn.producerId,
                producerEpoch = txn.producerEpoch,
                verifyOnly = txn.verifyOnly,
                topics = txn.topics,
            )
            txnResults.add(
                TxnResultWire(
                    transactionalId = txn.transactionalId,
                    topics = topicResults,
                ),
            )
        }

        return AddPartitionsToTxnV4Response(
            header = ResponseHeader.V1(header.correlationId),
            topLevelError = ErrorCode.NONE,
            transactions = txnResults,
        )
    }

    private suspend fun executeSingleTxnAdd(
        transactionalId: String,
        producerId: Long,
        producerEpoch: Short,
        verifyOnly: Boolean,
        topics: List<TopicPartitionsWire>,
    ): List<TopicResultWire> {
        val flatPartitions = buildList {
            for (topic in topics) {
                val tName = TopicName(topic.name)
                for (partIdx in topic.partitions) {
                    add(TopicPartition(tName, PartitionId(partIdx)))
                }
            }
        }

        val outcome = transactionCoordinator.addPartitionsToTxn(
            transactionalIdRaw = transactionalId,
            producerId = producerId,
            producerEpoch = producerEpoch,
            partitions = flatPartitions,
            verifyOnly = verifyOnly,
        )

        return topics.map { topic ->
            val tName = TopicName(topic.name)
            TopicResultWire(
                name = topic.name,
                partitions = topic.partitions.map { partIdx ->
                    val tp = TopicPartition(tName, PartitionId(partIdx))
                    val err = outcome.partitionErrors[tp] ?: outcome.topLevelError
                    PartitionResultWire(partitionIndex = partIdx, errorCode = err)
                },
            )
        }
    }

    private fun readTopicsWire(reader: BinaryReader): List<TopicPartitionsWire> =
        reader.readCompactArray(minElementBytes = 3) {
            val name = readCompactString()
            val partitions = readCompactArray(minElementBytes = 4) { readInt32() }
            skipTagBuffer()
            TopicPartitionsWire(name = name, partitions = partitions)
        }

    private data class TopicPartitionsWire(
        val name: String,
        val partitions: List<Int>,
    )

    private data class SingleTxnWire(
        val transactionalId: String,
        val producerId: Long,
        val producerEpoch: Short,
        val verifyOnly: Boolean,
        val topics: List<TopicPartitionsWire>,
    )

    private data class PartitionResultWire(
        val partitionIndex: Int,
        val errorCode: ErrorCode,
    )

    private data class TopicResultWire(
        val name: String,
        val partitions: List<PartitionResultWire>,
    )

    private data class TxnResultWire(
        val transactionalId: String,
        val topics: List<TopicResultWire>,
    )

    private data class AddPartitionsToTxnV3Response(
        override val header: ResponseHeader.V1,
        val topics: List<TopicResultWire>,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = topics.any { t -> t.partitions.any { it.errorCode != ErrorCode.NONE } }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writeTopicResults(writer, topics)
            writer.writeEmptyTagBuffer()
        }
    }

    private data class AddPartitionsToTxnV4Response(
        override val header: ResponseHeader.V1,
        val topLevelError: ErrorCode,
        val transactions: List<TxnResultWire>,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = topLevelError != ErrorCode.NONE ||
                transactions.any { txn -> txn.topics.any { t -> t.partitions.any { it.errorCode != ErrorCode.NONE } } }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeInt16(topLevelError.code)
            writer.writeCompactArray(transactions) { txn ->
                writeCompactString(txn.transactionalId)
                writeTopicResults(this, txn.topics)
                writeEmptyTagBuffer()
            }
            writer.writeEmptyTagBuffer()
        }
    }

    companion object {
        private fun writeTopicResults(writer: BinaryWriter, topics: List<TopicResultWire>) {
            writer.writeCompactArray(topics) { topic ->
                writeCompactString(topic.name)
                writeCompactArray(topic.partitions) { part ->
                    writeInt32(part.partitionIndex)
                    writeInt16(part.errorCode.code)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
        }
    }
}
