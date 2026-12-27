package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator

/**
 * Handler for `AddOffsetsToTxn` (API Key 25, flexible versions `3..4`).
 *
 * Registers the consumer group's `__consumer_offsets` partition inside the active transaction
 * in `__transaction_state` so `EndTxn` atomically commits or aborts transactional offset commits.
 */
class AddOffsetsToTxnApi(
    private val transactionCoordinator: TransactionCoordinator,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.ADD_OFFSETS_TO_TXN
    override val minVersion: Short = 3
    override val maxVersion: Short = 4

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val transactionalId = reader.readCompactString()
        val producerId = reader.readInt64()
        val producerEpoch = reader.readInt16()
        val groupId = reader.readCompactString()
        reader.skipTagBuffer()

        val outcome = transactionCoordinator.addOffsetsToTxn(
            transactionalIdRaw = transactionalId,
            producerId = producerId,
            producerEpoch = producerEpoch,
            groupIdRaw = groupId,
        )

        return AddOffsetsToTxnResponse(
            header = ResponseHeader.V1(header.correlationId),
            errorCode = outcome.errorCode,
        )
    }

    private data class AddOffsetsToTxnResponse(
        override val header: ResponseHeader.V1,
        val errorCode: ErrorCode,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = errorCode != ErrorCode.NONE

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeInt16(errorCode.code)
            writer.writeEmptyTagBuffer()
        }
    }
}
