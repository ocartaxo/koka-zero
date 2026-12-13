package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator

/**
 * Handler for `EndTxn` (API Key 26, flexible versions `3..4`).
 *
 * Finalizes an ongoing transaction by writing `COMMIT` or `ABORT` control batches to all
 * participating partitions, updating per-partition LSO and aborted transaction indexes, and
 * persisting completion in `__transaction_state`.
 */
class EndTxnApi(
    private val transactionCoordinator: TransactionCoordinator,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.END_TXN
    override val minVersion: Short = 3
    override val maxVersion: Short = 4

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val transactionalId = reader.readCompactString()
        val producerId = reader.readInt64()
        val producerEpoch = reader.readInt16()
        val committed = reader.readBoolean()
        reader.skipTagBuffer()

        val outcome = transactionCoordinator.endTxn(
            transactionalIdRaw = transactionalId,
            producerId = producerId,
            producerEpoch = producerEpoch,
            committed = committed,
        )

        return EndTxnResponse(
            header = ResponseHeader.V1(header.correlationId),
            errorCode = outcome.errorCode,
        )
    }

    private data class EndTxnResponse(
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
