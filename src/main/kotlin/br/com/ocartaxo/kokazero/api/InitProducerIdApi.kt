package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator

/**
 * Handler for `InitProducerId` (API Key 22, flexible versions `2..4`, KIP-360 & KIP-482).
 *
 * Allocates monotonic producer IDs for idempotent producers (`transactional_id = null`) and
 * coordinates epoch bumping / zombie fencing for transactional producers (`transactional_id != null`),
 * persisting state durably in `__transaction_state`.
 */
class InitProducerIdApi(
    private val transactionCoordinator: TransactionCoordinator,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.INIT_PRODUCER_ID
    override val minVersion: Short = 2
    override val maxVersion: Short = 4

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val transactionalId = reader.readCompactNullableString()
        val transactionTimeoutMs = reader.readInt32()
        val expectedProducerId: Long
        val expectedProducerEpoch: Short

        if (header.apiVersion >= 3) {
            expectedProducerId = reader.readInt64()
            expectedProducerEpoch = reader.readInt16()
        } else {
            expectedProducerId = RecordBatchCodec.NO_PRODUCER_ID
            expectedProducerEpoch = RecordBatchCodec.NO_PRODUCER_EPOCH
        }
        reader.skipTagBuffer()

        val outcome = transactionCoordinator.initProducerId(
            transactionalIdRaw = transactionalId,
            transactionTimeoutMs = transactionTimeoutMs,
            expectedProducerId = expectedProducerId,
            expectedProducerEpoch = expectedProducerEpoch,
        )

        return InitProducerIdResponse(
            header = ResponseHeader.V1(header.correlationId),
            errorCode = outcome.errorCode,
            producerId = outcome.producerId,
            producerEpoch = outcome.producerEpoch,
        )
    }

    private data class InitProducerIdResponse(
        override val header: ResponseHeader.V1,
        val errorCode: ErrorCode,
        val producerId: Long,
        val producerEpoch: Short,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = errorCode != ErrorCode.NONE

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeInt16(errorCode.code)
            writer.writeInt64(producerId)
            writer.writeInt16(producerEpoch)
            writer.writeEmptyTagBuffer()
        }
    }
}
