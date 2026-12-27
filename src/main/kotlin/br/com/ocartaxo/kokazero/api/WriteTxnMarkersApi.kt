package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.transaction.TransactionCoordinator
import br.com.ocartaxo.kokazero.transaction.WriteTxnMarkersRequestData
import br.com.ocartaxo.kokazero.transaction.WriteTxnMarkersResponseData

/**
 * Handler for `WriteTxnMarkers` (API Key 27, flexible version `1`).
 *
 * Receives inter-broker transaction `COMMIT`/`ABORT` marker writes on partition leaders,
 * enforces `coordinator_epoch` fencing, replicates markers with `acks = -1`, and notifies
 * `GroupCoordinator` when `__consumer_offsets` markers finalize.
 */
class WriteTxnMarkersApi(
    private val transactionCoordinator: TransactionCoordinator,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.WRITE_TXN_MARKERS
    override val minVersion: Short = 1
    override val maxVersion: Short = 1

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val request = WriteTxnMarkersRequestData.readFrom(reader)
        val responseData = transactionCoordinator.handleWriteTxnMarkers(request)
        return WriteTxnMarkersResponse(
            header = ResponseHeader.V1(header.correlationId),
            data = responseData,
        )
    }

    private data class WriteTxnMarkersResponse(
        override val header: ResponseHeader.V1,
        val data: WriteTxnMarkersResponseData,
    ) : ApiResponse {
        override val hasError: Boolean
            get() = data.hasError

        override fun writeBody(writer: BinaryWriter) {
            data.writeTo(writer)
        }
    }
}
