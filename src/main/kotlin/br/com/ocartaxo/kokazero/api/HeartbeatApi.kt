package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader

/**
 * Handler for `Heartbeat` (API Key 12, flexible version `4`).
 *
 * Refreshes a member's session lease and signals `REBALANCE_IN_PROGRESS (27)` when the group
 * enters `PreparingRebalance`.
 */
class HeartbeatApi(
    private val groupCoordinator: GroupCoordinator,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.HEARTBEAT
    override val minVersion: Short = 4
    override val maxVersion: Short = 4

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val groupId = reader.readCompactString()
        val generationId = reader.readInt32()
        val memberId = reader.readCompactString()
        val groupInstanceId = reader.readCompactNullableString()
        reader.skipTagBuffer()

        val errorCode = groupCoordinator.heartbeat(
            groupId = GroupId(groupId),
            generationId = generationId,
            memberId = memberId,
            groupInstanceId = groupInstanceId,
        )

        return HeartbeatResponse(
            header = ResponseHeader.V1(header.correlationId),
            errorCode = errorCode,
        )
    }

    private data class HeartbeatResponse(
        override val header: ResponseHeader.V1,
        val errorCode: ErrorCode,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = errorCode != ErrorCode.NONE && errorCode != ErrorCode.REBALANCE_IN_PROGRESS

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeInt16(errorCode.code)
            writer.writeEmptyTagBuffer()
        }
    }
}
