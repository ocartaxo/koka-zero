package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.coordinator.SyncGroupAssignmentInput
import br.com.ocartaxo.kokazero.coordinator.SyncGroupOutcome
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader

/**
 * Handler for `SyncGroup` (API Key 14, flexible versions `4..5`).
 *
 * Receives partition assignments computed by the elected group leader and distributes
 * each member's individual assignment payload once synchronization completes.
 */
class SyncGroupApi(
    private val groupCoordinator: GroupCoordinator,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.SYNC_GROUP
    override val minVersion: Short = 4
    override val maxVersion: Short = 5

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val version = header.apiVersion
        val groupId = reader.readCompactString()
        val generationId = reader.readInt32()
        val memberId = reader.readCompactString()
        val groupInstanceId = reader.readCompactNullableString()
        val protocolType = if (version >= 5) reader.readCompactNullableString() else null
        val protocolName = if (version >= 5) reader.readCompactNullableString() else null

        val assignments = reader.readCompactArray(minElementBytes = 3) {
            val targetMemberId = readCompactString()
            val assignmentBytes = readCompactBytes()
            skipTagBuffer()
            SyncGroupAssignmentInput(
                memberId = targetMemberId,
                assignment = assignmentBytes,
            )
        }
        reader.skipTagBuffer()

        val outcome = groupCoordinator.syncGroup(
            groupId = GroupId(groupId),
            generationId = generationId,
            memberId = memberId,
            groupInstanceId = groupInstanceId,
            protocolType = protocolType,
            protocolName = protocolName,
            assignments = assignments,
        )

        return SyncGroupResponse(
            header = ResponseHeader.V1(header.correlationId),
            apiVersion = version,
            outcome = outcome,
        )
    }

    private data class SyncGroupResponse(
        override val header: ResponseHeader.V1,
        val apiVersion: Short,
        val outcome: SyncGroupOutcome,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = outcome.errorCode != ErrorCode.NONE

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeInt16(outcome.errorCode.code)
            if (apiVersion >= 5) {
                writer.writeCompactNullableString(outcome.protocolType)
                writer.writeCompactNullableString(outcome.protocolName)
            }
            writer.writeCompactBytes(outcome.assignment)
            writer.writeEmptyTagBuffer()
        }
    }
}
