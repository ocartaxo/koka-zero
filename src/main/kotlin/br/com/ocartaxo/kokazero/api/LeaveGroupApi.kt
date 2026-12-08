package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.coordinator.LeaveGroupOutcome
import br.com.ocartaxo.kokazero.coordinator.LeaveMemberInput
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader

/**
 * Handler for `LeaveGroup` (API Key 13, flexible versions `4..5`).
 *
 * Supports batched member departure (KIP-345 / KIP-800) and triggers immediate rebalance
 * for remaining active members without waiting for session timeout expiration.
 */
class LeaveGroupApi(
    private val groupCoordinator: GroupCoordinator,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.LEAVE_GROUP
    override val minVersion: Short = 4
    override val maxVersion: Short = 5

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val version = header.apiVersion
        val groupId = reader.readCompactString()
        val members = reader.readCompactArray(minElementBytes = 3) {
            val memberId = readCompactString()
            val groupInstanceId = readCompactNullableString()
            if (version >= 5) {
                readCompactNullableString() // reason (KIP-800)
            }
            skipTagBuffer()
            LeaveMemberInput(
                memberId = memberId,
                groupInstanceId = groupInstanceId,
            )
        }
        reader.skipTagBuffer()

        val outcome = groupCoordinator.leaveGroup(
            groupId = GroupId(groupId),
            membersToLeave = members,
        )

        return LeaveGroupResponse(
            header = ResponseHeader.V1(header.correlationId),
            outcome = outcome,
        )
    }

    private data class LeaveGroupResponse(
        override val header: ResponseHeader.V1,
        val outcome: LeaveGroupOutcome,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = outcome.errorCode != ErrorCode.NONE || outcome.members.any { it.errorCode != ErrorCode.NONE }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeInt16(outcome.errorCode.code)
            writer.writeCompactArray(outcome.members) { member ->
                writer.writeCompactString(member.memberId)
                writer.writeCompactNullableString(member.groupInstanceId)
                writer.writeInt16(member.errorCode.code)
                writer.writeEmptyTagBuffer()
            }
            writer.writeEmptyTagBuffer()
        }
    }
}
