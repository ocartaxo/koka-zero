package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.coordinator.GroupProtocolMetadata
import br.com.ocartaxo.kokazero.coordinator.JoinGroupOutcome
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader

/**
 * Handler for `JoinGroup` (API Key 11, flexible versions `6..9`).
 *
 * Cooperatively suspends until all active group members have joined (or the rebalance timeout expires),
 * performs leader election and protocol negotiation, and returns member metadata exclusively to the elected leader.
 */
class JoinGroupApi(
    private val groupCoordinator: GroupCoordinator,
    private val requireKnownMemberId: Boolean = false,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.JOIN_GROUP
    override val minVersion: Short = 6
    override val maxVersion: Short = 9

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val version = header.apiVersion
        val groupId = reader.readCompactString()
        val sessionTimeoutMs = reader.readInt32()
        val rebalanceTimeoutMs = reader.readInt32()
        val memberId = reader.readCompactString()
        val groupInstanceId = reader.readCompactNullableString()
        val protocolType = reader.readCompactString()

        val protocols = reader.readCompactArray(minElementBytes = 3) {
            val name = readCompactString()
            val metadata = readCompactBytes()
            skipTagBuffer()
            GroupProtocolMetadata(name = name, metadata = metadata)
        }
        if (version >= 8) {
            reader.readCompactNullableString() // reason (KIP-800)
        }
        reader.skipTagBuffer()

        val outcome = groupCoordinator.joinGroup(
            groupId = GroupId(groupId),
            memberId = memberId,
            groupInstanceId = groupInstanceId,
            clientId = header.clientId.orEmpty(),
            sessionTimeoutMs = sessionTimeoutMs,
            rebalanceTimeoutMs = rebalanceTimeoutMs,
            protocolType = protocolType,
            protocols = protocols,
            requireKnownMemberId = requireKnownMemberId,
        )

        return JoinGroupResponse(
            header = ResponseHeader.V1(header.correlationId),
            apiVersion = version,
            outcome = outcome,
        )
    }

    private data class JoinGroupResponse(
        override val header: ResponseHeader.V1,
        val apiVersion: Short,
        val outcome: JoinGroupOutcome,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = outcome.errorCode != ErrorCode.NONE && outcome.errorCode != ErrorCode.MEMBER_ID_REQUIRED

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeInt16(outcome.errorCode.code)
            writer.writeInt32(outcome.generationId)
            if (apiVersion >= 7) {
                writer.writeCompactNullableString(outcome.protocolType)
                writer.writeCompactNullableString(outcome.protocolName)
            } else {
                writer.writeCompactString(outcome.protocolName.orEmpty())
            }
            writer.writeCompactString(outcome.leaderId)
            if (apiVersion >= 9) {
                writer.writeBoolean(outcome.skipAssignment)
            }
            writer.writeCompactString(outcome.memberId)
            writer.writeCompactArray(outcome.members) { member ->
                writer.writeCompactString(member.memberId)
                writer.writeCompactNullableString(member.groupInstanceId)
                writer.writeCompactBytes(member.metadata)
                writer.writeEmptyTagBuffer()
            }
            writer.writeEmptyTagBuffer()
        }
    }
}
