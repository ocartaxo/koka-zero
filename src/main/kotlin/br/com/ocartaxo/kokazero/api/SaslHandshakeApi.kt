package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.security.ConnectionSecurityContext
import br.com.ocartaxo.kokazero.security.SaslMechanism

/**
 * Handler for `SaslHandshake` (API Key 17, versions `0..1`).
 *
 * Uses legacy RequestHeader v1 and ResponseHeader v0 across all versions.
 */
class SaslHandshakeApi(
    enabledMechanisms: List<SaslMechanism> = listOf(SaslMechanism.PLAIN, SaslMechanism.SCRAM_SHA_256),
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.SASL_HANDSHAKE
    override val minVersion: Short = 0
    override val maxVersion: Short = 1

    private val enabledSet: Set<SaslMechanism> = enabledMechanisms.toSet()
    private val enabledWireNames: List<String> = enabledMechanisms.map(SaslMechanism::wireName)

    override fun usesFlexibleRequestHeader(apiVersion: Short): Boolean = false

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse =
        handle(header, reader, ConnectionSecurityContext.anonymousPlaintext())

    override suspend fun handle(
        header: RequestHeader,
        reader: BinaryReader,
        securityContext: ConnectionSecurityContext,
    ): ApiResponse {
        val requestedMechanism = reader.readString()
        val parsed = SaslMechanism.fromWireNameOrNull(requestedMechanism)

        if (parsed == null || parsed !in enabledSet) {
            return SaslHandshakeResponse(
                header = ResponseHeader.V0(header.correlationId),
                errorCode = ErrorCode.UNSUPPORTED_SASL_MECHANISM,
                mechanisms = enabledWireNames,
            )
        }

        securityContext.selectedMechanism = parsed
        securityContext.resetSaslSession()

        return SaslHandshakeResponse(
            header = ResponseHeader.V0(header.correlationId),
            errorCode = ErrorCode.NONE,
            mechanisms = enabledWireNames,
        )
    }

    private data class SaslHandshakeResponse(
        override val header: ResponseHeader.V0,
        val errorCode: ErrorCode,
        val mechanisms: List<String>,
    ) : ApiResponse {
        override val hasError: Boolean
            get() = errorCode != ErrorCode.NONE

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt16(errorCode.code)
            writer.writeArray(mechanisms) { mech ->
                writeString(mech)
            }
        }
    }
}
