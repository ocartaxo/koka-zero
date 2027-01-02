package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.ProtocolDecodeException
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.security.ConnectionSecurityContext
import br.com.ocartaxo.kokazero.security.CredentialStore
import br.com.ocartaxo.kokazero.security.KafkaPrincipal
import br.com.ocartaxo.kokazero.security.PlainAuthResult
import br.com.ocartaxo.kokazero.security.SaslMechanism
import br.com.ocartaxo.kokazero.security.ScramSha256
import br.com.ocartaxo.kokazero.security.ScramVerificationResult

/**
 * Handler for `SaslAuthenticate` (API Key 36, versions `0..2`).
 *
 * Supports `PLAIN` (single round-trip) and `SCRAM-SHA-256` (two round-trip RFC 5802 / RFC 7677),
 * integrating with [CredentialStore]'s bounded LRU digest cache to protect against reconnect-storm DoS.
 */
class SaslAuthenticateApi(
    private val credentialStore: CredentialStore,
    private val metrics: BrokerMetrics? = null,
    private val sessionLifetimeMs: Long = 0L,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.SASL_AUTHENTICATE
    override val minVersion: Short = 0
    override val maxVersion: Short = 2

    override fun usesFlexibleRequestHeader(apiVersion: Short): Boolean = apiVersion >= 2

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse =
        handle(header, reader, ConnectionSecurityContext.anonymousPlaintext())

    override suspend fun handle(
        header: RequestHeader,
        reader: BinaryReader,
        securityContext: ConnectionSecurityContext,
    ): ApiResponse {
        val version = header.apiVersion
        val authBytes = if (version >= 2) {
            val bytes = reader.readCompactBytes()
            reader.skipTagBuffer()
            bytes
        } else {
            val len = reader.readInt32()
            if (len < 0) {
                throw ProtocolDecodeException("Non-nullable BYTES cannot have negative length: $len")
            }
            reader.readBytes(len)
        }

        val mechanism = securityContext.selectedMechanism
            ?: return authResponse(
                header = header,
                errorCode = ErrorCode.ILLEGAL_SASL_STATE,
                errorMessage = "SaslHandshake must complete before SaslAuthenticate",
                authBytes = ByteArray(0),
            )

        return when (mechanism) {
            SaslMechanism.PLAIN -> handlePlain(header, authBytes, securityContext)
            SaslMechanism.SCRAM_SHA_256 -> handleScram(header, authBytes, securityContext)
        }
    }

    private fun handlePlain(
        header: RequestHeader,
        authBytes: ByteArray,
        securityContext: ConnectionSecurityContext,
    ): ApiResponse {
        return when (val result = credentialStore.verifyPlain(authBytes)) {
            is PlainAuthResult.Success -> {
                securityContext.markAuthenticated(result.principal)
                metrics?.recordSaslAuthSuccess()
                authResponse(
                    header = header,
                    errorCode = ErrorCode.NONE,
                    errorMessage = null,
                    authBytes = ByteArray(0),
                )
            }
            is PlainAuthResult.Failure -> {
                securityContext.resetSaslSession()
                metrics?.recordSaslAuthFailure()
                authResponse(
                    header = header,
                    errorCode = ErrorCode.SASL_AUTHENTICATION_FAILED,
                    errorMessage = result.reason,
                    authBytes = ByteArray(0),
                )
            }
        }
    }

    private fun handleScram(
        header: RequestHeader,
        authBytes: ByteArray,
        securityContext: ConnectionSecurityContext,
    ): ApiResponse {
        val existingSession = securityContext.scramSession
        if (existingSession == null) {
            // Round 1: client-first-message -> server-first-message
            val session = ScramSha256.createServerSession(
                rawClientFirst = authBytes,
                credentialLookup = credentialStore::getScramCredential,
            )
            if (session == null) {
                metrics?.recordSaslAuthFailure()
                return authResponse(
                    header = header,
                    errorCode = ErrorCode.SASL_AUTHENTICATION_FAILED,
                    errorMessage = "Authentication failed",
                    authBytes = ByteArray(0),
                )
            }
            securityContext.scramSession = session
            return authResponse(
                header = header,
                errorCode = ErrorCode.NONE,
                errorMessage = null,
                authBytes = session.serverFirstMessageBytes,
            )
        }

        // Round 2: client-final-message -> server-final-message
        return when (val result = existingSession.verifyClientFinal(authBytes)) {
            is ScramVerificationResult.Success -> {
                securityContext.markAuthenticated(KafkaPrincipal.user(result.username))
                metrics?.recordSaslAuthSuccess()
                authResponse(
                    header = header,
                    errorCode = ErrorCode.NONE,
                    errorMessage = null,
                    authBytes = result.serverFinalMessageBytes,
                )
            }
            is ScramVerificationResult.Failure -> {
                securityContext.resetSaslSession()
                metrics?.recordSaslAuthFailure()
                authResponse(
                    header = header,
                    errorCode = ErrorCode.SASL_AUTHENTICATION_FAILED,
                    errorMessage = result.message,
                    authBytes = ByteArray(0),
                )
            }
        }
    }

    private fun authResponse(
        header: RequestHeader,
        errorCode: ErrorCode,
        errorMessage: String?,
        authBytes: ByteArray,
    ): ApiResponse {
        val version = header.apiVersion
        val respHeader: ResponseHeader = if (version >= 2) {
            ResponseHeader.V1(header.correlationId)
        } else {
            ResponseHeader.V0(header.correlationId)
        }
        return SaslAuthenticateResponse(
            header = respHeader,
            apiVersion = version,
            errorCode = errorCode,
            errorMessage = errorMessage,
            authBytes = authBytes,
            sessionLifetimeMs = sessionLifetimeMs,
        )
    }

    private data class SaslAuthenticateResponse(
        override val header: ResponseHeader,
        val apiVersion: Short,
        val errorCode: ErrorCode,
        val errorMessage: String?,
        val authBytes: ByteArray,
        val sessionLifetimeMs: Long,
    ) : ApiResponse {
        override val hasError: Boolean
            get() = errorCode != ErrorCode.NONE

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt16(errorCode.code)
            if (apiVersion >= 2) {
                writer.writeCompactNullableString(errorMessage)
                writer.writeCompactBytes(authBytes)
                writer.writeInt64(sessionLifetimeMs)
                writer.writeEmptyTagBuffer()
            } else {
                writer.writeNullableString(errorMessage)
                writer.writeInt32(authBytes.size)
                writer.writeBytes(authBytes)
                if (apiVersion >= 1) {
                    writer.writeInt64(sessionLifetimeMs)
                }
            }
        }
    }
}
