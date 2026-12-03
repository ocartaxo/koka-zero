package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader

/**
 * Handler for `ApiVersions` (API Key 18, versions `0..4`).
 *
 * Follows KIP-482 and KIP-511:
 * - Requests `v0..v2` use RequestHeader v1; requests `v3..v4` use RequestHeader v2 (`TAG_BUFFER`).
 * - Responses **always** use [ResponseHeader.V0] (`correlation_id` only).
 * - Unsupported versions (`< 0` or `> 4`) fall back to `v0` response body with `UNSUPPORTED_VERSION (35)`
 *   and advertise supported API ranges so clients can negotiate versions cleanly.
 */
class ApiVersionsApi(
    supportedApis: List<ApiVersionRange> = listOf(DEFAULT_RANGE),
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.API_VERSIONS
    override val minVersion: Short = MIN_VERSION
    override val maxVersion: Short = MAX_VERSION
    override val handlesUnsupportedVersionsDirectly: Boolean = true

    private val sortedApis: List<ApiVersionRange> =
        supportedApis.distinctBy { it.apiKey }.sortedBy { it.apiKey.code }

    override fun usesFlexibleRequestHeader(apiVersion: Short): Boolean = apiVersion >= 3

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val requestedVersion = header.apiVersion
        if (requestedVersion !in minVersion..maxVersion) {
            return ApiVersionsResponse(
                header = ResponseHeader.V0(header.correlationId),
                encodingVersion = 0,
                errorCode = ErrorCode.UNSUPPORTED_VERSION,
                apiKeys = sortedApis,
            )
        }

        if (requestedVersion >= 3 && reader.hasRemaining()) {
            // Flexible v3/v4 body: client_software_name (COMPACT_STRING), client_software_version (COMPACT_STRING), TAG_BUFFER
            reader.readCompactString()
            reader.readCompactString()
            reader.skipTagBuffer()
        }

        return ApiVersionsResponse(
            header = ResponseHeader.V0(header.correlationId),
            encodingVersion = requestedVersion,
            errorCode = ErrorCode.NONE,
            apiKeys = sortedApis,
        )
    }

    private data class ApiVersionsResponse(
        override val header: ResponseHeader.V0,
        val encodingVersion: Short,
        val errorCode: ErrorCode,
        val apiKeys: List<ApiVersionRange>,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = errorCode != ErrorCode.NONE

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt16(errorCode.code)
            when (encodingVersion.toInt()) {
                0 -> writeLegacyApiKeys(writer)
                1, 2 -> {
                    writeLegacyApiKeys(writer)
                    writer.writeInt32(0) // throttle_time_ms
                }
                else -> {
                    writer.writeCompactArray(apiKeys) { entry ->
                        writeInt16(entry.apiKey.code)
                        writeInt16(entry.minVersion)
                        writeInt16(entry.maxVersion)
                        writeEmptyTagBuffer()
                    }
                    writer.writeInt32(0) // throttle_time_ms
                    writer.writeEmptyTagBuffer()
                }
            }
        }

        private fun writeLegacyApiKeys(writer: BinaryWriter) {
            writer.writeArray(apiKeys) { entry ->
                writeInt16(entry.apiKey.code)
                writeInt16(entry.minVersion)
                writeInt16(entry.maxVersion)
            }
        }
    }

    companion object {
        const val MIN_VERSION: Short = 0
        const val MAX_VERSION: Short = 4

        val DEFAULT_RANGE: ApiVersionRange = ApiVersionRange(
            apiKey = ApiKey.API_VERSIONS,
            minVersion = MIN_VERSION,
            maxVersion = MAX_VERSION,
        )
    }
}
