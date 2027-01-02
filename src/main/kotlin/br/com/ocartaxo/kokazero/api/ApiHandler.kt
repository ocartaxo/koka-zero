package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.security.ConnectionSecurityContext

/**
 * Immutable inclusive version range supported by a registered Kafka API handler.
 */
data class ApiVersionRange(
    val apiKey: ApiKey,
    val minVersion: Short,
    val maxVersion: Short,
) {
    init {
        require(minVersion <= maxVersion) {
            "minVersion ($minVersion) must be <= maxVersion ($maxVersion) for $apiKey"
        }
    }
}

/**
 * Typed Kafka API response carrying its header (`V0` or `V1`), error indicator for RED metrics,
 * and binary body encoder.
 */
interface ApiResponse {
    val header: ResponseHeader
    val hasError: Boolean
        get() = false

    fun writeBody(writer: BinaryWriter)
}

/**
 * Cohesive suspending handler for a single Kafka Wire Protocol [ApiKey].
 */
interface ApiHandler {
    val apiKey: ApiKey
    val minVersion: Short
    val maxVersion: Short

    val versionRange: ApiVersionRange
        get() = ApiVersionRange(apiKey = apiKey, minVersion = minVersion, maxVersion = maxVersion)

    /**
     * Indicates whether requests at [apiVersion] carry KIP-482 RequestHeader v2 (`TAG_BUFFER`).
     */
    fun usesFlexibleRequestHeader(apiVersion: Short): Boolean = true

    /**
     * Indicates whether versions outside `minVersion..maxVersion` are handled directly by [handle]
     * (such as KIP-511 `ApiVersions` v0 fallback) instead of generic router rejection.
     */
    val handlesUnsupportedVersionsDirectly: Boolean
        get() = false

    suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse

    suspend fun handle(
        header: RequestHeader,
        reader: BinaryReader,
        securityContext: ConnectionSecurityContext,
    ): ApiResponse = handle(header, reader)
}
