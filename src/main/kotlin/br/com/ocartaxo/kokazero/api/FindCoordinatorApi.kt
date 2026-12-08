package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader

/**
 * Handler for `FindCoordinator` (API Key 10, flexible versions `3..6`).
 *
 * Supports both single-key lookup (`v3`: `key` + `key_type`) and batched lookup (`v4..v6`, KIP-699:
 * `key_type` + `coordinator_keys`), resolving the active standalone/leader broker endpoint.
 */
class FindCoordinatorApi(
    private val brokerId: Int,
    private val advertisedHost: String,
    private val portProvider: () -> Int,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.FIND_COORDINATOR
    override val minVersion: Short = 3
    override val maxVersion: Short = 6

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val version = header.apiVersion
        val keyType: Byte
        val keys: List<String>

        if (version <= 3) {
            val singleKey = reader.readCompactString()
            keyType = reader.readInt8()
            reader.skipTagBuffer()
            keys = listOf(singleKey)
        } else {
            keyType = reader.readInt8()
            keys = reader.readCompactArray(minElementBytes = 1) {
                readCompactString()
            }
            reader.skipTagBuffer()
        }

        val port = portProvider()
        val validType = keyType == KEY_TYPE_GROUP || keyType == KEY_TYPE_TRANSACTION

        val resolved = keys.map { key ->
            when {
                !validType -> CoordinatorEntry(
                    key = key,
                    nodeId = -1,
                    host = "",
                    port = -1,
                    errorCode = ErrorCode.INVALID_REQUEST,
                )
                key.isBlank() -> CoordinatorEntry(
                    key = key,
                    nodeId = -1,
                    host = "",
                    port = -1,
                    errorCode = if (keyType == KEY_TYPE_GROUP) ErrorCode.INVALID_GROUP_ID else ErrorCode.INVALID_REQUEST,
                )
                else -> CoordinatorEntry(
                    key = key,
                    nodeId = brokerId,
                    host = advertisedHost,
                    port = port,
                    errorCode = ErrorCode.NONE,
                )
            }
        }

        return FindCoordinatorResponse(
            header = ResponseHeader.V1(header.correlationId),
            apiVersion = version,
            coordinators = resolved,
        )
    }

    private data class CoordinatorEntry(
        val key: String,
        val nodeId: Int,
        val host: String,
        val port: Int,
        val errorCode: ErrorCode,
        val errorMessage: String? = null,
    )

    private data class FindCoordinatorResponse(
        override val header: ResponseHeader.V1,
        val apiVersion: Short,
        val coordinators: List<CoordinatorEntry>,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = coordinators.any { it.errorCode != ErrorCode.NONE }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            if (apiVersion <= 3) {
                val single = coordinators.firstOrNull() ?: CoordinatorEntry(
                    key = "",
                    nodeId = -1,
                    host = "",
                    port = -1,
                    errorCode = ErrorCode.INVALID_REQUEST,
                )
                writer.writeInt16(single.errorCode.code)
                writer.writeCompactNullableString(single.errorMessage)
                writer.writeInt32(single.nodeId)
                writer.writeCompactString(single.host)
                writer.writeInt32(single.port)
                writer.writeEmptyTagBuffer()
            } else {
                writer.writeCompactArray(coordinators) { entry ->
                    writer.writeCompactString(entry.key)
                    writer.writeInt32(entry.nodeId)
                    writer.writeCompactString(entry.host)
                    writer.writeInt32(entry.port)
                    writer.writeInt16(entry.errorCode.code)
                    writer.writeCompactNullableString(entry.errorMessage)
                    writer.writeEmptyTagBuffer()
                }
                writer.writeEmptyTagBuffer()
            }
        }
    }

    companion object {
        const val KEY_TYPE_GROUP: Byte = 0
        const val KEY_TYPE_TRANSACTION: Byte = 1
    }
}
