package br.com.ocartaxo.kokazero.broker

import br.com.ocartaxo.kokazero.api.ApiHandler
import br.com.ocartaxo.kokazero.api.ApiVersionsApi
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader

/**
 * Decoupled suspending dispatcher that decodes incoming Kafka request headers, invokes the
 * matching [ApiHandler], and frames responses with an exact 4-byte `message_size` prefix.
 */
class RequestRouter(handlers: List<ApiHandler>) {

    private val handlersByKey: Map<Short, ApiHandler> = buildMap {
        for (handler in handlers) {
            require(!containsKey(handler.apiKey.code)) {
                "Duplicate ApiHandler registered for ${handler.apiKey}"
            }
            put(handler.apiKey.code, handler)
        }
    }

    suspend fun route(framePayload: ByteArray): ByteArray {
        val reader = BinaryReader(framePayload)
        val baseHeader = RequestHeader.readV1(reader)

        val handler = handlersByKey[baseHeader.apiKeyCode]
            ?: return encodeUnsupportedResponse(baseHeader.correlationId)

        val versionSupported = baseHeader.apiVersion in handler.minVersion..handler.maxVersion
        if (!versionSupported && !handler.handlesUnsupportedVersionsDirectly) {
            return encodeUnsupportedResponse(baseHeader.correlationId)
        }

        val fullHeader = if (handler.usesFlexibleRequestHeader(baseHeader.apiVersion)) {
            val taggedFields = if (versionSupported || reader.hasRemaining()) {
                reader.readTagBuffer()
            } else {
                emptyList()
            }
            baseHeader.copy(taggedFields = taggedFields)
        } else {
            baseHeader
        }

        val response = handler.handle(fullHeader, reader)
        return BinaryWriter().apply {
            writeSizePrefixed {
                response.header.writeTo(this)
                response.writeBody(this)
            }
        }.toByteArray()
    }

    private fun encodeUnsupportedResponse(correlationId: CorrelationId): ByteArray =
        BinaryWriter(initialCapacity = 16).apply {
            writeSizePrefixed {
                ResponseHeader.V0(correlationId).writeTo(this)
                writeInt16(ErrorCode.UNSUPPORTED_VERSION.code)
            }
        }.toByteArray()

    companion object {
        /**
         * Builds a [RequestRouter] with [ApiVersionsApi] automatically advertising [additionalHandlers]
         * alongside `ApiVersions (0..4)`.
         */
        fun withDefaultApiVersions(additionalHandlers: List<ApiHandler> = emptyList()): RequestRouter {
            require(additionalHandlers.none { it.apiKey == ApiKey.API_VERSIONS }) {
                "Do not pass ApiVersionsApi in additionalHandlers when using withDefaultApiVersions"
            }
            val advertisedRanges = buildList {
                add(ApiVersionsApi.DEFAULT_RANGE)
                addAll(additionalHandlers.map(ApiHandler::versionRange))
            }
            val apiVersionsHandler = ApiVersionsApi(supportedApis = advertisedRanges)
            return RequestRouter(listOf(apiVersionsHandler) + additionalHandlers)
        }
    }
}
