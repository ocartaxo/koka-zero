package br.com.ocartaxo.kokazero.broker

import br.com.ocartaxo.kokazero.api.ApiHandler
import br.com.ocartaxo.kokazero.api.ApiVersionsApi
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import kotlinx.coroutines.CancellationException

/**
 * Decoupled suspending dispatcher that decodes incoming Kafka request headers, invokes the
 * matching [ApiHandler], records lock-free RED metrics, and frames responses with an exact
 * 4-byte `message_size` prefix.
 */
class RequestRouter(
    handlers: List<ApiHandler>,
    private val metrics: BrokerMetrics = BrokerMetrics(),
) {

    private val handlersByKey: Map<Short, ApiHandler> = buildMap {
        for (handler in handlers) {
            require(!containsKey(handler.apiKey.code)) {
                "Duplicate ApiHandler registered for ${handler.apiKey}"
            }
            put(handler.apiKey.code, handler)
        }
    }

    suspend fun route(framePayload: ByteArray): ByteArray {
        val startedAtNanos = System.nanoTime()
        val reader = BinaryReader(framePayload)
        val baseHeader = RequestHeader.readV1(reader)

        val handler = handlersByKey[baseHeader.apiKeyCode]
        if (handler == null) {
            val knownKey = ApiKey.fromCode(baseHeader.apiKeyCode)
            val elapsed = System.nanoTime() - startedAtNanos
            if (knownKey != null) {
                metrics.recordApiCall(apiKey = knownKey, durationNanos = elapsed, isError = true)
            } else {
                metrics.recordUnknownApiRequest(durationNanos = elapsed)
            }
            return encodeUnsupportedResponse(baseHeader.correlationId)
        }

        val versionSupported = baseHeader.apiVersion in handler.minVersion..handler.maxVersion
        if (!versionSupported && !handler.handlesUnsupportedVersionsDirectly) {
            metrics.recordApiCall(
                apiKey = handler.apiKey,
                durationNanos = System.nanoTime() - startedAtNanos,
                isError = true,
            )
            return encodeUnsupportedResponse(baseHeader.correlationId)
        }

        return try {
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
            val encoded = BinaryWriter().apply {
                writeSizePrefixed {
                    response.header.writeTo(this)
                    response.writeBody(this)
                }
            }.toByteArray()

            metrics.recordApiCall(
                apiKey = handler.apiKey,
                durationNanos = System.nanoTime() - startedAtNanos,
                isError = response.hasError,
            )
            encoded
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            metrics.recordApiCall(
                apiKey = handler.apiKey,
                durationNanos = System.nanoTime() - startedAtNanos,
                isError = true,
            )
            throw e
        }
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
        fun withDefaultApiVersions(
            additionalHandlers: List<ApiHandler> = emptyList(),
            metrics: BrokerMetrics = BrokerMetrics(),
        ): RequestRouter {
            require(additionalHandlers.none { it.apiKey == ApiKey.API_VERSIONS }) {
                "Do not pass ApiVersionsApi in additionalHandlers when using withDefaultApiVersions"
            }
            val advertisedRanges = buildList {
                add(ApiVersionsApi.DEFAULT_RANGE)
                addAll(additionalHandlers.map(ApiHandler::versionRange))
            }
            val apiVersionsHandler = ApiVersionsApi(supportedApis = advertisedRanges)
            return RequestRouter(
                handlers = listOf(apiVersionsHandler) + additionalHandlers,
                metrics = metrics,
            )
        }
    }
}
