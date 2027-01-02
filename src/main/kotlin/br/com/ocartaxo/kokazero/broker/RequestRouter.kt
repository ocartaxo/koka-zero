package br.com.ocartaxo.kokazero.broker

import br.com.ocartaxo.kokazero.api.ApiHandler
import br.com.ocartaxo.kokazero.api.ApiVersionsApi
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.security.AclAuthorizer
import br.com.ocartaxo.kokazero.security.ConnectionSecurityContext
import br.com.ocartaxo.kokazero.security.ResourceAccessCheck
import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.CancellationException

private val logger = KotlinLogging.logger {}

/**
 * Decoupled suspending dispatcher and **single security boundary** (`AuthorizedRouter`) that:
 * 1. Decodes incoming Kafka request headers.
 * 2. Enforces the SASL state machine when `securityContext.saslEnabled == true` (only `ApiVersions`,
 *    `SaslHandshake`, and `SaslAuthenticate` are permitted before authentication).
 * 3. Evaluates [AclAuthorizer] centrally before invoking any protected [ApiHandler].
 * 4. Records lock-free RED metrics and frames responses with an exact 4-byte `message_size` prefix.
 */
class RequestRouter(
    handlers: List<ApiHandler>,
    private val metrics: BrokerMetrics = BrokerMetrics(),
    private val aclAuthorizer: AclAuthorizer = AclAuthorizer.ALLOW_ALL,
    private val clusterMetadata: ClusterMetadata? = null,
) {

    private val handlersByKey: Map<Short, ApiHandler> = buildMap {
        for (handler in handlers) {
            require(!containsKey(handler.apiKey.code)) {
                "Duplicate ApiHandler registered for ${handler.apiKey}"
            }
            put(handler.apiKey.code, handler)
        }
    }

    suspend fun route(framePayload: ByteArray): ByteArray =
        route(framePayload, ConnectionSecurityContext.anonymousPlaintext())

    suspend fun route(
        framePayload: ByteArray,
        securityContext: ConnectionSecurityContext,
    ): ByteArray {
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

            val isPreAuthAllowed = handler.apiKey == ApiKey.API_VERSIONS ||
                handler.apiKey == ApiKey.SASL_HANDSHAKE ||
                handler.apiKey == ApiKey.SASL_AUTHENTICATE

            val bodyStart = reader.position
            val bodyBytes = if (!isPreAuthAllowed && ((securityContext.saslEnabled && !securityContext.saslAuthenticated) || aclAuthorizer.hasRestrictions())) {
                framePayload.copyOfRange(bodyStart, framePayload.size)
            } else {
                null
            }

            if (securityContext.saslEnabled && !securityContext.saslAuthenticated && !isPreAuthAllowed) {
                metrics.recordSaslAuthFailure()
                metrics.recordApiCall(
                    apiKey = handler.apiKey,
                    durationNanos = System.nanoTime() - startedAtNanos,
                    isError = true,
                )
                return encodeErrorResponse(
                    apiKey = handler.apiKey,
                    apiVersion = fullHeader.apiVersion,
                    correlationId = fullHeader.correlationId,
                    usesFlexible = handler.usesFlexibleRequestHeader(fullHeader.apiVersion),
                    errorCode = ErrorCode.ILLEGAL_SASL_STATE,
                    errorMessage = "SASL authentication required before calling ${handler.apiKey.name}",
                    requestBodyBytes = bodyBytes,
                )
            }

            if (aclAuthorizer.hasRestrictions() && !isPreAuthAllowed) {
                val safeBodyBytes = bodyBytes ?: framePayload.copyOfRange(bodyStart, framePayload.size)
                val denied: ResourceAccessCheck? = aclAuthorizer.checkRequest(
                    principal = securityContext.principal,
                    apiKey = handler.apiKey,
                    apiVersion = fullHeader.apiVersion,
                    bodyBytes = safeBodyBytes,
                    clusterMetadata = clusterMetadata,
                )
                if (denied != null) {
                    metrics.recordAclDenial()
                    logger.warn {
                        "ACL denied principal=${securityContext.principal} api=${handler.apiKey.name} " +
                            "resource=${denied.resourceType}:${denied.resourceName} op=${denied.operation}"
                    }
                    metrics.recordApiCall(
                        apiKey = handler.apiKey,
                        durationNanos = System.nanoTime() - startedAtNanos,
                        isError = true,
                    )
                    return encodeAclDeniedResponse(
                        apiKey = handler.apiKey,
                        apiVersion = fullHeader.apiVersion,
                        correlationId = fullHeader.correlationId,
                        usesFlexible = handler.usesFlexibleRequestHeader(fullHeader.apiVersion),
                        bodyBytes = safeBodyBytes,
                        denied = denied,
                    )
                }
            }

            val response = handler.handle(fullHeader, reader, securityContext)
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

    private fun encodeAclDeniedResponse(
        apiKey: ApiKey,
        apiVersion: Short,
        correlationId: CorrelationId,
        usesFlexible: Boolean,
        bodyBytes: ByteArray,
        denied: ResourceAccessCheck,
    ): ByteArray {
        val errorCode = aclAuthorizer.errorCodeFor(denied.resourceType)
        val message = "Principal is not authorized to ${denied.operation} ${denied.resourceType}:${denied.resourceName}"
        return encodeErrorResponse(
            apiKey = apiKey,
            apiVersion = apiVersion,
            correlationId = correlationId,
            usesFlexible = usesFlexible,
            errorCode = errorCode,
            errorMessage = message,
            requestBodyBytes = bodyBytes,
        )
    }

    private fun encodeErrorResponse(
        apiKey: ApiKey,
        apiVersion: Short,
        correlationId: CorrelationId,
        usesFlexible: Boolean,
        errorCode: ErrorCode,
        errorMessage: String,
        requestBodyBytes: ByteArray? = null,
    ): ByteArray = BinaryWriter(initialCapacity = 64).apply {
        writeSizePrefixed {
            if (usesFlexible) {
                ResponseHeader.V1(correlationId).writeTo(this)
            } else {
                ResponseHeader.V0(correlationId).writeTo(this)
            }

            when (apiKey) {
                ApiKey.PRODUCE -> {
                    val topics = requestBodyBytes?.let(::tryReadProduceTopics).orEmpty()
                    writeCompactArray(topics) { (topicName, partIndexes) ->
                        writeCompactString(topicName)
                        writeCompactArray(partIndexes) { pIdx ->
                            writeInt32(pIdx)
                            writeInt16(errorCode.code)
                            writeInt64(-1L) // base_offset
                            writeInt64(-1L) // log_append_time_ms
                            writeInt64(-1L) // log_start_offset
                            writeCompactArray(emptyList<Unit>()) { } // record_errors
                            writeCompactNullableString(errorMessage)
                            writeEmptyTagBuffer()
                        }
                        writeEmptyTagBuffer()
                    }
                    writeInt32(0) // throttle_time_ms
                    writeEmptyTagBuffer()
                }
                ApiKey.FETCH -> {
                    writeInt32(0) // throttle_time_ms
                    writeInt16(errorCode.code)
                    writeInt32(0) // session_id
                    writeCompactArray(emptyList<Unit>()) { }
                    writeEmptyTagBuffer()
                }
                ApiKey.CREATE_TOPICS -> {
                    val names = requestBodyBytes?.let(::tryReadCreateTopicNames).orEmpty()
                    writeInt32(0) // throttle_time_ms
                    writeCompactArray(names) { name ->
                        writeCompactString(name)
                        if (apiVersion >= 7) {
                            writeUuid(ZERO_UUID)
                        }
                        writeInt16(errorCode.code)
                        writeCompactNullableString(errorMessage)
                        writeInt32(-1) // num_partitions
                        writeInt16(-1) // replication_factor
                        writeCompactArray(emptyList<Unit>()) { }
                        writeEmptyTagBuffer()
                    }
                    writeEmptyTagBuffer()
                }
                ApiKey.METADATA -> {
                    val queriedTopics = requestBodyBytes?.let { tryReadMetadataTopics(it, apiVersion) }.orEmpty()
                    val brokers = clusterMetadata?.currentSnapshot()?.liveBrokers().orEmpty()
                    writeInt32(0) // throttle_time_ms
                    writeCompactArray(brokers) { broker ->
                        writeInt32(broker.nodeId)
                        writeCompactString(broker.host)
                        writeInt32(broker.port)
                        writeCompactNullableString(null)
                        writeEmptyTagBuffer()
                    }
                    writeCompactNullableString("koka-zero-cluster")
                    writeInt32(-1) // controller_id
                    writeCompactArray(queriedTopics) { (tid, name) ->
                        writeInt16(errorCode.code)
                        writeCompactNullableString(name)
                        if (apiVersion >= 10) {
                            writeUuid(tid)
                        }
                        writeBoolean(false)
                        writeCompactArray(emptyList<Unit>()) { }
                        writeInt32(Int.MIN_VALUE)
                        writeEmptyTagBuffer()
                    }
                    if (apiVersion in 9..10) {
                        writeInt32(Int.MIN_VALUE)
                    }
                    writeEmptyTagBuffer()
                }
                ApiKey.FIND_COORDINATOR -> {
                    writeInt32(0) // throttle_time_ms
                    if (apiVersion <= 3) {
                        writeInt16(errorCode.code)
                        writeCompactNullableString(errorMessage)
                        writeInt32(-1)
                        writeCompactString("")
                        writeInt32(-1)
                    } else {
                        val keys = requestBodyBytes?.let(::tryReadFindCoordinatorKeys).orEmpty().ifEmpty { listOf("") }
                        writeCompactArray(keys) { key ->
                            writeCompactString(key)
                            writeInt32(-1)
                            writeCompactString("")
                            writeInt32(-1)
                            writeInt16(errorCode.code)
                            writeCompactNullableString(errorMessage)
                            writeEmptyTagBuffer()
                        }
                    }
                    writeEmptyTagBuffer()
                }
                ApiKey.OFFSET_COMMIT -> {
                    val topics = requestBodyBytes?.let(::tryReadOffsetCommitTopics).orEmpty()
                    writeInt32(0)
                    writeCompactArray(topics) { (topicName, partIndexes) ->
                        writeCompactString(topicName)
                        writeCompactArray(partIndexes) { pIdx ->
                            writeInt32(pIdx)
                            writeInt16(errorCode.code)
                            writeEmptyTagBuffer()
                        }
                        writeEmptyTagBuffer()
                    }
                    writeEmptyTagBuffer()
                }
                ApiKey.TXN_OFFSET_COMMIT -> {
                    val topics = requestBodyBytes?.let(::tryReadTxnOffsetCommitTopics).orEmpty()
                    writeInt32(0)
                    writeCompactArray(topics) { (topicName, partIndexes) ->
                        writeCompactString(topicName)
                        writeCompactArray(partIndexes) { pIdx ->
                            writeInt32(pIdx)
                            writeInt16(errorCode.code)
                            writeEmptyTagBuffer()
                        }
                        writeEmptyTagBuffer()
                    }
                    writeEmptyTagBuffer()
                }
                ApiKey.OFFSET_FETCH -> {
                    writeInt32(0)
                    if (apiVersion <= 7) {
                        writeCompactArray(emptyList<Unit>()) { }
                        writeInt16(errorCode.code)
                        writeEmptyTagBuffer()
                    } else {
                        val groupIds = requestBodyBytes?.let { tryReadOffsetFetchGroups(it, apiVersion) }.orEmpty()
                        writeCompactArray(groupIds) { gid ->
                            writeCompactString(gid)
                            writeCompactArray(emptyList<Unit>()) { }
                            writeInt16(errorCode.code)
                            writeEmptyTagBuffer()
                        }
                        writeEmptyTagBuffer()
                    }
                }
                ApiKey.HEARTBEAT -> {
                    writeInt32(0)
                    writeInt16(errorCode.code)
                    writeEmptyTagBuffer()
                }
                ApiKey.LEAVE_GROUP -> {
                    writeInt32(0)
                    writeInt16(errorCode.code)
                    writeCompactArray(emptyList<Unit>()) { }
                    writeEmptyTagBuffer()
                }
                ApiKey.SYNC_GROUP -> {
                    writeInt32(0)
                    writeInt16(errorCode.code)
                    if (apiVersion >= 5) {
                        writeCompactNullableString(null)
                        writeCompactNullableString(null)
                    }
                    writeCompactBytes(ByteArray(0))
                    writeEmptyTagBuffer()
                }
                ApiKey.JOIN_GROUP -> {
                    writeInt32(0)
                    writeInt16(errorCode.code)
                    writeInt32(-1)
                    if (apiVersion >= 7) {
                        writeCompactNullableString(null)
                        writeCompactNullableString(null)
                    } else {
                        writeCompactString("")
                    }
                    writeCompactString("") // leader_id
                    if (apiVersion >= 9) {
                        writeBoolean(false) // skip_assignment
                    }
                    writeCompactString("") // member_id
                    writeCompactArray(emptyList<Unit>()) { }
                    writeEmptyTagBuffer()
                }
                ApiKey.INIT_PRODUCER_ID -> {
                    writeInt32(0)
                    writeInt16(errorCode.code)
                    writeInt64(-1L)
                    writeInt16(-1)
                    writeEmptyTagBuffer()
                }
                ApiKey.ADD_PARTITIONS_TO_TXN -> {
                    writeInt32(0)
                    if (apiVersion <= 3) {
                        val topics = requestBodyBytes?.let(::tryReadAddPartitionsToTxnV3Topics).orEmpty()
                        writeCompactArray(topics) { (topicName, partIndexes) ->
                            writeCompactString(topicName)
                            writeCompactArray(partIndexes) { pIdx ->
                                writeInt32(pIdx)
                                writeInt16(errorCode.code)
                                writeEmptyTagBuffer()
                            }
                            writeEmptyTagBuffer()
                        }
                    } else {
                        writeInt16(errorCode.code)
                        writeCompactArray(emptyList<Unit>()) { }
                    }
                    writeEmptyTagBuffer()
                }
                ApiKey.ADD_OFFSETS_TO_TXN,
                ApiKey.END_TXN,
                -> {
                    writeInt32(0)
                    writeInt16(errorCode.code)
                    writeEmptyTagBuffer()
                }
                ApiKey.WRITE_TXN_MARKERS -> {
                    writeCompactArray(emptyList<Unit>()) { }
                    writeEmptyTagBuffer()
                }
                ApiKey.DESCRIBE_TOPIC_PARTITIONS -> {
                    val names = requestBodyBytes?.let(::tryReadDescribeTopicNames).orEmpty().sorted()
                    writeInt32(0)
                    writeCompactArray(names) { name ->
                        writeInt16(errorCode.code)
                        writeCompactNullableString(name)
                        writeUuid(ZERO_UUID)
                        writeBoolean(false)
                        writeCompactArray(emptyList<Unit>()) { }
                        writeInt32(Int.MIN_VALUE)
                        writeEmptyTagBuffer()
                    }
                    writeInt8(-1)
                    writeEmptyTagBuffer()
                }
                else -> {
                    writeInt32(0)
                    writeInt16(errorCode.code)
                    if (usesFlexible) {
                        writeEmptyTagBuffer()
                    }
                }
            }
        }
    }.toByteArray()

    private fun tryReadProduceTopics(bodyBytes: ByteArray): List<Pair<String, List<Int>>> = runCatching {
        val r = BinaryReader(bodyBytes)
        r.readCompactNullableString()
        r.readInt16()
        r.readInt32()
        r.readCompactArray(minElementBytes = 3) {
            val name = readCompactString()
            val parts = readCompactArray(minElementBytes = 6) {
                val pIdx = readInt32()
                readCompactNullableBytes()
                skipTagBuffer()
                pIdx
            }
            skipTagBuffer()
            name to parts
        }
    }.getOrDefault(emptyList())

    private fun tryReadCreateTopicNames(bodyBytes: ByteArray): List<String> = runCatching {
        val r = BinaryReader(bodyBytes)
        r.readCompactArray(minElementBytes = 4) {
            val name = readCompactString()
            readInt32()
            readInt16()
            readCompactArray(minElementBytes = 6) {
                readInt32()
                readCompactArray(minElementBytes = 4) { readInt32() }
                skipTagBuffer()
            }
            readCompactArray(minElementBytes = 3) {
                readCompactString()
                readCompactNullableString()
                skipTagBuffer()
            }
            skipTagBuffer()
            name
        }
    }.getOrDefault(emptyList())

    private fun tryReadMetadataTopics(
        bodyBytes: ByteArray,
        apiVersion: Short,
    ): List<Pair<java.util.UUID, String?>> = runCatching {
        val r = BinaryReader(bodyBytes)
        r.readCompactNullableArray(minElementBytes = 2) {
            val tid = if (apiVersion >= 10) readUuid() else ZERO_UUID
            val name = readCompactNullableString()
            skipTagBuffer()
            tid to name
        }.orEmpty()
    }.getOrDefault(emptyList())

    private fun tryReadDescribeTopicNames(bodyBytes: ByteArray): List<String> = runCatching {
        val r = BinaryReader(bodyBytes)
        r.readCompactArray(minElementBytes = 2) {
            val name = readCompactString()
            skipTagBuffer()
            name
        }
    }.getOrDefault(emptyList())

    private fun tryReadFindCoordinatorKeys(bodyBytes: ByteArray): List<String> = runCatching {
        val r = BinaryReader(bodyBytes)
        r.readInt8()
        r.readCompactArray(minElementBytes = 1) { readCompactString() }
    }.getOrDefault(emptyList())

    private fun tryReadOffsetCommitTopics(bodyBytes: ByteArray): List<Pair<String, List<Int>>> = runCatching {
        val r = BinaryReader(bodyBytes)
        r.readCompactString()
        r.readInt32()
        r.readCompactString()
        r.readCompactNullableString()
        readTopicPartitionIndexes(r, partitionMinBytes = 18) {
            val pIdx = readInt32()
            readInt64()
            readInt32()
            readCompactNullableString()
            skipTagBuffer()
            pIdx
        }
    }.getOrDefault(emptyList())

    private fun tryReadTxnOffsetCommitTopics(bodyBytes: ByteArray): List<Pair<String, List<Int>>> = runCatching {
        val r = BinaryReader(bodyBytes)
        r.readCompactString()
        r.readCompactString()
        r.readInt64()
        r.readInt16()
        r.readInt32()
        r.readCompactString()
        r.readCompactNullableString()
        readTopicPartitionIndexes(r, partitionMinBytes = 18) {
            val pIdx = readInt32()
            readInt64()
            readInt32()
            readCompactNullableString()
            skipTagBuffer()
            pIdx
        }
    }.getOrDefault(emptyList())

    private fun tryReadOffsetFetchGroups(bodyBytes: ByteArray, apiVersion: Short): List<String> = runCatching {
        val r = BinaryReader(bodyBytes)
        r.readCompactArray(minElementBytes = 2) {
            val gid = readCompactString()
            if (apiVersion >= 9) {
                readCompactNullableString()
                readInt32()
            }
            readCompactNullableArray(minElementBytes = 3) {
                readCompactString()
                readCompactArray(minElementBytes = 4) { readInt32() }
                skipTagBuffer()
            }
            skipTagBuffer()
            gid
        }
    }.getOrDefault(emptyList())

    private fun tryReadAddPartitionsToTxnV3Topics(bodyBytes: ByteArray): List<Pair<String, List<Int>>> = runCatching {
        val r = BinaryReader(bodyBytes)
        r.readCompactString()
        r.readInt64()
        r.readInt16()
        readTopicPartitionIndexes(r, partitionMinBytes = 4) { readInt32() }
    }.getOrDefault(emptyList())

    private inline fun readTopicPartitionIndexes(
        reader: BinaryReader,
        partitionMinBytes: Int,
        crossinline readPartition: BinaryReader.() -> Int,
    ): List<Pair<String, List<Int>>> = reader.readCompactArray(minElementBytes = 3) {
        val name = readCompactString()
        val parts = readCompactArray(minElementBytes = partitionMinBytes) { readPartition() }
        skipTagBuffer()
        name to parts
    }

    companion object {
        private val ZERO_UUID = java.util.UUID(0L, 0L)

        /**
         * Builds a [RequestRouter] with [ApiVersionsApi] automatically advertising [additionalHandlers]
         * alongside `ApiVersions (0..4)`.
         */
        fun withDefaultApiVersions(
            additionalHandlers: List<ApiHandler> = emptyList(),
            metrics: BrokerMetrics = BrokerMetrics(),
            aclAuthorizer: AclAuthorizer = AclAuthorizer.ALLOW_ALL,
            clusterMetadata: ClusterMetadata? = null,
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
                aclAuthorizer = aclAuthorizer,
                clusterMetadata = clusterMetadata,
            )
        }
    }
}
