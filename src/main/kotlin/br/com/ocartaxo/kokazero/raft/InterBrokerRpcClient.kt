package br.com.ocartaxo.kokazero.raft

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.transaction.WriteTxnMarkersRequestData
import br.com.ocartaxo.kokazero.transaction.WriteTxnMarkersResponseData
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.sockets.Socket
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.cancel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import java.io.IOException
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

private val logger = KotlinLogging.logger {}

/**
 * Result of a single partition replicated via inter-broker follower `Fetch` (`v14`).
 */
data class ReplicatedPartitionFetchResult(
    val topicId: UUID,
    val partitionIndex: Int,
    val errorCode: ErrorCode,
    val highWatermark: Long,
    val lastStableOffset: Long,
    val logStartOffset: Long,
    val recordsBytes: ByteArray?,
)

/**
 * Request descriptor for a single partition in an inter-broker follower `Fetch` (`v14`).
 */
data class FollowerPartitionFetchQuery(
    val topicId: UUID,
    val partitionIndex: Int,
    val leaderEpoch: Int,
    val fetchOffset: Long,
    val logStartOffset: Long,
    val partitionMaxBytes: Int,
)

/**
 * Optional transport-level hook for deterministic fault injection, asymmetric partitions,
 * and selective `ApiKey` drops on outgoing inter-broker RPCs.
 */
fun interface InterBrokerRpcInterceptor {
    suspend fun intercept(
        fromNodeId: Int,
        toHost: String,
        toPort: Int,
        lane: InterBrokerRpcClient.ChannelLane,
        apiKey: ApiKey,
        apiVersion: Short,
        proceed: suspend () -> BinaryReader?,
    ): BinaryReader?
}

/**
 * Asynchronous `ktor-network` inter-broker RPC client multiplexing persistent TCP channels by
 * [CorrelationId] across separate control-plane (`CONTROL`) and data-plane (`REPLICATION`) lanes per peer:
 * - Short synchronized frame writes (`writeMutex`) decoupled from a dedicated per-connection reader coroutine
 *   completing `ConcurrentHashMap<Int, CompletableDeferred<BinaryReader>>` entries out-of-lock.
 * - Bounded in-flight concurrency per lane via [Semaphore] (`maxInFlightPerConnection`) and immediate
 *   fail-fast completion of all pending requests upon socket EOF/reset.
 */
class InterBrokerRpcClient(
    private val localNodeId: Int,
    private val maxResponseBytes: Int = DEFAULT_MAX_RESPONSE_BYTES,
    private val defaultRpcTimeoutMs: Long = DEFAULT_RPC_TIMEOUT_MS,
    private val maxInFlightPerConnection: Int = DEFAULT_MAX_IN_FLIGHT_PER_CONNECTION,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val rpcInterceptor: InterBrokerRpcInterceptor? = null,
) {
    init {
        require(maxInFlightPerConnection >= 1) {
            "maxInFlightPerConnection must be >= 1, got: $maxInFlightPerConnection"
        }
    }

    enum class ChannelLane {
        CONTROL,
        REPLICATION,
    }

    private val clientSupervisor = SupervisorJob()
    private val clientScope = CoroutineScope(
        clientSupervisor + ioDispatcher + CoroutineName("koka-interbroker-rpc-$localNodeId"),
    )
    private val selectorManager = ActorSelectorManager(ioDispatcher)
    private val slots = ConcurrentHashMap<PeerChannelKey, PeerSlot>()
    private val correlationCounter = AtomicInteger(1)
    private val closed = AtomicBoolean(false)

    suspend fun sendVote(
        host: String,
        port: Int,
        request: VoteRequestData,
        timeoutMs: Long = defaultRpcTimeoutMs,
    ): VoteResponseData? {
        val reader = sendFlexibleRequest(
            host = host,
            port = port,
            lane = ChannelLane.CONTROL,
            apiKey = ApiKey.VOTE,
            apiVersion = 1,
            timeoutMs = timeoutMs,
        ) {
            request.writeTo(this, apiVersion = 1)
        } ?: return null
        return VoteResponseData.readFrom(reader)
    }

    suspend fun sendRaftAppend(
        host: String,
        port: Int,
        request: RaftAppendRequestData,
        timeoutMs: Long = defaultRpcTimeoutMs,
    ): RaftAppendResponseData? {
        val reader = sendFlexibleRequest(
            host = host,
            port = port,
            lane = ChannelLane.CONTROL,
            apiKey = ApiKey.RAFT_APPEND,
            apiVersion = 0,
            timeoutMs = timeoutMs,
        ) {
            request.writeTo(this)
        } ?: return null
        return RaftAppendResponseData.readFrom(reader)
    }

    suspend fun sendFetchSnapshot(
        host: String,
        port: Int,
        request: FetchSnapshotRequestData,
        timeoutMs: Long = maxOf(defaultRpcTimeoutMs, 3_000L),
    ): FetchSnapshotResponseData? {
        val reader = sendFlexibleRequest(
            host = host,
            port = port,
            lane = ChannelLane.CONTROL,
            apiKey = ApiKey.FETCH_SNAPSHOT,
            apiVersion = 0,
            timeoutMs = timeoutMs,
        ) {
            request.writeTo(this)
        } ?: return null
        return FetchSnapshotResponseData.readFrom(reader)
    }

    suspend fun sendBrokerHeartbeat(
        host: String,
        port: Int,
        request: BrokerHeartbeatRequestData,
        timeoutMs: Long = defaultRpcTimeoutMs,
    ): BrokerHeartbeatResponseData? {
        val reader = sendFlexibleRequest(
            host = host,
            port = port,
            lane = ChannelLane.CONTROL,
            apiKey = ApiKey.BROKER_HEARTBEAT,
            apiVersion = 0,
            timeoutMs = timeoutMs,
        ) {
            request.writeTo(this)
        } ?: return null
        return BrokerHeartbeatResponseData.readFrom(reader)
    }

    suspend fun sendAlterPartition(
        host: String,
        port: Int,
        request: AlterPartitionRequestData,
        timeoutMs: Long = defaultRpcTimeoutMs,
    ): AlterPartitionResponseData? {
        val reader = sendFlexibleRequest(
            host = host,
            port = port,
            lane = ChannelLane.CONTROL,
            apiKey = ApiKey.ALTER_PARTITION,
            apiVersion = 0,
            timeoutMs = timeoutMs,
        ) {
            request.writeTo(this)
        } ?: return null
        return AlterPartitionResponseData.readFrom(reader)
    }

    suspend fun sendWriteTxnMarkers(
        host: String,
        port: Int,
        request: WriteTxnMarkersRequestData,
        timeoutMs: Long = maxOf(defaultRpcTimeoutMs, 3_000L),
    ): WriteTxnMarkersResponseData? {
        val reader = sendFlexibleRequest(
            host = host,
            port = port,
            lane = ChannelLane.CONTROL,
            apiKey = ApiKey.WRITE_TXN_MARKERS,
            apiVersion = 1,
            timeoutMs = timeoutMs,
        ) {
            request.writeTo(this)
        } ?: return null
        return WriteTxnMarkersResponseData.readFrom(reader)
    }

    suspend fun forwardRawFlexibleRequest(
        host: String,
        port: Int,
        apiKey: ApiKey,
        apiVersion: Short,
        rawRequestBody: ByteArray,
        timeoutMs: Long = maxOf(defaultRpcTimeoutMs, 3_000L),
    ): BinaryReader? = sendFlexibleRequest(
        host = host,
        port = port,
        lane = ChannelLane.CONTROL,
        apiKey = apiKey,
        apiVersion = apiVersion,
        timeoutMs = timeoutMs,
    ) {
        writeBytes(rawRequestBody)
    }

    suspend fun sendFollowerFetch(
        host: String,
        port: Int,
        replicaId: Int,
        queries: List<FollowerPartitionFetchQuery>,
        maxWaitMs: Int = 120,
        minBytes: Int = 1,
        requestMaxBytes: Int = (queries.size.coerceAtLeast(1).toLong() * DEFAULT_REPLICA_FETCH_MAX_BYTES.toLong())
            .coerceAtMost(
                (maxResponseBytes / 2)
                    .coerceAtLeast(DEFAULT_REPLICA_FETCH_MAX_BYTES)
                    .coerceAtMost(MAX_GROUPED_REPLICA_FETCH_BYTES)
                    .toLong(),
            )
            .toInt(),
        timeoutMs: Long = maxOf(defaultRpcTimeoutMs, maxWaitMs.toLong() + 1_000L),
    ): List<ReplicatedPartitionFetchResult>? {
        if (queries.isEmpty()) return emptyList()
        val byTopic = queries.groupBy { it.topicId }

        val reader = sendFlexibleRequest(
            host = host,
            port = port,
            lane = ChannelLane.REPLICATION,
            apiKey = ApiKey.FETCH,
            apiVersion = 14,
            timeoutMs = timeoutMs,
        ) {
            writeInt32(replicaId)
            writeInt32(maxWaitMs)
            writeInt32(minBytes)
            writeInt32(requestMaxBytes)
            writeInt8(0) // READ_UNCOMMITTED so follower replicates full physical log
            writeInt32(0) // session_id
            writeInt32(-1) // session_epoch
            writeCompactArray(byTopic.entries.toList()) { (topicId, parts) ->
                writeUuid(topicId)
                writeCompactArray(parts) { q ->
                    writeInt32(q.partitionIndex)
                    writeInt32(q.leaderEpoch)
                    writeInt64(q.fetchOffset)
                    writeInt32(-1) // last_fetched_epoch
                    writeInt64(q.logStartOffset)
                    writeInt32(q.partitionMaxBytes)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writeCompactArray(emptyList<Unit>()) {} // forgotten_topics_data
            writeCompactString("") // rack_id
            writeEmptyTagBuffer()
        } ?: return null

        reader.readInt32() // throttle_time_ms
        val topError = ErrorCode.fromCode(reader.readInt16()) ?: ErrorCode.UNKNOWN_SERVER_ERROR
        reader.readInt32() // session_id
        if (topError != ErrorCode.NONE) {
            return emptyList()
        }

        val results = ArrayList<ReplicatedPartitionFetchResult>(queries.size)
        val topics = reader.readCompactArray(minElementBytes = 18) {
            val topicId = readUuid()
            val parts = readCompactArray(minElementBytes = 32) {
                val partitionIndex = readInt32()
                val err = ErrorCode.fromCode(readInt16()) ?: ErrorCode.UNKNOWN_SERVER_ERROR
                val hw = readInt64()
                val lso = readInt64()
                val logStart = readInt64()
                readCompactNullableArray(minElementBytes = 17) {
                    readInt64() // producer_id
                    readInt64() // first_offset
                    skipTagBuffer()
                }
                readInt32() // preferred_read_replica
                val records = readCompactNullableBytes()
                skipTagBuffer()
                ReplicatedPartitionFetchResult(
                    topicId = topicId,
                    partitionIndex = partitionIndex,
                    errorCode = err,
                    highWatermark = hw,
                    lastStableOffset = lso,
                    logStartOffset = logStart,
                    recordsBytes = records,
                )
            }
            skipTagBuffer()
            parts
        }
        reader.skipTagBuffer()
        for (partList in topics) {
            results.addAll(partList)
        }
        return results
    }

    suspend fun sendFlexibleRequest(
        host: String,
        port: Int,
        lane: ChannelLane,
        apiKey: ApiKey,
        apiVersion: Short,
        timeoutMs: Long = defaultRpcTimeoutMs,
        encodeBody: BinaryWriter.() -> Unit,
    ): BinaryReader? {
        val interceptor = rpcInterceptor
        if (interceptor == null) {
            return executeFlexibleRequest(
                host = host,
                port = port,
                lane = lane,
                apiKey = apiKey,
                apiVersion = apiVersion,
                timeoutMs = timeoutMs,
                encodeBody = encodeBody,
            )
        }
        return interceptor.intercept(
            fromNodeId = localNodeId,
            toHost = host,
            toPort = port,
            lane = lane,
            apiKey = apiKey,
            apiVersion = apiVersion,
        ) {
            executeFlexibleRequest(
                host = host,
                port = port,
                lane = lane,
                apiKey = apiKey,
                apiVersion = apiVersion,
                timeoutMs = timeoutMs,
                encodeBody = encodeBody,
            )
        }
    }

    private suspend fun executeFlexibleRequest(
        host: String,
        port: Int,
        lane: ChannelLane,
        apiKey: ApiKey,
        apiVersion: Short,
        timeoutMs: Long = defaultRpcTimeoutMs,
        encodeBody: BinaryWriter.() -> Unit,
    ): BinaryReader? {
        if (closed.get()) return null
        val key = PeerChannelKey(host = host, port = port, lane = lane)
        val slot = slots.computeIfAbsent(key) { PeerSlot(maxInFlightPerConnection) }

        val correlation = CorrelationId(correlationCounter.getAndIncrement())
        val frameBytes = BinaryWriter().apply {
            writeSizePrefixed {
                RequestHeader(
                    apiKeyCode = apiKey.code,
                    apiVersion = apiVersion,
                    correlationId = correlation,
                    clientId = "koka-node-$localNodeId",
                ).writeV2(this)
                encodeBody()
            }
        }.toByteArray()

        var observedConn: MultiplexedPeerConnection? = null
        return try {
            withTimeout(timeoutMs) {
                slot.inFlightSemaphore.withPermit {
                    if (closed.get()) return@withPermit null
                    val conn = ensureMultiplexedConnection(slot, host, port)
                    observedConn = conn
                    val responseDeferred = CompletableDeferred<BinaryReader>()

                    conn.writeMutex.withLock {
                        if (closed.get() || conn.isClosed) {
                            throw IOException("Inter-broker connection to $host:$port is closed")
                        }
                        conn.pendingResponses[correlation.value] = responseDeferred
                        try {
                            withContext(ioDispatcher) {
                                conn.output.writeFully(frameBytes, 0, frameBytes.size)
                                conn.output.flush()
                            }
                        } catch (writeErr: Throwable) {
                            conn.pendingResponses.remove(correlation.value)
                            conn.failAndClose(writeErr)
                            slot.evictConnection(conn)
                            throw writeErr
                        }
                    }

                    responseDeferred.await()
                }
            }
        } catch (e: TimeoutCancellationException) {
            observedConn?.pendingResponses?.remove(correlation.value)
            currentCoroutineContext().ensureActive()
            logger.debug { "Inter-broker RPC ${apiKey.name} to $host:$port timed out after ${timeoutMs}ms: ${e.message}" }
            null
        } catch (e: CancellationException) {
            observedConn?.pendingResponses?.remove(correlation.value)
            throw e
        } catch (e: Exception) {
            observedConn?.pendingResponses?.remove(correlation.value)
            currentCoroutineContext().ensureActive()
            logger.debug { "Inter-broker RPC ${apiKey.name} to $host:$port failed: ${e.message}" }
            null
        }
    }

    suspend fun close() {
        if (closed.compareAndSet(false, true)) {
            val closeCause = IOException("InterBrokerRpcClient for node $localNodeId closed")
            val allSlots = slots.values.toList()
            slots.clear()
            for (slot in allSlots) {
                val activeConn = slot.clearAndDetach()
                activeConn?.failAndClose(closeCause)
            }
            clientSupervisor.cancelAndJoin()
            withContext(ioDispatcher) {
                runCatching { selectorManager.close() }
            }
        }
    }

    private suspend fun ensureMultiplexedConnection(
        slot: PeerSlot,
        host: String,
        port: Int,
    ): MultiplexedPeerConnection {
        slot.connection?.takeIf { !it.isClosed }?.let { return it }

        return slot.connectMutex.withLock {
            slot.connection?.takeIf { !it.isClosed }?.let { return@withLock it }
            if (closed.get() || !clientScope.isActive) {
                throw IOException("InterBrokerRpcClient is closed")
            }

            val socket = withContext(ioDispatcher) {
                aSocket(selectorManager).tcp().connect(host, port)
            }
            val conn = MultiplexedPeerConnection(
                socket = socket,
                input = socket.openReadChannel(),
                output = socket.openWriteChannel(autoFlush = false),
            )
            val readerJob = clientScope.launch(
                CoroutineName("koka-rpc-reader-$localNodeId->$host:$port-${slot.hashCode()}"),
            ) {
                runConnectionReaderLoop(slot = slot, conn = conn, host = host, port = port)
            }
            conn.readerJob = readerJob
            slot.connection = conn
            conn
        }
    }

    private suspend fun runConnectionReaderLoop(
        slot: PeerSlot,
        conn: MultiplexedPeerConnection,
        host: String,
        port: Int,
    ) {
        val sizePrefix = ByteArray(4)
        try {
            while (currentCoroutineContext().isActive && !conn.isClosed) {
                conn.input.readFully(sizePrefix, 0, 4)
                val messageSize = BinaryReader(sizePrefix).readInt32()
                if (messageSize < 4 || messageSize > maxResponseBytes) {
                    throw IllegalStateException(
                        "Invalid inter-broker RPC response size=$messageSize from $host:$port",
                    )
                }
                val payload = ByteArray(messageSize)
                conn.input.readFully(payload, 0, messageSize)

                val reader = BinaryReader(payload)
                val respHeader = ResponseHeader.readV1(reader)
                val pending = conn.pendingResponses.remove(respHeader.correlationId.value)
                pending?.complete(reader)
            }
        } catch (t: Throwable) {
            conn.failAndClose(t)
            slot.evictConnection(conn)
        } finally {
            conn.failAndClose(IOException("Inter-broker reader loop terminated for $host:$port"))
            slot.evictConnection(conn)
        }
    }

    private data class PeerChannelKey(
        val host: String,
        val port: Int,
        val lane: ChannelLane,
    )

    private class MultiplexedPeerConnection(
        val socket: Socket,
        val input: ByteReadChannel,
        val output: ByteWriteChannel,
    ) {
        val writeMutex = Mutex()
        val pendingResponses = ConcurrentHashMap<Int, CompletableDeferred<BinaryReader>>()
        private val closedFlag = AtomicBoolean(false)

        @Volatile
        var readerJob: Job? = null

        val isClosed: Boolean
            get() = closedFlag.get()

        fun failAndClose(cause: Throwable) {
            val firstClose = closedFlag.compareAndSet(false, true)
            val effectiveException = if (cause is CancellationException) {
                IOException("Inter-broker TCP connection closed", cause)
            } else {
                cause
            }
            if (pendingResponses.isNotEmpty()) {
                for (corrId in pendingResponses.keys.toList()) {
                    pendingResponses.remove(corrId)?.completeExceptionally(effectiveException)
                }
            }
            if (firstClose) {
                runCatching { input.cancel(effectiveException) }
                runCatching { output.cancel(effectiveException) }
                runCatching { socket.close() }
                readerJob?.cancel()
            }
        }
    }

    private class PeerSlot(maxInFlight: Int) {
        val connectMutex = Mutex()
        val inFlightSemaphore = Semaphore(maxInFlight)

        @Volatile
        var connection: MultiplexedPeerConnection? = null

        fun evictConnection(target: MultiplexedPeerConnection) {
            if (connection === target) {
                connection = null
            }
        }

        fun clearAndDetach(): MultiplexedPeerConnection? {
            val current = connection
            connection = null
            return current
        }
    }

    companion object {
        const val DEFAULT_RPC_TIMEOUT_MS: Long = 600L
        const val DEFAULT_MAX_RESPONSE_BYTES: Int = 64 * 1024 * 1024
        const val DEFAULT_REPLICA_FETCH_MAX_BYTES: Int = 1_048_576
        const val MAX_GROUPED_REPLICA_FETCH_BYTES: Int = 8 * 1_048_576
        const val DEFAULT_MAX_IN_FLIGHT_PER_CONNECTION: Int = 64
    }
}
