package br.com.ocartaxo.kokazero.raft

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.sockets.Socket
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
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
 * Asynchronous `ktor-network` inter-broker RPC client multiplexing persistent TCP channels
 * with separate control-plane (`CONTROL`) and data-plane (`REPLICATION`) lanes per peer to
 * prevent follower `Fetch` long-polling from head-of-line blocking KRaft heartbeats.
 */
class InterBrokerRpcClient(
    private val localNodeId: Int,
    private val maxResponseBytes: Int = DEFAULT_MAX_RESPONSE_BYTES,
    private val defaultRpcTimeoutMs: Long = DEFAULT_RPC_TIMEOUT_MS,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
) {
    enum class ChannelLane {
        CONTROL,
        REPLICATION,
    }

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
            apiVersion = 0,
            timeoutMs = timeoutMs,
        ) {
            request.writeTo(this)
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
        requestMaxBytes: Int = DEFAULT_REPLICA_FETCH_MAX_BYTES,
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
        if (closed.get()) return null
        val key = PeerChannelKey(host = host, port = port, lane = lane)
        val slot = slots.computeIfAbsent(key) { PeerSlot() }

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

        return slot.mutex.withLock {
            if (closed.get()) return@withLock null
            try {
                withTimeout(timeoutMs) {
                    withContext(ioDispatcher) {
                        val activeConn = slot.connection ?: openPeerConnection(host, port).also {
                            slot.connection = it
                        }
                        activeConn.output.writeFully(frameBytes, 0, frameBytes.size)
                        activeConn.output.flush()

                        val sizePrefix = ByteArray(4)
                        activeConn.input.readFully(sizePrefix, 0, 4)
                        val messageSize = BinaryReader(sizePrefix).readInt32()
                        if (messageSize < 4 || messageSize > maxResponseBytes) {
                            throw IllegalStateException(
                                "Invalid inter-broker RPC response size=$messageSize from $host:$port",
                            )
                        }
                        val payload = ByteArray(messageSize)
                        activeConn.input.readFully(payload, 0, messageSize)

                        val reader = BinaryReader(payload)
                        val respHeader = ResponseHeader.readV1(reader)
                        if (respHeader.correlationId != correlation) {
                            throw IllegalStateException(
                                "Correlation mismatch from $host:$port: expected=${correlation.value}, actual=${respHeader.correlationId.value}",
                            )
                        }
                        reader
                    }
                }
            } catch (e: TimeoutCancellationException) {
                currentCoroutineContext().ensureActive()
                slot.closeConnectionQuietly()
                logger.debug { "Inter-broker RPC ${apiKey.name} to $host:$port timed out after ${timeoutMs}ms: ${e.message}" }
                null
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                slot.closeConnectionQuietly()
                logger.debug { "Inter-broker RPC ${apiKey.name} to $host:$port failed: ${e.message}" }
                null
            }
        }
    }

    suspend fun close() {
        if (closed.compareAndSet(false, true)) {
            val allSlots = slots.values.toList()
            slots.clear()
            for (slot in allSlots) {
                slot.mutex.withLock {
                    slot.closeConnectionQuietly()
                }
            }
            withContext(ioDispatcher) {
                runCatching { selectorManager.close() }
            }
        }
    }

    private suspend fun openPeerConnection(host: String, port: Int): OpenPeerConnection {
        val socket = aSocket(selectorManager).tcp().connect(host, port)
        return OpenPeerConnection(
            socket = socket,
            input = socket.openReadChannel(),
            output = socket.openWriteChannel(autoFlush = false),
        )
    }

    private data class PeerChannelKey(
        val host: String,
        val port: Int,
        val lane: ChannelLane,
    )

    private class OpenPeerConnection(
        val socket: Socket,
        val input: ByteReadChannel,
        val output: ByteWriteChannel,
    )

    private class PeerSlot {
        val mutex = Mutex()
        var connection: OpenPeerConnection? = null

        fun closeConnectionQuietly() {
            val conn = connection
            connection = null
            if (conn != null) {
                runCatching { conn.socket.close() }
            }
        }
    }

    companion object {
        const val DEFAULT_RPC_TIMEOUT_MS: Long = 600L
        const val DEFAULT_MAX_RESPONSE_BYTES: Int = 64 * 1024 * 1024
        const val DEFAULT_REPLICA_FETCH_MAX_BYTES: Int = 1_048_576
    }
}
