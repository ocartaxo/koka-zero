package br.com.ocartaxo.kokazero.broker

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.observability.MetricsReporter
import br.com.ocartaxo.kokazero.protocol.ProtocolDecodeException
import br.com.ocartaxo.kokazero.security.ConnectionSecurityContext
import br.com.ocartaxo.kokazero.security.FramedByteTransport
import br.com.ocartaxo.kokazero.security.PlainChannelTransport
import br.com.ocartaxo.kokazero.security.TlsChannelTransport
import br.com.ocartaxo.kokazero.security.TlsSettings
import br.com.ocartaxo.kokazero.security.TlsSupport
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.selector.SelectorManager
import io.ktor.network.sockets.InetSocketAddress
import io.ktor.network.sockets.ServerSocket
import io.ktor.network.sockets.Socket
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.cancel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.readInt
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.io.IOException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLException

private val logger = KotlinLogging.logger {}

/**
 * Asynchronous, structured-concurrency TCP broker server built on `ktor-network` and Coroutines.
 *
 * Preserves **strict per-connection FIFO** request execution (`read frame -> route -> write -> flush`) while
 * hardening the TCP edge against Slowloris and resource-exhaustion attacks via:
 * - Bounded connection admission ([BrokerConfig.maxConnections]) with immediate socket rejection.
 * - Global in-flight request byte budget ([BrokerConfig.queuedMaxRequestBytes]).
 * - Distinct idle timeout ([BrokerConfig.connectionsMaxIdleMs]) between frames and non-resetting frame
 *   completion timeout ([BrokerConfig.requestFrameTimeoutMs]) across prefix + budget + payload read.
 */
class KafkaServer(
    private val config: BrokerConfig,
    private val router: RequestRouter,
    parentJob: Job? = null,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val metrics: BrokerMetrics = BrokerMetrics(),
    private val sslContext: SSLContext? = null,
    private val tlsSettings: TlsSettings? = null,
) {
    private val serverSupervisor = SupervisorJob(parentJob)
    private val serverScope = CoroutineScope(
        serverSupervisor + ioDispatcher + CoroutineName("koka-tcp-server-${config.brokerId}"),
    )

    private val started = AtomicBoolean(false)
    private val stopped = AtomicBoolean(false)
    private val connectionIdSequence = AtomicLong(0)
    private val connectionPermits = Semaphore(config.maxConnections)
    private val requestByteBudget = RequestByteBudget(config.queuedMaxRequestBytes)

    @Volatile
    private var selectorManager: SelectorManager? = null

    @Volatile
    private var serverSocket: ServerSocket? = null

    @Volatile
    private var acceptJob: Job? = null

    @Volatile
    private var metricsReporterJob: Job? = null

    val boundPort: Int
        get() {
            val socket = checkNotNull(serverSocket) { "KafkaServer has not been started yet" }
            val address = socket.localAddress as? InetSocketAddress
                ?: error("Unexpected socket address type: ${socket.localAddress}")
            return address.port
        }

    val isRunning: Boolean
        get() = started.get() && !stopped.get() && serverSupervisor.isActive

    internal fun inFlightRequestBytes(): Long = requestByteBudget.usedBytes()

    suspend fun start() {
        check(started.compareAndSet(false, true)) { "KafkaServer is already started" }

        val selector = ActorSelectorManager(ioDispatcher)
        try {
            val boundSocket = aSocket(selector).tcp().bind(InetSocketAddress(config.host, config.port))
            selectorManager = selector
            serverSocket = boundSocket

            acceptJob = serverScope.launch(CoroutineName("koka-accept-loop-${config.brokerId}")) {
                runAcceptLoop(boundSocket)
            }

            if (config.metricsReportIntervalMs > 0L) {
                metricsReporterJob = MetricsReporter(
                    brokerId = config.brokerId,
                    metrics = metrics,
                    intervalMs = config.metricsReportIntervalMs,
                ).launchIn(serverScope)
            }

            logger.info {
                "KafkaServer listening on ${config.host}:$boundPort " +
                    "(brokerId=${config.brokerId}, maxRequestBytes=${config.maxRequestBytes}, " +
                    "maxConnections=${config.maxConnections}, queuedMaxRequestBytes=${config.queuedMaxRequestBytes}, " +
                    "connectionsMaxIdleMs=${config.connectionsMaxIdleMs}, " +
                    "requestFrameTimeoutMs=${config.requestFrameTimeoutMs})"
            }
        } catch (t: Throwable) {
            withContext(NonCancellable) {
                runCatching { serverSocket?.close() }
                runCatching { selector.close() }
                serverSupervisor.cancel()
            }
            throw t
        }
    }

    suspend fun stop() {
        if (!started.get() || !stopped.compareAndSet(false, true)) return

        withContext(NonCancellable) {
            logger.info { "Stopping KafkaServer (brokerId=${config.brokerId})..." }
            runCatching { serverSocket?.close() }
            metricsReporterJob?.cancel()
            acceptJob?.cancel()
            serverSupervisor.cancelAndJoin()
            runCatching { selectorManager?.close() }
            logger.info { "KafkaServer stopped cleanly (brokerId=${config.brokerId})" }
        }
    }

    private suspend fun runAcceptLoop(boundSocket: ServerSocket) {
        while (currentCoroutineContext().isActive) {
            val clientSocket = try {
                boundSocket.accept()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                if (!currentCoroutineContext().isActive || stopped.get()) {
                    break
                }
                logger.warn(e) { "Transient error accepting TCP client connection" }
                continue
            }

            if (!connectionPermits.tryAcquire()) {
                metrics.recordRejectedConnection()
                logger.warn {
                    "Rejected TCP connection from ${runCatching { clientSocket.remoteAddress }.getOrNull()}: " +
                        "max.connections=${config.maxConnections} reached"
                }
                runCatching { clientSocket.close() }
                continue
            }

            val connId = connectionIdSequence.incrementAndGet()
            val permitReleased = AtomicBoolean(false)
            val job = serverScope.launch(CoroutineName("koka-conn-$connId")) {
                handleClient(connId, clientSocket, permitReleased)
            }
            job.invokeOnCompletion {
                if (permitReleased.compareAndSet(false, true)) {
                    runCatching { clientSocket.close() }
                    connectionPermits.release()
                }
            }
        }
    }

    private suspend fun handleClient(
        connId: Long,
        clientSocket: Socket,
        permitReleased: AtomicBoolean,
    ) {
        val remote = runCatching { clientSocket.remoteAddress.toString() }.getOrDefault("unknown")
        val input = clientSocket.openReadChannel()
        val output = clientSocket.openWriteChannel(autoFlush = false)
        metrics.onConnectionOpened()
        var reservedBytes = 0L
        var transport: FramedByteTransport? = null

        try {
            logger.debug { "Connection #$connId accepted from $remote" }

            transport = if (sslContext != null) {
                val effectiveTls = tlsSettings ?: config.toTlsSettings()
                val engine = TlsSupport.createServerEngine(sslContext, effectiveTls)
                val tlsTransport = withTimeoutOrNull(config.requestFrameTimeoutMs) {
                    TlsChannelTransport.acceptServer(
                        engine = engine,
                        input = input,
                        output = output,
                        taskDispatcher = ioDispatcher,
                    )
                }
                if (tlsTransport == null) {
                    metrics.recordSlowlorisTimeout()
                    logger.warn {
                        "Connection #$connId ($remote) closed due to TLS handshake timeout " +
                            "(${config.requestFrameTimeoutMs} ms)"
                    }
                    return
                }
                tlsTransport
            } else {
                PlainChannelTransport(input = input, output = output)
            }

            val securityContext = ConnectionSecurityContext(
                saslEnabled = config.securityProtocol.usesSasl,
                tlsPrincipal = transport.tlsPrincipal,
                remoteAddress = remote,
            )

            while (currentCoroutineContext().isActive) {
                val hasContent = withTimeoutOrNull(config.connectionsMaxIdleMs) {
                    transport.awaitContent(1)
                }
                if (hasContent == null) {
                    metrics.recordIdleConnectionClosure()
                    logger.debug {
                        "Connection #$connId ($remote) closed due to idle timeout (${config.connectionsMaxIdleMs} ms)"
                    }
                    break
                }
                if (!hasContent) {
                    input.closedCause?.let { throw it }
                    break
                }

                val frameReadStartNanos = System.nanoTime()
                val messageSize = withTimeoutOrNull(config.requestFrameTimeoutMs) {
                    transport.readInt()
                }
                if (messageSize == null) {
                    metrics.recordSlowlorisTimeout()
                    logger.warn {
                        "Connection #$connId ($remote) closed immediately due to Slowloris header timeout " +
                            "(${config.requestFrameTimeoutMs} ms)"
                    }
                    break
                }
                metrics.recordBytesRead(FRAME_LENGTH_PREFIX_BYTES)

                if (messageSize < MIN_REQUEST_FRAME_BYTES || messageSize > config.maxRequestBytes) {
                    throw InvalidFrameSizeException(
                        "Connection #$connId ($remote) sent invalid message_size=$messageSize " +
                            "(allowed: $MIN_REQUEST_FRAME_BYTES..${config.maxRequestBytes})",
                    )
                }

                val prefixElapsedMs = (System.nanoTime() - frameReadStartNanos) / 1_000_000L
                val sizeLong = messageSize.toLong()
                requestByteBudget.acquire(sizeLong)
                reservedBytes = sizeLong

                val remainingPayloadTimeoutMs = (config.requestFrameTimeoutMs - prefixElapsedMs).coerceAtLeast(1L)
                val framePayload = withTimeoutOrNull(remainingPayloadTimeoutMs) {
                    val payload = ByteArray(messageSize)
                    transport.readFully(payload, 0, messageSize)
                    metrics.recordBytesRead(messageSize)
                    payload
                }

                if (framePayload == null) {
                    metrics.recordSlowlorisTimeout()
                    logger.warn {
                        "Connection #$connId ($remote) closed immediately due to Slowloris frame timeout " +
                            "(${config.requestFrameTimeoutMs} ms)"
                    }
                    break
                }

                try {
                    val framedResponse = router.route(framePayload, securityContext)
                    transport.writeFully(framedResponse, 0, framedResponse.size)
                    transport.flush()
                    metrics.recordBytesWritten(framedResponse.size)
                } finally {
                    if (reservedBytes > 0L) {
                        requestByteBudget.release(reservedBytes)
                        reservedBytes = 0L
                    }
                }
            }

            logger.debug { "Connection #$connId ($remote) closed cleanly" }
        } catch (e: CancellationException) {
            throw e
        } catch (e: InvalidFrameSizeException) {
            metrics.recordProtocolError()
            logger.warn { e.message }
        } catch (e: ProtocolDecodeException) {
            metrics.recordProtocolError()
            logger.warn { "Connection #$connId ($remote) sent malformed protocol payload: ${e.message}" }
        } catch (e: SSLException) {
            metrics.recordProtocolError()
            logger.warn { "Connection #$connId ($remote) TLS failure: ${e.message}" }
        } catch (e: java.io.EOFException) {
            logger.debug { "Connection #$connId ($remote) disconnected mid-frame: ${e.message}" }
        } catch (e: kotlinx.io.EOFException) {
            logger.debug { "Connection #$connId ($remote) disconnected mid-frame: ${e.message}" }
        } catch (e: IOException) {
            logger.debug { "Connection #$connId ($remote) I/O closed: ${e.message}" }
        } catch (e: Exception) {
            metrics.recordProtocolError()
            logger.error(e) { "Unexpected failure on connection #$connId ($remote)" }
        } finally {
            withContext(NonCancellable) {
                if (reservedBytes > 0L) {
                    requestByteBudget.release(reservedBytes)
                    reservedBytes = 0L
                }
                metrics.onConnectionClosed()
                runCatching { transport?.close(null) }
                runCatching { input.cancel(null) }
                runCatching { output.cancel(null) }
                runCatching { clientSocket.close() }
                if (permitReleased.compareAndSet(false, true)) {
                    connectionPermits.release()
                }
            }
        }
    }

    private class RequestByteBudget(private val maxBytes: Long) {
        private val lock = Any()
        private val waiters = ArrayDeque<ByteWaiter>()
        private var inFlightBytes: Long = 0L

        private class ByteWaiter(
            val bytes: Long,
            val signal: CompletableDeferred<Unit> = CompletableDeferred(),
            var granted: Boolean = false,
        )

        fun usedBytes(): Long = synchronized(lock) { inFlightBytes }

        suspend fun acquire(bytes: Long) {
            require(bytes in 0L..maxBytes) {
                "Requested budget $bytes exceeds queued.max.request.bytes=$maxBytes"
            }
            if (bytes == 0L) return

            val waiter: ByteWaiter? = synchronized(lock) {
                if (waiters.isEmpty() && inFlightBytes + bytes <= maxBytes) {
                    inFlightBytes += bytes
                    null
                } else {
                    ByteWaiter(bytes).also { waiters.addLast(it) }
                }
            }
            if (waiter == null) return

            try {
                waiter.signal.await()
            } catch (e: CancellationException) {
                synchronized(lock) {
                    waiters.remove(waiter)
                    if (waiter.granted) {
                        inFlightBytes -= waiter.bytes
                    }
                    grantWaitersLocked()
                }
                throw e
            }
        }

        fun release(bytes: Long) {
            if (bytes <= 0L) return
            synchronized(lock) {
                inFlightBytes = (inFlightBytes - bytes).coerceAtLeast(0L)
                grantWaitersLocked()
            }
        }

        private fun grantWaitersLocked() {
            while (waiters.isNotEmpty()) {
                val head = waiters.first()
                if (inFlightBytes + head.bytes > maxBytes) break
                waiters.removeFirst()
                inFlightBytes += head.bytes
                head.granted = true
                if (!head.signal.complete(Unit)) {
                    inFlightBytes -= head.bytes
                    head.granted = false
                }
            }
        }
    }

    private class InvalidFrameSizeException(message: String) : RuntimeException(message)

    companion object {
        /**
         * Minimum valid Kafka RequestHeader v1 size in bytes:
         * `api_key (2) + api_version (2) + correlation_id (4) + null client_id (-1 -> 2) = 10`.
         */
        const val MIN_REQUEST_FRAME_BYTES: Int = 10
        private const val FRAME_LENGTH_PREFIX_BYTES: Int = 4
    }
}
