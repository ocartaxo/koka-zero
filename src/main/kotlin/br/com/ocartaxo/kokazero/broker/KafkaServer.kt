package br.com.ocartaxo.kokazero.broker

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.observability.MetricsReporter
import br.com.ocartaxo.kokazero.protocol.ProtocolDecodeException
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
import kotlinx.coroutines.withContext
import java.io.IOException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

private val logger = KotlinLogging.logger {}

/**
 * Asynchronous, structured-concurrency TCP broker server built on `ktor-network` and Coroutines.
 *
 * Uses a [SupervisorJob] so an error or malformed payload on one client connection never cancels
 * sibling client connections or the accept loop.
 */
class KafkaServer(
    private val config: BrokerConfig,
    private val router: RequestRouter,
    parentJob: Job? = null,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val metrics: BrokerMetrics = BrokerMetrics(),
) {
    private val serverSupervisor = SupervisorJob(parentJob)
    private val serverScope = CoroutineScope(
        serverSupervisor + ioDispatcher + CoroutineName("koka-tcp-server-${config.brokerId}"),
    )

    private val started = AtomicBoolean(false)
    private val stopped = AtomicBoolean(false)
    private val connectionIdSequence = AtomicLong(0)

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
                    "(brokerId=${config.brokerId}, maxRequestBytes=${config.maxRequestBytes})"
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

            val connId = connectionIdSequence.incrementAndGet()
            serverScope.launch(CoroutineName("koka-conn-$connId")) {
                handleClient(connId, clientSocket)
            }
        }
    }

    private suspend fun handleClient(connId: Long, clientSocket: Socket) {
        val remote = runCatching { clientSocket.remoteAddress.toString() }.getOrDefault("unknown")
        val input = clientSocket.openReadChannel()
        val output = clientSocket.openWriteChannel(autoFlush = false)
        metrics.onConnectionOpened()

        try {
            logger.debug { "Connection #$connId accepted from $remote" }

            while (currentCoroutineContext().isActive) {
                if (!input.awaitContent(1)) {
                    input.closedCause?.let { throw it }
                    break
                }

                val messageSize = input.readInt()
                metrics.recordBytesRead(FRAME_LENGTH_PREFIX_BYTES)

                if (messageSize < MIN_REQUEST_FRAME_BYTES || messageSize > config.maxRequestBytes) {
                    throw InvalidFrameSizeException(
                        "Connection #$connId ($remote) sent invalid message_size=$messageSize " +
                            "(allowed: $MIN_REQUEST_FRAME_BYTES..${config.maxRequestBytes})",
                    )
                }

                val framePayload = ByteArray(messageSize)
                input.readFully(framePayload, 0, messageSize)
                metrics.recordBytesRead(messageSize)

                val framedResponse = router.route(framePayload)
                output.writeFully(framedResponse, 0, framedResponse.size)
                output.flush()
                metrics.recordBytesWritten(framedResponse.size)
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
        } catch (e: kotlinx.io.EOFException) {
            logger.debug { "Connection #$connId ($remote) disconnected mid-frame: ${e.message}" }
        } catch (e: IOException) {
            logger.debug { "Connection #$connId ($remote) I/O closed: ${e.message}" }
        } catch (e: Exception) {
            metrics.recordProtocolError()
            logger.error(e) { "Unexpected failure on connection #$connId ($remote)" }
        } finally {
            withContext(NonCancellable) {
                metrics.onConnectionClosed()
                runCatching { input.cancel(null) }
                runCatching { output.flushAndClose() }
                runCatching { clientSocket.close() }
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
