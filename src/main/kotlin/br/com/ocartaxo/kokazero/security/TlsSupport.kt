package br.com.ocartaxo.kokazero.security

import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.readAvailable
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import java.io.EOFException
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.security.KeyStore
import java.security.SecureRandom
import javax.net.ssl.KeyManagerFactory
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLEngine
import javax.net.ssl.SSLEngineResult
import javax.net.ssl.SSLPeerUnverifiedException
import javax.net.ssl.TrustManagerFactory
import javax.security.auth.x500.X500Principal

/**
 * Pure JDK (`java.base`) SSL/TLS context builder and non-blocking coroutine [SSLEngine] transport
 * wrapping `ktor-network` channels for both server-side (`KafkaServer`) and client-side
 * (`InterBrokerRpcClient`) TLS 1.2/1.3 & optional mTLS.
 */
object TlsSupport {

    fun buildSslContext(settings: TlsSettings): SSLContext {
        val keyManagers = settings.keyStorePath?.let { ksPath ->
            val ks = loadKeyStore(ksPath, settings.keyStoreType, settings.keyStorePassword)
            val kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm())
            kmf.init(ks, (settings.keyPassword ?: settings.keyStorePassword ?: "").toCharArray())
            kmf.keyManagers
        }

        val trustManagers = settings.trustStorePath?.let { tsPath ->
            val ts = loadKeyStore(tsPath, settings.trustStoreType, settings.trustStorePassword)
            val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
            tmf.init(ts)
            tmf.trustManagers
        }

        return SSLContext.getInstance("TLS").apply {
            init(keyManagers, trustManagers, SecureRandom())
        }
    }

    fun createServerEngine(sslContext: SSLContext, settings: TlsSettings): SSLEngine =
        sslContext.createSSLEngine().apply {
            useClientMode = false
            val supported = supportedProtocols.toSet()
            val selected = settings.enabledProtocols.filter { it in supported }.toTypedArray()
            if (selected.isNotEmpty()) {
                enabledProtocols = selected
            }
            when (settings.clientAuth) {
                SslClientAuth.NONE -> {
                    needClientAuth = false
                    wantClientAuth = false
                }
                SslClientAuth.REQUESTED -> {
                    needClientAuth = false
                    wantClientAuth = true
                }
                SslClientAuth.REQUIRED -> {
                    needClientAuth = true
                }
            }
        }

    fun createClientEngine(
        sslContext: SSLContext,
        host: String,
        port: Int,
        settings: TlsSettings,
    ): SSLEngine =
        sslContext.createSSLEngine(host, port).apply {
            useClientMode = true
            val supported = supportedProtocols.toSet()
            val selected = settings.enabledProtocols.filter { it in supported }.toTypedArray()
            if (selected.isNotEmpty()) {
                enabledProtocols = selected
            }
        }

    private fun loadKeyStore(path: Path, type: String, password: String?): KeyStore {
        val normalized = path.toAbsolutePath().normalize()
        require(Files.exists(normalized) && Files.isRegularFile(normalized)) {
            "TLS keystore/truststore file not found: $normalized"
        }
        val ks = KeyStore.getInstance(type)
        Files.newInputStream(normalized).use { input ->
            ks.load(input, password?.toCharArray())
        }
        return ks
    }

    fun extractPeerPrincipal(engine: SSLEngine): KafkaPrincipal? = try {
        val principal = engine.session.peerPrincipal
        if (principal is X500Principal) {
            KafkaPrincipal.user(principal.name)
        } else if (principal != null && principal.name.isNotBlank()) {
            KafkaPrincipal.user(principal.name)
        } else {
            null
        }
    } catch (_: SSLPeerUnverifiedException) {
        null
    }
}

/**
 * Abstract byte-stream pair allowing `KafkaServer` and `InterBrokerRpcClient` to run identical
 * framing logic over plain TCP or TLS-encrypted [TlsChannelTransport].
 */
interface FramedByteTransport {
    val tlsPrincipal: KafkaPrincipal?
        get() = null

    suspend fun readFully(dest: ByteArray, offset: Int = 0, length: Int = dest.size)
    suspend fun readInt(): Int
    suspend fun awaitContent(min: Int = 1): Boolean
    suspend fun writeFully(src: ByteArray, offset: Int = 0, length: Int = src.size)
    suspend fun flush()
    fun close(cause: Throwable? = null)
}

/**
 * Plain (unencrypted) adapter over Ktor's `ByteReadChannel` / `ByteWriteChannel`.
 */
class PlainChannelTransport(
    private val input: ByteReadChannel,
    private val output: ByteWriteChannel,
) : FramedByteTransport {
    private val intBuf = ByteArray(4)

    override suspend fun readFully(dest: ByteArray, offset: Int, length: Int) {
        if (length == 0) return
        var pos = offset
        val end = offset + length
        while (pos < end) {
            val n = input.readAvailable(dest, pos, end - pos)
            if (n < 0) {
                input.closedCause?.let { throw it }
                throw EOFException("Unexpected EOF after reading ${pos - offset} of $length bytes")
            }
            if (n == 0) {
                if (!input.awaitContent(1)) {
                    input.closedCause?.let { throw it }
                    throw EOFException("Unexpected EOF after reading ${pos - offset} of $length bytes")
                }
            } else {
                pos += n
            }
        }
    }

    override suspend fun readInt(): Int {
        readFully(intBuf, 0, 4)
        return ((intBuf[0].toInt() and 0xFF) shl 24) or
            ((intBuf[1].toInt() and 0xFF) shl 16) or
            ((intBuf[2].toInt() and 0xFF) shl 8) or
            (intBuf[3].toInt() and 0xFF)
    }

    override suspend fun awaitContent(min: Int): Boolean = input.awaitContent(min)

    override suspend fun writeFully(src: ByteArray, offset: Int, length: Int) {
        output.writeFully(src, offset, length)
    }

    override suspend fun flush() {
        output.flush()
    }

    override fun close(cause: Throwable?) {
        runCatching { input.cancel(cause) }
        runCatching { output.cancel(cause) }
    }
}

/**
 * Suspending coroutine adapter wrapping a JDK [SSLEngine] over Ktor's `ByteReadChannel` / `ByteWriteChannel`.
 */
class TlsChannelTransport private constructor(
    private val engine: SSLEngine,
    private val input: ByteReadChannel,
    private val output: ByteWriteChannel,
    private val taskDispatcher: CoroutineDispatcher,
) : FramedByteTransport {

    private var netIn: ByteBuffer = ByteBuffer.allocate(maxOf(engine.session.packetBufferSize, 16_384))
    private var netOut: ByteBuffer = ByteBuffer.allocate(maxOf(engine.session.packetBufferSize, 16_384))
    private var appIn: ByteBuffer = ByteBuffer.allocate(maxOf(engine.session.applicationBufferSize, 16_384))
    private val emptyApp = ByteBuffer.allocate(0)
    private val intBuf = ByteArray(4)
    private val writeMutex = Mutex()

    init {
        appIn.flip() // start empty in read mode
    }

    override var tlsPrincipal: KafkaPrincipal? = null
        private set

    private suspend fun handshake() {
        engine.beginHandshake()
        var hsStatus = engine.handshakeStatus
        while (hsStatus != SSLEngineResult.HandshakeStatus.FINISHED &&
            hsStatus != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING
        ) {
            when (hsStatus) {
                SSLEngineResult.HandshakeStatus.NEED_WRAP -> {
                    writeMutex.withLock {
                        netOut.clear()
                        val res = engine.wrap(emptyApp, netOut)
                        when (res.status) {
                            SSLEngineResult.Status.OK -> {
                                flushNetOut()
                                hsStatus = res.handshakeStatus
                            }
                            SSLEngineResult.Status.BUFFER_OVERFLOW -> {
                                netOut = grow(netOut, engine.session.packetBufferSize)
                            }
                            SSLEngineResult.Status.CLOSED -> throw IOException("TLS handshake closed during wrap")
                            SSLEngineResult.Status.BUFFER_UNDERFLOW -> hsStatus = engine.handshakeStatus
                        }
                    }
                }
                SSLEngineResult.HandshakeStatus.NEED_UNWRAP,
                SSLEngineResult.HandshakeStatus.NEED_UNWRAP_AGAIN,
                -> {
                    appIn.compact()
                    netIn.flip()
                    val res = try {
                        engine.unwrap(netIn, appIn)
                    } finally {
                        netIn.compact()
                        appIn.flip()
                    }
                    when (res.status) {
                        SSLEngineResult.Status.OK -> {
                            hsStatus = res.handshakeStatus
                        }
                        SSLEngineResult.Status.BUFFER_UNDERFLOW -> {
                            netIn = ensureCapacity(netIn, engine.session.packetBufferSize)
                            if (!appIn.hasRemaining()) {
                                readMoreEncrypted()
                            }
                            hsStatus = engine.handshakeStatus
                        }
                        SSLEngineResult.Status.BUFFER_OVERFLOW -> {
                            appIn.compact()
                            appIn = grow(appIn, engine.session.applicationBufferSize)
                            appIn.flip()
                            hsStatus = engine.handshakeStatus
                        }
                        SSLEngineResult.Status.CLOSED -> throw EOFException("TLS peer closed during handshake")
                    }
                }
                SSLEngineResult.HandshakeStatus.NEED_TASK -> {
                    runDelegatedTasks()
                    hsStatus = engine.handshakeStatus
                }
                else -> break
            }
        }
        tlsPrincipal = TlsSupport.extractPeerPrincipal(engine)
    }

    override suspend fun awaitContent(min: Int): Boolean {
        if (appIn.remaining() >= min) return true
        return try {
            while (appIn.remaining() < min) {
                if (!unwrapNextRecord()) return appIn.remaining() >= min
            }
            true
        } catch (_: EOFException) {
            appIn.remaining() >= min
        }
    }

    override suspend fun readFully(dest: ByteArray, offset: Int, length: Int) {
        if (length == 0) return
        var pos = offset
        val end = offset + length
        while (pos < end) {
            val available = appIn.remaining()
            if (available > 0) {
                val toCopy = minOf(available, end - pos)
                appIn.get(dest, pos, toCopy)
                pos += toCopy
                continue
            }
            if (!unwrapNextRecord()) {
                throw EOFException("Unexpected TLS EOF after reading ${pos - offset} of $length bytes")
            }
        }
    }

    override suspend fun readInt(): Int {
        readFully(intBuf, 0, 4)
        return ((intBuf[0].toInt() and 0xFF) shl 24) or
            ((intBuf[1].toInt() and 0xFF) shl 16) or
            ((intBuf[2].toInt() and 0xFF) shl 8) or
            (intBuf[3].toInt() and 0xFF)
    }

    override suspend fun writeFully(src: ByteArray, offset: Int, length: Int) {
        if (length == 0) return
        val buf = ByteBuffer.wrap(src, offset, length)
        writeMutex.withLock {
            while (buf.hasRemaining()) {
                netOut.clear()
                val res = engine.wrap(buf, netOut)
                when (res.status) {
                    SSLEngineResult.Status.OK -> {
                        if (res.handshakeStatus == SSLEngineResult.HandshakeStatus.NEED_TASK) {
                            runDelegatedTasks()
                        }
                        flushNetOut()
                    }
                    SSLEngineResult.Status.BUFFER_OVERFLOW -> {
                        netOut = grow(netOut, engine.session.packetBufferSize)
                    }
                    SSLEngineResult.Status.CLOSED -> throw IOException("TLS connection is closed")
                    SSLEngineResult.Status.BUFFER_UNDERFLOW -> Unit
                }
            }
        }
    }

    override suspend fun flush() {
        writeMutex.withLock {
            output.flush()
        }
    }

    override fun close(cause: Throwable?) {
        runCatching { engine.closeOutbound() }
        runCatching { input.cancel(cause) }
        runCatching { output.cancel(cause) }
    }

    private suspend fun unwrapNextRecord(): Boolean {
        while (true) {
            appIn.compact()
            netIn.flip()
            val res = try {
                engine.unwrap(netIn, appIn)
            } finally {
                netIn.compact()
                appIn.flip()
            }
            when (res.status) {
                SSLEngineResult.Status.OK -> {
                    if (res.handshakeStatus == SSLEngineResult.HandshakeStatus.NEED_TASK) {
                        runDelegatedTasks()
                    } else if (res.handshakeStatus == SSLEngineResult.HandshakeStatus.NEED_WRAP) {
                        // TLS 1.3 post-handshake messages (e.g., KeyUpdate / NewSessionTicket ack)
                        writeMutex.withLock {
                            netOut.clear()
                            val wrapRes = engine.wrap(emptyApp, netOut)
                            if (wrapRes.status == SSLEngineResult.Status.OK) {
                                flushNetOut()
                            } else if (wrapRes.status == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                                netOut = grow(netOut, engine.session.packetBufferSize)
                                netOut.clear()
                                val retryRes = engine.wrap(emptyApp, netOut)
                                if (retryRes.status == SSLEngineResult.Status.OK) {
                                    flushNetOut()
                                }
                            }
                        }
                    }
                    if (appIn.hasRemaining()) return true
                }
                SSLEngineResult.Status.BUFFER_UNDERFLOW -> {
                    netIn = ensureCapacity(netIn, engine.session.packetBufferSize)
                    if (!tryReadMoreEncrypted()) {
                        return false
                    }
                }
                SSLEngineResult.Status.BUFFER_OVERFLOW -> {
                    appIn.compact()
                    appIn = grow(appIn, engine.session.applicationBufferSize)
                    appIn.flip()
                }
                SSLEngineResult.Status.CLOSED -> return false
            }
        }
    }

    private suspend fun readMoreEncrypted() {
        if (!tryReadMoreEncrypted()) {
            throw EOFException("Unexpected EOF on underlying TLS socket")
        }
    }

    private suspend fun tryReadMoreEncrypted(): Boolean {
        val temp = ByteArray(minOf(netIn.remaining(), 16_384).coerceAtLeast(1))
        val read = input.readAvailable(temp, 0, temp.size)
        if (read < 0) {
            return false
        }
        if (read == 0) {
            if (!input.awaitContent(1)) return false
            val readAgain = input.readAvailable(temp, 0, temp.size)
            if (readAgain <= 0) return false
            netIn.put(temp, 0, readAgain)
            return true
        }
        netIn.put(temp, 0, read)
        return true
    }

    private suspend fun flushNetOut() {
        netOut.flip()
        if (netOut.hasRemaining()) {
            val bytes = ByteArray(netOut.remaining())
            netOut.get(bytes)
            output.writeFully(bytes, 0, bytes.size)
            output.flush()
        }
        netOut.clear()
    }

    private suspend fun runDelegatedTasks() {
        withContext(taskDispatcher) {
            while (true) {
                val task = engine.delegatedTask ?: break
                task.run()
            }
        }
    }

    private fun grow(buf: ByteBuffer, targetCapacity: Int): ByteBuffer {
        val newCap = maxOf(buf.capacity() * 2, targetCapacity)
        val grown = ByteBuffer.allocate(newCap)
        buf.flip()
        grown.put(buf)
        return grown
    }

    private fun ensureCapacity(buf: ByteBuffer, minCap: Int): ByteBuffer {
        if (buf.capacity() >= minCap && buf.remaining() > 0) return buf
        val newCap = maxOf(buf.capacity() * 2, minCap)
        val grown = ByteBuffer.allocate(newCap)
        buf.flip()
        grown.put(buf)
        return grown
    }

    companion object {
        suspend fun acceptServer(
            engine: SSLEngine,
            input: ByteReadChannel,
            output: ByteWriteChannel,
            taskDispatcher: CoroutineDispatcher,
        ): TlsChannelTransport = TlsChannelTransport(engine, input, output, taskDispatcher).also {
            it.handshake()
        }

        suspend fun connectClient(
            engine: SSLEngine,
            input: ByteReadChannel,
            output: ByteWriteChannel,
            taskDispatcher: CoroutineDispatcher,
        ): TlsChannelTransport = TlsChannelTransport(engine, input, output, taskDispatcher).also {
            it.handshake()
        }
    }
}
