package br.com.ocartaxo.kokazero.security

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Clock
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.LongAdder

/**
 * Bounded LRU cache of verified SASL credential digests (anti-DoS against reconnect storms).
 *
 * Stores **only** keyed SHA-256 digests (`SHA-256(pepper || mechanism || username || '\0' || secret)`),
 * never plaintext passwords.
 */
class SaslAuthCache(
    val maxEntries: Int = DEFAULT_MAX_ENTRIES,
    val ttlMs: Long = DEFAULT_TTL_MS,
    private val clock: Clock = Clock.systemUTC(),
) {
    init {
        require(maxEntries >= 0) { "maxEntries must be >= 0, got: $maxEntries" }
        require(ttlMs >= 0L) { "ttlMs must be >= 0, got: $ttlMs" }
    }

    private val pepper: ByteArray = ScramSha256.generateSalt(32)
    private val lock = Any()
    private val lru = LinkedHashMap<ByteArrayKey, CacheEntry>(64, 0.75f, true)
    private val hitsCounter = LongAdder()
    private val missesCounter = LongAdder()
    private val evictionsCounter = LongAdder()

    fun lookup(mechanism: SaslMechanism, username: String, secret: ByteArray): Boolean {
        if (maxEntries == 0 || ttlMs == 0L) {
            missesCounter.increment()
            return false
        }
        val key = computeKey(mechanism, username, secret)
        val nowMs = clock.millis()
        synchronized(lock) {
            val entry = lru[key]
            if (entry == null) {
                missesCounter.increment()
                return false
            }
            if (entry.expiresAtMs <= nowMs) {
                lru.remove(key)
                missesCounter.increment()
                return false
            }
            hitsCounter.increment()
            return true
        }
    }

    fun recordVerified(mechanism: SaslMechanism, username: String, secret: ByteArray) {
        if (maxEntries == 0 || ttlMs == 0L) return
        val key = computeKey(mechanism, username, secret)
        val expiresAtMs = clock.millis() + ttlMs
        synchronized(lock) {
            lru[key] = CacheEntry(expiresAtMs = expiresAtMs)
            while (lru.size > maxEntries) {
                val eldest = lru.entries.iterator()
                if (eldest.hasNext()) {
                    eldest.next()
                    eldest.remove()
                    evictionsCounter.increment()
                }
            }
        }
    }

    fun invalidateAll() {
        synchronized(lock) {
            lru.clear()
        }
    }

    fun size(): Int = synchronized(lock) { lru.size }

    fun hits(): Long = hitsCounter.sum()

    fun misses(): Long = missesCounter.sum()

    fun evictions(): Long = evictionsCounter.sum()

    private fun computeKey(mechanism: SaslMechanism, username: String, secret: ByteArray): ByteArrayKey {
        val md = MessageDigest.getInstance("SHA-256")
        md.update(pepper)
        md.update(mechanism.wireName.toByteArray(StandardCharsets.UTF_8))
        md.update(0.toByte())
        md.update(username.toByteArray(StandardCharsets.UTF_8))
        md.update(0.toByte())
        md.update(secret)
        return ByteArrayKey(md.digest())
    }

    private data class CacheEntry(val expiresAtMs: Long)

    private class ByteArrayKey(val bytes: ByteArray) {
        private val hash: Int = bytes.contentHashCode()

        override fun equals(other: Any?): Boolean =
            this === other || (other is ByteArrayKey && MessageDigest.isEqual(bytes, other.bytes))

        override fun hashCode(): Int = hash
    }

    companion object {
        const val DEFAULT_MAX_ENTRIES: Int = 1_024
        const val DEFAULT_TTL_MS: Long = 300_000L // 5 minutes
    }
}

/**
 * Outcome of a `SASL/PLAIN` verification check.
 */
sealed interface PlainAuthResult {
    data class Success(val principal: KafkaPrincipal) : PlainAuthResult
    data class Failure(val reason: String) : PlainAuthResult
}

/**
 * User credential store supporting `SASL/PLAIN` and `SASL/SCRAM-SHA-256` without retaining raw passwords.
 */
class CredentialStore(
    users: Map<String, String> = emptyMap(),
    val scramIterations: Int = ScramSha256.DEFAULT_ITERATIONS,
    val authCache: SaslAuthCache = SaslAuthCache(),
) {
    private val plainDigests = ConcurrentHashMap<String, ByteArray>()
    private val scramCredentials = ConcurrentHashMap<String, ScramCredential>()

    init {
        for ((username, password) in users) {
            registerUser(username, password)
        }
    }

    fun registerUser(username: String, password: String) {
        require(username.isNotBlank()) { "Username must not be blank" }
        val passwordBytes = password.toByteArray(StandardCharsets.UTF_8)
        plainDigests[username] = ScramSha256.sha256(passwordBytes)
        scramCredentials[username] = ScramSha256.deriveCredential(
            password = password,
            iterations = scramIterations,
        )
    }

    fun getScramCredential(username: String): ScramCredential? = scramCredentials[username]

    fun userCount(): Int = plainDigests.size

    fun verifyPlain(authBytes: ByteArray): PlainAuthResult {
        // RFC 4616: [authzid] \0 authcid \0 passwd
        val firstNull = authBytes.indexOf(0.toByte())
        if (firstNull < 0) return PlainAuthResult.Failure("Malformed SASL/PLAIN token")
        val secondNull = authBytes.indexOf(0.toByte(), startIndex = firstNull + 1)
        if (secondNull < 0) return PlainAuthResult.Failure("Malformed SASL/PLAIN token")

        val username = String(authBytes, firstNull + 1, secondNull - firstNull - 1, StandardCharsets.UTF_8)
        val passwordBytes = authBytes.copyOfRange(secondNull + 1, authBytes.size)
        if (username.isEmpty()) {
            return PlainAuthResult.Failure("Empty SASL/PLAIN username")
        }

        if (authCache.lookup(SaslMechanism.PLAIN, username, passwordBytes)) {
            return PlainAuthResult.Success(KafkaPrincipal.user(username))
        }

        val expectedDigest = plainDigests[username]
            ?: return PlainAuthResult.Failure("Invalid credentials")
        val actualDigest = ScramSha256.sha256(passwordBytes)
        return if (MessageDigest.isEqual(expectedDigest, actualDigest)) {
            authCache.recordVerified(SaslMechanism.PLAIN, username, passwordBytes)
            PlainAuthResult.Success(KafkaPrincipal.user(username))
        } else {
            PlainAuthResult.Failure("Invalid credentials")
        }
    }

    private fun ByteArray.indexOf(target: Byte, startIndex: Int = 0): Int {
        for (i in startIndex until size) {
            if (this[i] == target) return i
        }
        return -1
    }

    companion object {
        /**
         * Parses `username=password,username2=password2` format from configuration.
         */
        fun parseUsers(raw: String): Map<String, String> {
            val trimmed = raw.trim()
            if (trimmed.isEmpty()) return emptyMap()
            val out = LinkedHashMap<String, String>()
            for (entry in trimmed.split(',', ';')) {
                val token = entry.trim()
                if (token.isEmpty()) continue
                val eqIdx = token.indexOf('=')
                require(eqIdx > 0 && eqIdx < token.lastIndex) {
                    "Invalid sasl.users entry '$token': expected 'username=password'"
                }
                val user = token.substring(0, eqIdx).trim()
                val pass = token.substring(eqIdx + 1)
                require(user.isNotEmpty()) { "Empty username in sasl.users entry '$token'" }
                out[user] = pass
            }
            return out
        }
    }
}
