package br.com.ocartaxo.kokazero.security

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.SecretKeyFactory
import javax.crypto.spec.PBEKeySpec
import javax.crypto.spec.SecretKeySpec

/**
 * Precomputed SCRAM-SHA-256 credential material (RFC 5802 / RFC 7677).
 * Never retains the user's raw password.
 */
data class ScramCredential(
    val salt: ByteArray,
    val iterations: Int,
    val storedKey: ByteArray,
    val serverKey: ByteArray,
) {
    init {
        require(salt.isNotEmpty()) { "SCRAM salt must not be empty" }
        require(iterations >= ScramSha256.MIN_ITERATIONS) {
            "SCRAM iterations must be >= ${ScramSha256.MIN_ITERATIONS}, got: $iterations"
        }
        require(storedKey.size == ScramSha256.DIGEST_BYTES) { "storedKey must be 32 bytes" }
        require(serverKey.size == ScramSha256.DIGEST_BYTES) { "serverKey must be 32 bytes" }
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is ScramCredential) return false
        return iterations == other.iterations &&
            salt.contentEquals(other.salt) &&
            storedKey.contentEquals(other.storedKey) &&
            serverKey.contentEquals(other.serverKey)
    }

    override fun hashCode(): Int {
        var result = salt.contentHashCode()
        result = 31 * result + iterations
        result = 31 * result + storedKey.contentHashCode()
        result = 31 * result + serverKey.contentHashCode()
        return result
    }
}

data class ScramClientFirst(
    val gs2Header: String,
    val clientFirstBare: String,
    val username: String,
    val clientNonce: String,
)

data class ScramClientFinal(
    val channelBindingBase64: String,
    val combinedNonce: String,
    val clientProof: ByteArray,
    val clientFinalWithoutProof: String,
) {
    override fun equals(other: Any?): Boolean =
        this === other || (
            other is ScramClientFinal &&
                channelBindingBase64 == other.channelBindingBase64 &&
                combinedNonce == other.combinedNonce &&
                clientProof.contentEquals(other.clientProof) &&
                clientFinalWithoutProof == other.clientFinalWithoutProof
            )

    override fun hashCode(): Int {
        var result = channelBindingBase64.hashCode()
        result = 31 * result + combinedNonce.hashCode()
        result = 31 * result + clientProof.contentHashCode()
        result = 31 * result + clientFinalWithoutProof.hashCode()
        return result
    }
}

/**
 * Result of verifying a SCRAM-SHA-256 `client-final-message`.
 */
sealed interface ScramVerificationResult {
    data class Success(
        val username: String,
        val serverFinalMessageBytes: ByteArray,
    ) : ScramVerificationResult

    data class Failure(
        val message: String,
    ) : ScramVerificationResult
}

/**
 * Stateful per-connection SCRAM-SHA-256 server handshake session.
 */
class ScramServerSession(
    val username: String,
    private val clientFirstBare: String,
    private val serverFirstMessage: String,
    private val expectedCombinedNonce: String,
    private val expectedGs2Base64: String,
    private val credential: ScramCredential,
) {
    val serverFirstMessageBytes: ByteArray
        get() = serverFirstMessage.toByteArray(StandardCharsets.UTF_8)

    fun verifyClientFinal(rawClientFinal: ByteArray): ScramVerificationResult {
        val text = String(rawClientFinal, StandardCharsets.UTF_8)
        val parsed = ScramSha256.parseClientFinal(text)
            ?: return ScramVerificationResult.Failure("Malformed SCRAM client-final-message")

        if (parsed.channelBindingBase64 != expectedGs2Base64) {
            return ScramVerificationResult.Failure("SCRAM channel binding mismatch")
        }
        if (parsed.combinedNonce != expectedCombinedNonce) {
            return ScramVerificationResult.Failure("SCRAM nonce mismatch")
        }
        if (parsed.clientProof.size != ScramSha256.DIGEST_BYTES) {
            return ScramVerificationResult.Failure("Invalid SCRAM client proof length")
        }

        val authMessage = "$clientFirstBare,$serverFirstMessage,${parsed.clientFinalWithoutProof}"
            .toByteArray(StandardCharsets.UTF_8)

        val clientSignature = ScramSha256.hmacSha256(credential.storedKey, authMessage)
        val recoveredClientKey = ByteArray(ScramSha256.DIGEST_BYTES)
        for (i in recoveredClientKey.indices) {
            recoveredClientKey[i] = (parsed.clientProof[i].toInt() xor clientSignature[i].toInt()).toByte()
        }
        val computedStoredKey = ScramSha256.sha256(recoveredClientKey)
        if (!MessageDigest.isEqual(computedStoredKey, credential.storedKey)) {
            return ScramVerificationResult.Failure("Invalid SCRAM client proof")
        }

        val serverSignature = ScramSha256.hmacSha256(credential.serverKey, authMessage)
        val serverFinal = "v=${Base64.getEncoder().encodeToString(serverSignature)}"
        return ScramVerificationResult.Success(
            username = username,
            serverFinalMessageBytes = serverFinal.toByteArray(StandardCharsets.UTF_8),
        )
    }
}

/**
 * Pure JDK (`java.base`) implementation of SCRAM-SHA-256 (RFC 5802 / RFC 7677) using
 * `javax.crypto.Mac`, `javax.crypto.SecretKeyFactory`, and `java.security.MessageDigest`.
 */
object ScramSha256 {
    const val DIGEST_BYTES: Int = 32
    const val DEFAULT_ITERATIONS: Int = 4_096
    const val MIN_ITERATIONS: Int = 1 // Allow lower iteration counts only in explicit tests
    private const val HMAC_ALGORITHM = "HmacSHA256"
    private const val PBKDF2_ALGORITHM = "PBKDF2WithHmacSHA256"
    private const val SALT_BYTES = 24
    private const val NONCE_BYTES = 24
    private val secureRandom = SecureRandom()

    fun generateSalt(bytes: Int = SALT_BYTES): ByteArray =
        ByteArray(bytes).also { secureRandom.nextBytes(it) }

    fun generateNonce(bytes: Int = NONCE_BYTES): String {
        val raw = ByteArray(bytes)
        secureRandom.nextBytes(raw)
        return Base64.getEncoder().withoutPadding().encodeToString(raw)
    }

    fun deriveCredential(
        password: String,
        salt: ByteArray = generateSalt(),
        iterations: Int = DEFAULT_ITERATIONS,
    ): ScramCredential {
        val saltedPassword = hi(password.toCharArray(), salt, iterations)
        val clientKey = hmacSha256(saltedPassword, "Client Key".toByteArray(StandardCharsets.UTF_8))
        val storedKey = sha256(clientKey)
        val serverKey = hmacSha256(saltedPassword, "Server Key".toByteArray(StandardCharsets.UTF_8))
        saltedPassword.fill(0)
        clientKey.fill(0)
        return ScramCredential(
            salt = salt.copyOf(),
            iterations = iterations,
            storedKey = storedKey,
            serverKey = serverKey,
        )
    }

    fun createServerSession(
        rawClientFirst: ByteArray,
        credentialLookup: (String) -> ScramCredential?,
        serverNonce: String = generateNonce(),
    ): ScramServerSession? {
        val text = String(rawClientFirst, StandardCharsets.UTF_8)
        val parsed = parseClientFirst(text) ?: return null
        val credential = credentialLookup(parsed.username) ?: return null
        val combinedNonce = parsed.clientNonce + serverNonce
        val saltBase64 = Base64.getEncoder().encodeToString(credential.salt)
        val serverFirst = "r=$combinedNonce,s=$saltBase64,i=${credential.iterations}"
        val gs2Base64 = Base64.getEncoder().encodeToString(parsed.gs2Header.toByteArray(StandardCharsets.UTF_8))
        return ScramServerSession(
            username = parsed.username,
            clientFirstBare = parsed.clientFirstBare,
            serverFirstMessage = serverFirst,
            expectedCombinedNonce = combinedNonce,
            expectedGs2Base64 = gs2Base64,
            credential = credential,
        )
    }

    fun parseClientFirst(message: String): ScramClientFirst? {
        val firstComma = message.indexOf(',')
        if (firstComma < 0) return null
        val secondComma = message.indexOf(',', firstComma + 1)
        if (secondComma < 0) return null

        val gs2Header = message.substring(0, secondComma + 1)
        val gs2Flag = gs2Header.substringBefore(',')
        if (gs2Flag != "n" && gs2Flag != "y") {
            // Channel binding flags other than n/y are unsupported over raw SASL
            return null
        }

        val clientFirstBare = message.substring(secondComma + 1)
        val attrs = parseAttributes(clientFirstBare) ?: return null
        val rawUsername = attrs["n"] ?: return null
        val clientNonce = attrs["r"] ?: return null
        if (clientNonce.isEmpty()) return null
        val username = unescapeSaslName(rawUsername)
        if (username.isEmpty()) return null

        return ScramClientFirst(
            gs2Header = gs2Header,
            clientFirstBare = clientFirstBare,
            username = username,
            clientNonce = clientNonce,
        )
    }

    fun parseClientFinal(message: String): ScramClientFinal? {
        val proofMarker = ",p="
        val proofIdx = message.lastIndexOf(proofMarker)
        if (proofIdx <= 0) return null

        val clientFinalWithoutProof = message.substring(0, proofIdx)
        val proofBase64 = message.substring(proofIdx + proofMarker.length)
        val proofBytes = runCatching { Base64.getDecoder().decode(proofBase64) }.getOrNull() ?: return null

        val attrs = parseAttributes(clientFinalWithoutProof) ?: return null
        val cb = attrs["c"] ?: return null
        val combinedNonce = attrs["r"] ?: return null
        if (combinedNonce.isEmpty()) return null

        return ScramClientFinal(
            channelBindingBase64 = cb,
            combinedNonce = combinedNonce,
            clientProof = proofBytes,
            clientFinalWithoutProof = clientFinalWithoutProof,
        )
    }

    fun escapeSaslName(name: String): String =
        name.replace("=", "=3D").replace(",", "=2C")

    fun unescapeSaslName(escaped: String): String {
        val sb = StringBuilder(escaped.length)
        var i = 0
        while (i < escaped.length) {
            val ch = escaped[i]
            if (ch == '=') {
                if (i + 2 >= escaped.length) return ""
                val code = escaped.substring(i + 1, i + 3)
                when (code) {
                    "2C" -> sb.append(',')
                    "3D" -> sb.append('=')
                    else -> return ""
                }
                i += 3
            } else {
                sb.append(ch)
                i += 1
            }
        }
        return sb.toString()
    }

    fun hi(password: CharArray, salt: ByteArray, iterations: Int): ByteArray {
        val spec = PBEKeySpec(password, salt, iterations, DIGEST_BYTES * 8)
        return try {
            SecretKeyFactory.getInstance(PBKDF2_ALGORITHM).generateSecret(spec).encoded
        } finally {
            spec.clearPassword()
        }
    }

    fun hmacSha256(key: ByteArray, data: ByteArray): ByteArray {
        val mac = Mac.getInstance(HMAC_ALGORITHM)
        mac.init(SecretKeySpec(key, HMAC_ALGORITHM))
        return mac.doFinal(data)
    }

    fun sha256(data: ByteArray): ByteArray =
        MessageDigest.getInstance("SHA-256").digest(data)

    /**
     * Generates a client-first-message for inter-broker or test SCRAM-SHA-256 clients.
     */
    fun buildClientFirst(username: String, clientNonce: String = generateNonce()): Pair<String, String> {
        val bare = "n=${escapeSaslName(username)},r=$clientNonce"
        return "n,,$bare" to bare
    }

    /**
     * Generates a client-final-message and expected server signature from a server-first-message.
     */
    fun buildClientFinal(
        password: String,
        clientFirstBare: String,
        serverFirstMessage: String,
    ): Pair<String, ByteArray> {
        val attrs = parseAttributes(serverFirstMessage)
            ?: throw IllegalArgumentException("Malformed SCRAM server-first-message")
        val combinedNonce = attrs["r"] ?: throw IllegalArgumentException("Missing 'r' in server-first-message")
        val salt = Base64.getDecoder().decode(
            attrs["s"] ?: throw IllegalArgumentException("Missing 's' in server-first-message"),
        )
        val iterations = (attrs["i"] ?: throw IllegalArgumentException("Missing 'i' in server-first-message")).toInt()

        val saltedPassword = hi(password.toCharArray(), salt, iterations)
        val clientKey = hmacSha256(saltedPassword, "Client Key".toByteArray(StandardCharsets.UTF_8))
        val storedKey = sha256(clientKey)
        val serverKey = hmacSha256(saltedPassword, "Server Key".toByteArray(StandardCharsets.UTF_8))
        saltedPassword.fill(0)

        val gs2Base64 = Base64.getEncoder().encodeToString("n,,".toByteArray(StandardCharsets.UTF_8))
        val withoutProof = "c=$gs2Base64,r=$combinedNonce"
        val authMessage = "$clientFirstBare,$serverFirstMessage,$withoutProof".toByteArray(StandardCharsets.UTF_8)
        val clientSignature = hmacSha256(storedKey, authMessage)
        val clientProof = ByteArray(DIGEST_BYTES)
        for (i in clientProof.indices) {
            clientProof[i] = (clientKey[i].toInt() xor clientSignature[i].toInt()).toByte()
        }
        clientKey.fill(0)
        val expectedServerSig = hmacSha256(serverKey, authMessage)
        val clientFinal = "$withoutProof,p=${Base64.getEncoder().encodeToString(clientProof)}"
        return clientFinal to expectedServerSig
    }

    private fun parseAttributes(input: String): Map<String, String>? {
        if (input.isEmpty()) return null
        val out = LinkedHashMap<String, String>()
        for (part in input.split(',')) {
            val eqIdx = part.indexOf('=')
            if (eqIdx <= 0) return null
            val key = part.substring(0, eqIdx)
            val value = part.substring(eqIdx + 1)
            out[key] = value
        }
        return out
    }
}
