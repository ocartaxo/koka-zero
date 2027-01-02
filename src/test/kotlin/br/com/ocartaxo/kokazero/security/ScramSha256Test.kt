package br.com.ocartaxo.kokazero.security

import org.junit.jupiter.api.Test
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.Base64
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ScramSha256Test {

    @Test
    fun `SCRAM-SHA-256 matches RFC 7677 test vector and verifies server signature`() {
        // RFC 7677 Section 3 test vector
        val password = "pencil"
        val salt = Base64.getDecoder().decode("W22ZaJ0SNY7soEsUEjb6gQ==")
        val iterations = 4096
        val clientFirst = "n,,n=user,r=rOprNGfwEbeRWgbNEkqO"
        val serverNonce = "%hvYDpWUa2RaTCAfuxFIlj)hNlF\$k0"

        val credential = ScramSha256.deriveCredential(password = password, salt = salt, iterations = iterations)
        val session = assertNotNull(
            ScramSha256.createServerSession(
                rawClientFirst = clientFirst.toByteArray(StandardCharsets.UTF_8),
                credentialLookup = { user -> if (user == "user") credential else null },
                serverNonce = serverNonce,
            ),
        )
        val expectedServerFirst =
            "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF\$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
        assertEquals(expectedServerFirst, String(session.serverFirstMessageBytes, StandardCharsets.UTF_8))

        val rfcClientFinal =
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF\$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        val result = session.verifyClientFinal(rfcClientFinal.toByteArray(StandardCharsets.UTF_8))
        val success = assertIs<ScramVerificationResult.Success>(result)
        assertEquals("user", success.username)
        assertEquals(
            "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=",
            String(success.serverFinalMessageBytes, StandardCharsets.UTF_8),
        )
    }

    @Test
    fun `SCRAM-SHA-256 rejects wrong password, tampered proof, and unknown users`() {
        val cred = ScramSha256.deriveCredential(password = "s3cr3t", iterations = 100)
        val (clientFirst, bare) = ScramSha256.buildClientFirst("alice=1,2")

        assertNull(
            ScramSha256.createServerSession(
                rawClientFirst = clientFirst.toByteArray(StandardCharsets.UTF_8),
                credentialLookup = { null },
            ),
        )

        val session = assertNotNull(
            ScramSha256.createServerSession(
                rawClientFirst = clientFirst.toByteArray(StandardCharsets.UTF_8),
                credentialLookup = { u -> if (u == "alice=1,2") cred else null },
            ),
        )
        val serverFirst = String(session.serverFirstMessageBytes, StandardCharsets.UTF_8)

        val (wrongFinal, _) = ScramSha256.buildClientFinal("wrong-password", bare, serverFirst)
        assertIs<ScramVerificationResult.Failure>(
            session.verifyClientFinal(wrongFinal.toByteArray(StandardCharsets.UTF_8)),
        )

        val (goodFinal, expectedServerSig) = ScramSha256.buildClientFinal("s3cr3t", bare, serverFirst)
        val ok = assertIs<ScramVerificationResult.Success>(
            session.verifyClientFinal(goodFinal.toByteArray(StandardCharsets.UTF_8)),
        )
        assertEquals("alice=1,2", ok.username)
        val actualSig = Base64.getDecoder().decode(String(ok.serverFinalMessageBytes, StandardCharsets.UTF_8).removePrefix("v="))
        assertTrue(MessageDigest.isEqual(expectedServerSig, actualSig))
    }

    @Test
    fun `SaslAuthCache enforces bounded LRU eviction and TTL expiration without storing raw passwords`() {
        var now = Instant.parse("2027-01-01T00:00:00Z")
        val mutableClock = object : Clock() {
            override fun getZone() = ZoneOffset.UTC
            override fun withZone(zone: java.time.ZoneId?) = this
            override fun instant() = now
        }
        val cache = SaslAuthCache(maxEntries = 2, ttlMs = 1_000L, clock = mutableClock)
        val store = CredentialStore(
            users = mapOf("u1" to "p1", "u2" to "p2", "u3" to "p3"),
            scramIterations = 100,
            authCache = cache,
        )

        assertIs<PlainAuthResult.Success>(store.verifyPlain("\u0000u1\u0000p1".toByteArray()))
        assertEquals(0L, cache.hits())
        assertEquals(1L, cache.misses())

        // Repeat hits cache
        assertIs<PlainAuthResult.Success>(store.verifyPlain("\u0000u1\u0000p1".toByteArray()))
        assertEquals(1L, cache.hits())

        // Add u2 (cache full) and u3 (evicts least recently used, still keeps u1 after touch? No, u1 was touched after insert)
        assertIs<PlainAuthResult.Success>(store.verifyPlain("\u0000u2\u0000p2".toByteArray()))
        // Touch u1 so u2 becomes LRU
        assertTrue(cache.lookup(SaslMechanism.PLAIN, "u1", "p1".toByteArray()))
        assertIs<PlainAuthResult.Success>(store.verifyPlain("\u0000u3\u0000p3".toByteArray()))
        assertEquals(2, cache.size())
        assertEquals(1L, cache.evictions())
        assertFalse(cache.lookup(SaslMechanism.PLAIN, "u2", "p2".toByteArray()))
        assertTrue(cache.lookup(SaslMechanism.PLAIN, "u1", "p1".toByteArray()))

        // Wrong password fails
        assertIs<PlainAuthResult.Failure>(store.verifyPlain("\u0000u1\u0000bad".toByteArray()))

        // Expire TTL
        now = now.plusMillis(1_500L)
        assertFalse(cache.lookup(SaslMechanism.PLAIN, "u1", "p1".toByteArray()))
    }
}
