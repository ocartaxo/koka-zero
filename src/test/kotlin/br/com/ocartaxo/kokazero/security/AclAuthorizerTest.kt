package br.com.ocartaxo.kokazero.security

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class AclAuthorizerTest {

    @Test
    fun `enforces DENY precedence over ALLOW, wildcards, and super users`() {
        val authorizer = AclAuthorizer(
            rules = AclRule.parseList(
                "ALLOW:User:alice:TOPIC:*:WRITE," +
                    "DENY:User:alice:TOPIC:secret:WRITE," +
                    "ALLOW:User:reader:TOPIC:orders:READ," +
                    "ALLOW:User:ops:GROUP:cg-1:READ",
            ),
            superUsers = setOf(KafkaPrincipal.user("admin")),
            allowEveryoneIfNoAclFound = false,
        )

        val alice = KafkaPrincipal.user("alice")
        val reader = KafkaPrincipal.user("reader")
        val admin = KafkaPrincipal.user("admin")

        assertTrue(authorizer.isAuthorized(alice, ResourceAccessCheck(AclResourceType.TOPIC, "orders", AclOperation.WRITE)))
        assertFalse(authorizer.isAuthorized(alice, ResourceAccessCheck(AclResourceType.TOPIC, "secret", AclOperation.WRITE)))
        assertFalse(authorizer.isAuthorized(alice, ResourceAccessCheck(AclResourceType.TOPIC, "orders", AclOperation.READ)))

        assertTrue(authorizer.isAuthorized(reader, ResourceAccessCheck(AclResourceType.TOPIC, "orders", AclOperation.READ)))
        assertFalse(authorizer.isAuthorized(reader, ResourceAccessCheck(AclResourceType.TOPIC, "orders", AclOperation.WRITE)))

        // Super-user bypasses explicit DENY
        assertTrue(authorizer.isAuthorized(admin, ResourceAccessCheck(AclResourceType.TOPIC, "secret", AclOperation.WRITE)))
    }

    @Test
    fun `extracts topic and group resources from Produce and Heartbeat wire payloads`() {
        val authorizer = AclAuthorizer(
            rules = AclRule.parseList(
                "ALLOW:User:producer:TOPIC:allowed-topic:WRITE," +
                    "ALLOW:User:consumer:GROUP:allowed-group:READ",
            ),
            allowEveryoneIfNoAclFound = false,
        )

        val produceAllowedBody = BinaryWriter().apply {
            writeCompactNullableString(null) // transactional_id
            writeInt16(-1) // acks
            writeInt32(1000) // timeout_ms
            writeCompactArray(listOf("allowed-topic")) { name ->
                writeCompactString(name)
                writeCompactArray(listOf(0)) { p ->
                    writeInt32(p)
                    writeCompactNullableBytes(null)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writeEmptyTagBuffer()
        }.toByteArray()

        val produceDeniedBody = BinaryWriter().apply {
            writeCompactNullableString(null)
            writeInt16(-1)
            writeInt32(1000)
            writeCompactArray(listOf("forbidden-topic")) { name ->
                writeCompactString(name)
                writeCompactArray(listOf(0)) { p ->
                    writeInt32(p)
                    writeCompactNullableBytes(null)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writeEmptyTagBuffer()
        }.toByteArray()

        assertNull(
            authorizer.checkRequest(
                principal = KafkaPrincipal.user("producer"),
                apiKey = ApiKey.PRODUCE,
                apiVersion = 11,
                bodyBytes = produceAllowedBody,
            ),
        )
        val deniedProduce = assertNotNull(
            authorizer.checkRequest(
                principal = KafkaPrincipal.user("producer"),
                apiKey = ApiKey.PRODUCE,
                apiVersion = 11,
                bodyBytes = produceDeniedBody,
            ),
        )
        assertEquals(AclResourceType.TOPIC, deniedProduce.resourceType)
        assertEquals("forbidden-topic", deniedProduce.resourceName)

        val hbBody = BinaryWriter().apply {
            writeCompactString("other-group")
            writeInt32(1)
            writeCompactString("member-1")
            writeCompactNullableString(null)
            writeEmptyTagBuffer()
        }.toByteArray()
        val deniedGroup = assertNotNull(
            authorizer.checkRequest(
                principal = KafkaPrincipal.user("consumer"),
                apiKey = ApiKey.HEARTBEAT,
                apiVersion = 4,
                bodyBytes = hbBody,
            ),
        )
        assertEquals(AclResourceType.GROUP, deniedGroup.resourceType)
        assertEquals("other-group", deniedGroup.resourceName)
    }
}
