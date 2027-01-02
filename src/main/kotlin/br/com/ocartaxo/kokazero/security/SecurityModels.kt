package br.com.ocartaxo.kokazero.security

import java.nio.file.Path

/**
 * Supported listener transport and authentication protocol modes.
 */
enum class SecurityProtocol(val configValue: String) {
    PLAINTEXT("PLAINTEXT"),
    SSL("SSL"),
    SASL_PLAINTEXT("SASL_PLAINTEXT"),
    SASL_SSL("SASL_SSL"),
    ;

    val usesTls: Boolean
        get() = this == SSL || this == SASL_SSL

    val usesSasl: Boolean
        get() = this == SASL_PLAINTEXT || this == SASL_SSL

    companion object {
        fun parse(raw: String): SecurityProtocol = when (raw.trim().uppercase()) {
            "PLAINTEXT" -> PLAINTEXT
            "SSL" -> SSL
            "SASL_PLAINTEXT" -> SASL_PLAINTEXT
            "SASL_SSL" -> SASL_SSL
            else -> throw IllegalArgumentException(
                "Property 'security.protocol' must be PLAINTEXT, SSL, SASL_PLAINTEXT, or SASL_SSL, got: '$raw'",
            )
        }
    }
}

/**
 * Supported SASL authentication mechanisms.
 */
enum class SaslMechanism(val wireName: String) {
    PLAIN("PLAIN"),
    SCRAM_SHA_256("SCRAM-SHA-256"),
    ;

    companion object {
        fun parse(raw: String): SaslMechanism = when (raw.trim().uppercase()) {
            "PLAIN" -> PLAIN
            "SCRAM-SHA-256", "SCRAM_SHA_256" -> SCRAM_SHA_256
            else -> throw IllegalArgumentException(
                "Unsupported SASL mechanism '$raw' (supported: PLAIN, SCRAM-SHA-256)",
            )
        }

        fun fromWireNameOrNull(raw: String): SaslMechanism? = when (raw.trim().uppercase()) {
            "PLAIN" -> PLAIN
            "SCRAM-SHA-256" -> SCRAM_SHA_256
            else -> null
        }

        fun parseList(raw: String): List<SaslMechanism> {
            val trimmed = raw.trim()
            if (trimmed.isEmpty()) return emptyList()
            return trimmed.split(',')
                .map { it.trim() }
                .filter { it.isNotEmpty() }
                .map(::parse)
                .distinct()
        }
    }
}

/**
 * mTLS client authentication mode for TLS-enabled listeners.
 */
enum class SslClientAuth(val configValue: String) {
    NONE("none"),
    REQUESTED("requested"),
    REQUIRED("required"),
    ;

    companion object {
        fun parse(raw: String): SslClientAuth = when (raw.trim().lowercase()) {
            "none" -> NONE
            "requested" -> REQUESTED
            "required" -> REQUIRED
            else -> throw IllegalArgumentException(
                "Property 'ssl.client.auth' must be 'none', 'requested', or 'required', got: '$raw'",
            )
        }
    }
}

/**
 * Authenticated identity attached to a TCP connection.
 */
data class KafkaPrincipal(
    val type: String,
    val name: String,
) {
    init {
        require(type.isNotBlank()) { "Principal type must not be blank" }
        require(name.isNotBlank()) { "Principal name must not be blank" }
    }

    override fun toString(): String = "$type:$name"

    companion object {
        const val USER_TYPE: String = "User"
        val ANONYMOUS: KafkaPrincipal = KafkaPrincipal(type = USER_TYPE, name = "ANONYMOUS")
        val WILDCARD: KafkaPrincipal = KafkaPrincipal(type = USER_TYPE, name = "*")

        fun user(name: String): KafkaPrincipal = KafkaPrincipal(type = USER_TYPE, name = name)

        fun parse(raw: String): KafkaPrincipal {
            val trimmed = raw.trim()
            val idx = trimmed.indexOf(':')
            if (idx <= 0 || idx >= trimmed.lastIndex) {
                return user(trimmed)
            }
            return KafkaPrincipal(
                type = trimmed.substring(0, idx).trim(),
                name = trimmed.substring(idx + 1).trim(),
            )
        }
    }
}

enum class AclResourceType {
    TOPIC,
    GROUP,
    CLUSTER,
    TRANSACTIONAL_ID,
    ;

    companion object {
        fun parse(raw: String): AclResourceType = when (raw.trim().uppercase()) {
            "TOPIC" -> TOPIC
            "GROUP" -> GROUP
            "CLUSTER" -> CLUSTER
            "TRANSACTIONAL_ID", "TRANSACTIONALID" -> TRANSACTIONAL_ID
            else -> throw IllegalArgumentException("Unknown ACL resource type: '$raw'")
        }
    }
}

enum class AclOperation {
    READ,
    WRITE,
    CREATE,
    DESCRIBE,
    CLUSTER_ACTION,
    ALL,
    ;

    companion object {
        fun parse(raw: String): AclOperation = when (raw.trim().uppercase()) {
            "READ" -> READ
            "WRITE" -> WRITE
            "CREATE" -> CREATE
            "DESCRIBE" -> DESCRIBE
            "CLUSTER_ACTION", "CLUSTERACTION" -> CLUSTER_ACTION
            "ALL" -> ALL
            else -> throw IllegalArgumentException("Unknown ACL operation: '$raw'")
        }
    }
}

enum class AclPermission {
    ALLOW,
    DENY,
    ;

    companion object {
        fun parse(raw: String): AclPermission = when (raw.trim().uppercase()) {
            "ALLOW" -> ALLOW
            "DENY" -> DENY
            else -> throw IllegalArgumentException("Unknown ACL permission: '$raw' (expected ALLOW or DENY)")
        }
    }
}

/**
 * Single ACL rule matching `<ALLOW|DENY>:<principal>:<RESOURCE_TYPE>:<resourceName>:<OPERATION>`.
 */
data class AclRule(
    val permission: AclPermission,
    val principal: KafkaPrincipal,
    val resourceType: AclResourceType,
    val resourceName: String,
    val operation: AclOperation,
) {
    init {
        require(resourceName.isNotBlank()) { "ACL resourceName must not be blank" }
    }

    fun matches(
        requestPrincipal: KafkaPrincipal,
        targetType: AclResourceType,
        targetName: String,
        targetOperation: AclOperation,
    ): Boolean {
        val principalMatches = principal == KafkaPrincipal.WILDCARD ||
            (principal.type == requestPrincipal.type && principal.name == requestPrincipal.name)
        if (!principalMatches) return false
        if (resourceType != targetType) return false
        val resourceMatches = resourceName == "*" || resourceName == targetName
        if (!resourceMatches) return false
        return operation == AclOperation.ALL || operation == targetOperation
    }

    companion object {
        /**
         * Parses a rule in format `<ALLOW|DENY>:<principalType>:<principalName>:<RESOURCE_TYPE>:<resourceName>:<OPERATION>`
         * or shorthand `<ALLOW|DENY>:<username>:<RESOURCE_TYPE>:<resourceName>:<OPERATION>`.
         */
        fun parse(raw: String): AclRule {
            val tokens = raw.trim().split(':').map { it.trim() }
            return when (tokens.size) {
                6 -> AclRule(
                    permission = AclPermission.parse(tokens[0]),
                    principal = KafkaPrincipal(type = tokens[1], name = tokens[2]),
                    resourceType = AclResourceType.parse(tokens[3]),
                    resourceName = tokens[4],
                    operation = AclOperation.parse(tokens[5]),
                )
                5 -> AclRule(
                    permission = AclPermission.parse(tokens[0]),
                    principal = KafkaPrincipal.user(tokens[1]),
                    resourceType = AclResourceType.parse(tokens[2]),
                    resourceName = tokens[3],
                    operation = AclOperation.parse(tokens[4]),
                )
                else -> throw IllegalArgumentException(
                    "Invalid ACL rule '$raw': expected '<ALLOW|DENY>:<type>:<name>:<RESOURCE>:<resourceName>:<OPERATION>'",
                )
            }
        }

        fun parseList(raw: String): List<AclRule> {
            val trimmed = raw.trim()
            if (trimmed.isEmpty()) return emptyList()
            return trimmed.split(',', ';')
                .map { it.trim() }
                .filter { it.isNotEmpty() }
                .map(::parse)
        }
    }
}

/**
 * TLS keystore/truststore configuration shared by server and inter-broker client transports.
 */
data class TlsSettings(
    val keyStorePath: Path? = null,
    val keyStorePassword: String? = null,
    val keyPassword: String? = null,
    val keyStoreType: String = "PKCS12",
    val trustStorePath: Path? = null,
    val trustStorePassword: String? = null,
    val trustStoreType: String = "PKCS12",
    val clientAuth: SslClientAuth = SslClientAuth.NONE,
    val enabledProtocols: List<String> = listOf("TLSv1.3", "TLSv1.2"),
)

/**
 * Mutable per-connection authentication context owned exclusively by a single FIFO connection coroutine.
 */
class ConnectionSecurityContext(
    val saslEnabled: Boolean,
    val tlsPrincipal: KafkaPrincipal? = null,
    initialPrincipal: KafkaPrincipal = tlsPrincipal ?: KafkaPrincipal.ANONYMOUS,
    val remoteAddress: String = "unknown",
) {
    @Volatile
    var principal: KafkaPrincipal = initialPrincipal

    @Volatile
    var selectedMechanism: SaslMechanism? = null

    @Volatile
    var saslAuthenticated: Boolean = !saslEnabled

    @Volatile
    var scramSession: ScramServerSession? = null

    fun markAuthenticated(authenticatedPrincipal: KafkaPrincipal) {
        principal = authenticatedPrincipal
        saslAuthenticated = true
        scramSession = null
    }

    fun resetSaslSession() {
        scramSession = null
    }

    companion object {
        fun anonymousPlaintext(): ConnectionSecurityContext =
            ConnectionSecurityContext(saslEnabled = false)
    }
}
