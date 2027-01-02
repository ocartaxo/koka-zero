package br.com.ocartaxo.kokazero.security

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import java.util.UUID

/**
 * Single resource permission check extracted from an incoming Kafka request.
 */
data class ResourceAccessCheck(
    val resourceType: AclResourceType,
    val resourceName: String,
    val operation: AclOperation,
)

/**
 * Centralized ACL authorizer implementing Kafka-compatible ALLOW/DENY precedence:
 * 1. Super-users bypass ACL checks.
 * 2. Any matching `DENY` rule rejects immediately.
 * 3. Any matching `ALLOW` rule grants access.
 * 4. Otherwise, access is granted iff [allowEveryoneIfNoAclFound] is `true`.
 */
class AclAuthorizer(
    private val rules: List<AclRule> = emptyList(),
    private val superUsers: Set<KafkaPrincipal> = emptySet(),
    val allowEveryoneIfNoAclFound: Boolean = true,
) {
    fun hasRestrictions(): Boolean = rules.isNotEmpty() || !allowEveryoneIfNoAclFound

    fun isAuthorized(principal: KafkaPrincipal, check: ResourceAccessCheck): Boolean {
        if (principal in superUsers) return true
        if (rules.isEmpty()) return allowEveryoneIfNoAclFound

        var explicitlyAllowed = false
        for (rule in rules) {
            if (rule.matches(principal, check.resourceType, check.resourceName, check.operation)) {
                if (rule.permission == AclPermission.DENY) {
                    return false
                }
                explicitlyAllowed = true
            }
        }
        return explicitlyAllowed || allowEveryoneIfNoAclFound
    }

    fun checkRequest(
        principal: KafkaPrincipal,
        apiKey: ApiKey,
        apiVersion: Short,
        bodyBytes: ByteArray,
        clusterMetadata: ClusterMetadata? = null,
    ): ResourceAccessCheck? {
        if (!hasRestrictions() || principal in superUsers) return null
        val checks = extractAccessChecks(apiKey, apiVersion, bodyBytes, clusterMetadata)
        for (check in checks) {
            if (!isAuthorized(principal, check)) {
                return check
            }
        }
        return null
    }

    fun errorCodeFor(resourceType: AclResourceType): ErrorCode = when (resourceType) {
        AclResourceType.TOPIC -> ErrorCode.TOPIC_AUTHORIZATION_FAILED
        AclResourceType.GROUP -> ErrorCode.GROUP_AUTHORIZATION_FAILED
        AclResourceType.CLUSTER -> ErrorCode.CLUSTER_AUTHORIZATION_FAILED
        AclResourceType.TRANSACTIONAL_ID -> ErrorCode.TRANSACTIONAL_ID_AUTHORIZATION_FAILED
    }

    internal fun extractAccessChecks(
        apiKey: ApiKey,
        apiVersion: Short,
        bodyBytes: ByteArray,
        clusterMetadata: ClusterMetadata? = null,
    ): List<ResourceAccessCheck> = runCatching {
        val reader = BinaryReader(bodyBytes)
        when (apiKey) {
            ApiKey.API_VERSIONS,
            ApiKey.SASL_HANDSHAKE,
            ApiKey.SASL_AUTHENTICATE,
            -> emptyList()

            ApiKey.PRODUCE -> buildList {
                val txnId = reader.readCompactNullableString()
                if (!txnId.isNullOrEmpty()) {
                    add(ResourceAccessCheck(AclResourceType.TRANSACTIONAL_ID, txnId, AclOperation.WRITE))
                }
                reader.readInt16() // acks
                reader.readInt32() // timeout_ms
                val topics = reader.readCompactArray(minElementBytes = 3) {
                    val topicName = readCompactString()
                    readCompactArray(minElementBytes = 6) {
                        readInt32() // partition
                        readCompactNullableBytes()
                        skipTagBuffer()
                    }
                    skipTagBuffer()
                    topicName
                }
                for (name in topics) {
                    add(ResourceAccessCheck(AclResourceType.TOPIC, name, AclOperation.WRITE))
                }
            }

            ApiKey.FETCH -> buildList {
                val replicaId = if (apiVersion <= 14) reader.readInt32() else -1
                reader.readInt32() // max_wait_ms
                reader.readInt32() // min_bytes
                reader.readInt32() // max_bytes
                reader.readInt8() // isolation_level
                reader.readInt32() // session_id
                reader.readInt32() // session_epoch
                val topicIds = reader.readCompactArray(minElementBytes = 18) {
                    val topicId = readUuid()
                    readCompactArray(minElementBytes = 33) {
                        readInt32()
                        readInt32()
                        readInt64()
                        readInt32()
                        readInt64()
                        readInt32()
                        skipTagBuffer()
                    }
                    skipTagBuffer()
                    topicId
                }
                // Check if v15+ carries replica_state tag (follower replication uses CLUSTER_ACTION)
                var isFollower = replicaId >= 0
                if (apiVersion >= 15) {
                    reader.readCompactArray(minElementBytes = 18) {
                        readUuid()
                        readCompactArray(minElementBytes = 4) { readInt32() }
                        skipTagBuffer()
                    }
                    reader.readCompactString() // rack_id
                    val tags = reader.readTagBuffer()
                    if (tags.any { it.tag == 1u && it.size >= 4 }) {
                        val rep = BinaryReader(tags.first { it.tag == 1u }.toByteArray()).readInt32()
                        isFollower = rep >= 0
                    }
                }
                if (isFollower) {
                    add(ResourceAccessCheck(AclResourceType.CLUSTER, "kafka-cluster", AclOperation.CLUSTER_ACTION))
                } else {
                    for (tid in topicIds) {
                        val resolvedName = clusterMetadata?.getTopicById(tid)?.name?.value ?: tid.toString()
                        add(ResourceAccessCheck(AclResourceType.TOPIC, resolvedName, AclOperation.READ))
                    }
                }
            }

            ApiKey.CREATE_TOPICS -> buildList {
                val topics = reader.readCompactArray(minElementBytes = 4) {
                    val name = readCompactString()
                    readInt32() // num_partitions
                    readInt16() // replication_factor
                    readCompactArray(minElementBytes = 6) {
                        readInt32()
                        readCompactArray(minElementBytes = 4) { readInt32() }
                        skipTagBuffer()
                    }
                    readCompactArray(minElementBytes = 3) {
                        readCompactString()
                        readCompactNullableString()
                        skipTagBuffer()
                    }
                    skipTagBuffer()
                    name
                }
                if (topics.isEmpty()) {
                    add(ResourceAccessCheck(AclResourceType.CLUSTER, "kafka-cluster", AclOperation.CREATE))
                } else {
                    for (name in topics) {
                        add(ResourceAccessCheck(AclResourceType.TOPIC, name, AclOperation.CREATE))
                    }
                }
            }

            ApiKey.METADATA -> buildList {
                val topics = reader.readCompactNullableArray(minElementBytes = 2) {
                    val topicId = if (apiVersion >= 10) readUuid() else UUID(0L, 0L)
                    val name = readCompactNullableString()
                    skipTagBuffer()
                    topicId to name
                }
                if (topics != null) {
                    for ((tid, name) in topics) {
                        val resolved = name ?: clusterMetadata?.getTopicById(tid)?.name?.value
                        if (!resolved.isNullOrEmpty()) {
                            add(ResourceAccessCheck(AclResourceType.TOPIC, resolved, AclOperation.DESCRIBE))
                        }
                    }
                }
            }

            ApiKey.DESCRIBE_TOPIC_PARTITIONS -> buildList {
                val topics = reader.readCompactArray(minElementBytes = 2) {
                    val name = readCompactString()
                    skipTagBuffer()
                    name
                }
                for (name in topics) {
                    add(ResourceAccessCheck(AclResourceType.TOPIC, name, AclOperation.DESCRIBE))
                }
            }

            ApiKey.FIND_COORDINATOR -> buildList {
                if (apiVersion <= 3) {
                    val key = reader.readCompactString()
                    val keyType = reader.readInt8()
                    val rType = if (keyType == 1.toByte()) AclResourceType.TRANSACTIONAL_ID else AclResourceType.GROUP
                    add(ResourceAccessCheck(rType, key, AclOperation.DESCRIBE))
                } else {
                    val keyType = reader.readInt8()
                    val keys = reader.readCompactArray(minElementBytes = 1) { readCompactString() }
                    val rType = if (keyType == 1.toByte()) AclResourceType.TRANSACTIONAL_ID else AclResourceType.GROUP
                    for (k in keys) {
                        add(ResourceAccessCheck(rType, k, AclOperation.DESCRIBE))
                    }
                }
            }

            ApiKey.JOIN_GROUP,
            ApiKey.HEARTBEAT,
            ApiKey.LEAVE_GROUP,
            ApiKey.SYNC_GROUP,
            -> {
                val groupId = reader.readCompactString()
                listOf(ResourceAccessCheck(AclResourceType.GROUP, groupId, AclOperation.READ))
            }

            ApiKey.OFFSET_COMMIT -> {
                val groupId = reader.readCompactString()
                listOf(ResourceAccessCheck(AclResourceType.GROUP, groupId, AclOperation.READ))
            }

            ApiKey.OFFSET_FETCH -> buildList {
                if (apiVersion <= 7) {
                    val groupId = reader.readCompactString()
                    add(ResourceAccessCheck(AclResourceType.GROUP, groupId, AclOperation.DESCRIBE))
                } else {
                    val groups = reader.readCompactArray(minElementBytes = 2) {
                        val groupId = readCompactString()
                        if (apiVersion >= 9) {
                            readCompactNullableString()
                            readInt32()
                        }
                        readCompactNullableArray(minElementBytes = 3) {
                            readCompactString()
                            readCompactArray(minElementBytes = 4) { readInt32() }
                            skipTagBuffer()
                        }
                        skipTagBuffer()
                        groupId
                    }
                    for (gid in groups) {
                        add(ResourceAccessCheck(AclResourceType.GROUP, gid, AclOperation.DESCRIBE))
                    }
                }
            }

            ApiKey.INIT_PRODUCER_ID -> {
                val txnId = reader.readCompactNullableString()
                if (!txnId.isNullOrEmpty()) {
                    listOf(ResourceAccessCheck(AclResourceType.TRANSACTIONAL_ID, txnId, AclOperation.WRITE))
                } else {
                    emptyList()
                }
            }

            ApiKey.ADD_PARTITIONS_TO_TXN -> {
                if (apiVersion <= 3) {
                    val txnId = reader.readCompactString()
                    listOf(ResourceAccessCheck(AclResourceType.TRANSACTIONAL_ID, txnId, AclOperation.WRITE))
                } else {
                    val txnIds = reader.readCompactArray(minElementBytes = 14) {
                        val txnId = readCompactString()
                        readInt64() // producer_id
                        readInt16() // producer_epoch
                        readBoolean() // verify_only
                        readCompactArray(minElementBytes = 3) {
                            readCompactString()
                            readCompactArray(minElementBytes = 4) { readInt32() }
                            skipTagBuffer()
                        }
                        skipTagBuffer()
                        txnId
                    }
                    txnIds.map { ResourceAccessCheck(AclResourceType.TRANSACTIONAL_ID, it, AclOperation.WRITE) }
                }
            }

            ApiKey.ADD_OFFSETS_TO_TXN -> {
                val txnId = reader.readCompactString()
                reader.readInt64() // producer_id
                reader.readInt16() // producer_epoch
                val groupId = reader.readCompactString()
                listOf(
                    ResourceAccessCheck(AclResourceType.TRANSACTIONAL_ID, txnId, AclOperation.WRITE),
                    ResourceAccessCheck(AclResourceType.GROUP, groupId, AclOperation.READ),
                )
            }

            ApiKey.TXN_OFFSET_COMMIT -> {
                val txnId = reader.readCompactString()
                val groupId = reader.readCompactString()
                listOf(
                    ResourceAccessCheck(AclResourceType.TRANSACTIONAL_ID, txnId, AclOperation.WRITE),
                    ResourceAccessCheck(AclResourceType.GROUP, groupId, AclOperation.READ),
                )
            }

            ApiKey.END_TXN -> {
                val txnId = reader.readCompactString()
                listOf(ResourceAccessCheck(AclResourceType.TRANSACTIONAL_ID, txnId, AclOperation.WRITE))
            }

            ApiKey.VOTE,
            ApiKey.RAFT_APPEND,
            ApiKey.ALTER_PARTITION,
            ApiKey.FETCH_SNAPSHOT,
            ApiKey.BROKER_HEARTBEAT,
            ApiKey.WRITE_TXN_MARKERS,
            -> listOf(ResourceAccessCheck(AclResourceType.CLUSTER, "kafka-cluster", AclOperation.CLUSTER_ACTION))
        }
    }.getOrDefault(
        listOf(ResourceAccessCheck(AclResourceType.CLUSTER, "kafka-cluster", AclOperation.CLUSTER_ACTION)),
    )

    companion object {
        val ALLOW_ALL: AclAuthorizer = AclAuthorizer(rules = emptyList(), allowEveryoneIfNoAclFound = true)
    }
}
