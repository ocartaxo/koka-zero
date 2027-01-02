package br.com.ocartaxo.kokazero.protocol

/**
 * Supported and recognized Kafka Wire Protocol API keys.
 */
enum class ApiKey(val code: Short) {
    PRODUCE(0),
    FETCH(1),
    METADATA(3),
    OFFSET_COMMIT(8),
    OFFSET_FETCH(9),
    FIND_COORDINATOR(10),
    JOIN_GROUP(11),
    HEARTBEAT(12),
    LEAVE_GROUP(13),
    SYNC_GROUP(14),
    SASL_HANDSHAKE(17),
    API_VERSIONS(18),
    CREATE_TOPICS(19),
    INIT_PRODUCER_ID(22),
    ADD_PARTITIONS_TO_TXN(24),
    ADD_OFFSETS_TO_TXN(25),
    END_TXN(26),
    WRITE_TXN_MARKERS(27),
    TXN_OFFSET_COMMIT(28),
    SASL_AUTHENTICATE(36),
    VOTE(52),
    RAFT_APPEND(53),
    ALTER_PARTITION(56),
    FETCH_SNAPSHOT(59),
    BROKER_HEARTBEAT(63),
    DESCRIBE_TOPIC_PARTITIONS(75),
    ;

    companion object {
        private val BY_CODE: Map<Short, ApiKey> = entries.associateBy(ApiKey::code)

        fun fromCode(code: Short): ApiKey? = BY_CODE[code]
    }
}
