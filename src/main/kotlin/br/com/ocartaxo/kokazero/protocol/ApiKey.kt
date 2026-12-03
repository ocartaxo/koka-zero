package br.com.ocartaxo.kokazero.protocol

/**
 * Supported and recognized Kafka Wire Protocol API keys.
 */
enum class ApiKey(val code: Short) {
    PRODUCE(0),
    FETCH(1),
    METADATA(3),
    API_VERSIONS(18),
    CREATE_TOPICS(19),
    DESCRIBE_TOPIC_PARTITIONS(75),
    ;

    companion object {
        private val BY_CODE: Map<Short, ApiKey> = entries.associateBy(ApiKey::code)

        fun fromCode(code: Short): ApiKey? = BY_CODE[code]
    }
}
