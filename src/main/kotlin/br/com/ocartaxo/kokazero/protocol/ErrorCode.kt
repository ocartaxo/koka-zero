package br.com.ocartaxo.kokazero.protocol

/**
 * Standard Kafka Wire Protocol error codes.
 */
enum class ErrorCode(val code: Short) {
    UNKNOWN_SERVER_ERROR(-1),
    NONE(0),
    OFFSET_OUT_OF_RANGE(1),
    CORRUPT_MESSAGE(2),
    UNKNOWN_TOPIC_OR_PARTITION(3),
    MESSAGE_TOO_LARGE(10),
    INVALID_TOPIC_EXCEPTION(17),
    UNSUPPORTED_VERSION(35),
    TOPIC_ALREADY_EXISTS(36),
    INVALID_PARTITIONS(37),
    INVALID_REQUEST(42),
    UNKNOWN_TOPIC_ID(100),
    ;

    companion object {
        private val BY_CODE: Map<Short, ErrorCode> = entries.associateBy(ErrorCode::code)

        fun fromCode(code: Short): ErrorCode? = BY_CODE[code]
    }
}
