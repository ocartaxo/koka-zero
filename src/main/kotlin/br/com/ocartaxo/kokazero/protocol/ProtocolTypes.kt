package br.com.ocartaxo.kokazero.protocol

/**
 * Strongly-typed Kafka request/response correlation identifier.
 */
@JvmInline
value class CorrelationId(val value: Int)

/**
 * Immutable representation of an unknown/extension tagged field inside a Kafka KIP-482 `TAG_BUFFER`.
 *
 * Encapsulates the underlying byte array to guarantee value semantics and immutability.
 */
class TaggedField(
    val tag: UInt,
    data: ByteArray,
) {
    private val payload: ByteArray = data.copyOf()

    val size: Int
        get() = payload.size

    fun toByteArray(): ByteArray = payload.copyOf()

    internal fun writePayloadTo(writer: BinaryWriter) {
        writer.writeBytes(payload)
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is TaggedField) return false
        return tag == other.tag && payload.contentEquals(other.payload)
    }

    override fun hashCode(): Int =
        31 * tag.hashCode() + payload.contentHashCode()

    override fun toString(): String =
        "TaggedField(tag=$tag, size=${payload.size})"
}

/**
 * Thrown when incoming wire bytes violate Kafka protocol framing, bounds, or encoding rules.
 */
class ProtocolDecodeException(
    message: String,
    cause: Throwable? = null,
) : RuntimeException(message, cause)
