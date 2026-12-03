package br.com.ocartaxo.kokazero.protocol

/**
 * Kafka Wire Protocol Request Header supporting both legacy v1 and flexible KIP-482 v2 layouts.
 *
 * Note: Per the Kafka Wire Protocol specification, `client_id` is encoded as a legacy
 * `NULLABLE_STRING` (`INT16` length prefix) even in Request Header v2.
 */
data class RequestHeader(
    val apiKeyCode: Short,
    val apiVersion: Short,
    val correlationId: CorrelationId,
    val clientId: String?,
    val taggedFields: List<TaggedField> = emptyList(),
) {
    val apiKey: ApiKey?
        get() = ApiKey.fromCode(apiKeyCode)

    fun writeV1(writer: BinaryWriter) {
        writer.writeInt16(apiKeyCode)
        writer.writeInt16(apiVersion)
        writer.writeInt32(correlationId.value)
        writer.writeNullableString(clientId)
    }

    fun writeV2(writer: BinaryWriter) {
        writeV1(writer)
        writer.writeTagBuffer(taggedFields)
    }

    companion object {
        fun readV1(reader: BinaryReader): RequestHeader = RequestHeader(
            apiKeyCode = reader.readInt16(),
            apiVersion = reader.readInt16(),
            correlationId = CorrelationId(reader.readInt32()),
            clientId = reader.readNullableString(),
            taggedFields = emptyList(),
        )

        fun readV2(reader: BinaryReader): RequestHeader = RequestHeader(
            apiKeyCode = reader.readInt16(),
            apiVersion = reader.readInt16(),
            correlationId = CorrelationId(reader.readInt32()),
            clientId = reader.readNullableString(),
            taggedFields = reader.readTagBuffer(),
        )
    }
}

/**
 * Closed hierarchy representing Kafka Wire Protocol Response Headers (`v0` and `v1`).
 */
sealed interface ResponseHeader {
    val correlationId: CorrelationId

    fun writeTo(writer: BinaryWriter)

    /**
     * Response Header v0 (`correlation_id` only — required by `ApiVersions` across all versions).
     */
    data class V0(
        override val correlationId: CorrelationId,
    ) : ResponseHeader {
        override fun writeTo(writer: BinaryWriter) {
            writer.writeInt32(correlationId.value)
        }
    }

    /**
     * Response Header v1 (`correlation_id` + `TAG_BUFFER` — used by KIP-482 flexible APIs).
     */
    data class V1(
        override val correlationId: CorrelationId,
        val taggedFields: List<TaggedField> = emptyList(),
    ) : ResponseHeader {
        override fun writeTo(writer: BinaryWriter) {
            writer.writeInt32(correlationId.value)
            writer.writeTagBuffer(taggedFields)
        }
    }

    companion object {
        fun readV0(reader: BinaryReader): V0 = V0(
            correlationId = CorrelationId(reader.readInt32()),
        )

        fun readV1(reader: BinaryReader): V1 = V1(
            correlationId = CorrelationId(reader.readInt32()),
            taggedFields = reader.readTagBuffer(),
        )
    }
}
