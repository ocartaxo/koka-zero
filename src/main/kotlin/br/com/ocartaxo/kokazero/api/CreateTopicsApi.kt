package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.metadata.TopicAlreadyExistsException
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.InvalidTopicPartitionException
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicValidator
import java.util.UUID

/**
 * Handler for `CreateTopics` (API Key 19, flexible versions `5..7`).
 *
 * Validates topic names and partition counts, generates a unique topic [UUID], persists
 * `TOPIC_RECORD` + `PARTITION_RECORD`s atomically in `__cluster_metadata-0`, and updates
 * the in-memory [ClusterMetadata] snapshot safely under concurrency.
 */
class CreateTopicsApi(
    private val clusterMetadata: ClusterMetadata,
    private val brokerId: Int,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.CREATE_TOPICS
    override val minVersion: Short = 5
    override val maxVersion: Short = 7

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val topicsToCreate = reader.readCompactArray(minElementBytes = 8) {
            val name = readCompactString()
            val numPartitions = readInt32()
            val replicationFactor = readInt16()
            val assignments = readCompactArray(minElementBytes = 5) {
                val partitionIndex = readInt32()
                val brokers = readCompactArray(minElementBytes = 4) { readInt32() }
                skipTagBuffer()
                ManualAssignment(partitionIndex = partitionIndex, brokerIds = brokers)
            }
            readCompactArray(minElementBytes = 3) {
                readCompactString() // config name
                readCompactNullableString() // config value
                skipTagBuffer()
            }
            skipTagBuffer()
            CreatableTopicRequest(
                name = name,
                numPartitions = numPartitions,
                replicationFactor = replicationFactor,
                assignments = assignments,
            )
        }
        reader.readInt32() // timeout_ms
        val validateOnly = reader.readBoolean()
        reader.skipTagBuffer()

        val seenInBatch = hashSetOf<String>()
        val results = ArrayList<CreatedTopicResult>(topicsToCreate.size)

        for (request in topicsToCreate) {
            if (!seenInBatch.add(request.name)) {
                results.add(
                    CreatedTopicResult.failure(
                        name = request.name,
                        errorCode = ErrorCode.TOPIC_ALREADY_EXISTS,
                        errorMessage = "Duplicate topic '${request.name}' in the same CreateTopics request",
                    ),
                )
                continue
            }

            results.add(processSingleTopic(request, validateOnly))
        }

        return CreateTopicsResponse(
            header = ResponseHeader.V1(header.correlationId),
            apiVersion = header.apiVersion,
            results = results,
        )
    }

    private suspend fun processSingleTopic(
        request: CreatableTopicRequest,
        validateOnly: Boolean,
    ): CreatedTopicResult {
        val rawName = request.name
        if (rawName == ClusterMetadata.METADATA_TOPIC.value) {
            return CreatedTopicResult.failure(
                name = rawName,
                errorCode = ErrorCode.INVALID_TOPIC_EXCEPTION,
                errorMessage = "Cannot create reserved internal topic '$rawName'",
            )
        }

        val topicName = TopicName(rawName)
        try {
            TopicValidator.validateTopicName(topicName)
        } catch (e: InvalidTopicPartitionException) {
            return CreatedTopicResult.failure(
                name = rawName,
                errorCode = ErrorCode.INVALID_TOPIC_EXCEPTION,
                errorMessage = e.message,
            )
        }

        val resolvedPartitionCount = when {
            request.assignments.isNotEmpty() -> request.assignments.size
            request.numPartitions == -1 -> DEFAULT_NUM_PARTITIONS
            request.numPartitions <= 0 || request.numPartitions > MAX_PARTITIONS_PER_TOPIC -> {
                return CreatedTopicResult.failure(
                    name = rawName,
                    errorCode = ErrorCode.INVALID_PARTITIONS,
                    errorMessage = "Invalid partition count: ${request.numPartitions}",
                )
            }
            else -> request.numPartitions
        }

        if (validateOnly) {
            if (clusterMetadata.getTopic(topicName) != null) {
                return CreatedTopicResult.failure(
                    name = rawName,
                    errorCode = ErrorCode.TOPIC_ALREADY_EXISTS,
                    errorMessage = "Topic '$rawName' already exists",
                )
            }
            return CreatedTopicResult(
                name = rawName,
                topicId = UUID.randomUUID(),
                errorCode = ErrorCode.NONE,
                errorMessage = null,
                numPartitions = resolvedPartitionCount,
                replicationFactor = SINGLE_BROKER_REPLICATION_FACTOR,
            )
        }

        val generatedTopicId = UUID.randomUUID()
        val partitions = buildPartitions(generatedTopicId, resolvedPartitionCount, request.assignments)

        return try {
            val registered = clusterMetadata.registerTopic(
                name = topicName,
                topicId = generatedTopicId,
                partitions = partitions,
            )
            CreatedTopicResult(
                name = registered.name.value,
                topicId = registered.topicId,
                errorCode = ErrorCode.NONE,
                errorMessage = null,
                numPartitions = registered.partitions.size,
                replicationFactor = SINGLE_BROKER_REPLICATION_FACTOR,
            )
        } catch (e: TopicAlreadyExistsException) {
            CreatedTopicResult.failure(
                name = rawName,
                errorCode = ErrorCode.TOPIC_ALREADY_EXISTS,
                errorMessage = e.message,
            )
        }
    }

    private fun buildPartitions(
        topicId: UUID,
        partitionCount: Int,
        assignments: List<ManualAssignment>,
    ): List<PartitionMetadata> {
        if (assignments.isNotEmpty()) {
            return assignments.map { assignment ->
                val replicas = assignment.brokerIds.ifEmpty { listOf(brokerId) }
                PartitionMetadata(
                    partitionId = PartitionId(assignment.partitionIndex),
                    topicId = topicId,
                    leaderId = replicas.first(),
                    leaderEpoch = 0,
                    replicas = replicas,
                    isr = replicas,
                )
            }
        }

        return (0 until partitionCount).map { idx ->
            PartitionMetadata(
                partitionId = PartitionId(idx),
                topicId = topicId,
                leaderId = brokerId,
                leaderEpoch = 0,
                replicas = listOf(brokerId),
                isr = listOf(brokerId),
            )
        }
    }

    private data class ManualAssignment(
        val partitionIndex: Int,
        val brokerIds: List<Int>,
    )

    private data class CreatableTopicRequest(
        val name: String,
        val numPartitions: Int,
        val replicationFactor: Short,
        val assignments: List<ManualAssignment>,
    )

    private data class CreatedTopicResult(
        val name: String,
        val topicId: UUID,
        val errorCode: ErrorCode,
        val errorMessage: String?,
        val numPartitions: Int,
        val replicationFactor: Short,
    ) {
        companion object {
            fun failure(name: String, errorCode: ErrorCode, errorMessage: String?): CreatedTopicResult =
                CreatedTopicResult(
                    name = name,
                    topicId = ZERO_UUID,
                    errorCode = errorCode,
                    errorMessage = errorMessage,
                    numPartitions = -1,
                    replicationFactor = -1,
                )
        }
    }

    private data class CreateTopicsResponse(
        override val header: ResponseHeader.V1,
        val apiVersion: Short,
        val results: List<CreatedTopicResult>,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = results.any { it.errorCode != ErrorCode.NONE }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            writer.writeCompactArray(results) { res ->
                writeCompactString(res.name)
                if (apiVersion >= 7) {
                    writeUuid(res.topicId)
                }
                writeInt16(res.errorCode.code)
                writeCompactNullableString(res.errorMessage)
                writeInt32(res.numPartitions)
                writeInt16(res.replicationFactor)
                writeCompactArray(emptyList<Unit>()) {} // configs
                writeEmptyTagBuffer()
            }
            writer.writeEmptyTagBuffer()
        }
    }

    companion object {
        private const val DEFAULT_NUM_PARTITIONS: Int = 1
        private const val MAX_PARTITIONS_PER_TOPIC: Int = 10_000
        private const val SINGLE_BROKER_REPLICATION_FACTOR: Short = 1
        private val ZERO_UUID = UUID(0L, 0L)
    }
}
