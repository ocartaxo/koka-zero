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
import br.com.ocartaxo.kokazero.raft.InterBrokerRpcClient
import br.com.ocartaxo.kokazero.raft.KRaftController
import br.com.ocartaxo.kokazero.raft.NotControllerException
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
    private val kraftController: KRaftController? = null,
    private val rpcClient: InterBrokerRpcClient? = null,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.CREATE_TOPICS
    override val minVersion: Short = 5
    override val maxVersion: Short = 7

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val rawBodyBytes = reader.readBytes(reader.remaining)
        val controller = kraftController
        if (controller != null && !controller.isControllerLeader()) {
            val activeLeader = controller.currentLeaderId()
            val leaderEndpoint = activeLeader?.let { controller.resolveBrokerEndpoint(it) }
            if (leaderEndpoint != null && rpcClient != null) {
                val forwardedReader = rpcClient.forwardRawFlexibleRequest(
                    host = leaderEndpoint.first,
                    port = leaderEndpoint.second,
                    apiKey = ApiKey.CREATE_TOPICS,
                    apiVersion = header.apiVersion,
                    rawRequestBody = rawBodyBytes,
                )
                if (forwardedReader != null) {
                    val forwardedBody = forwardedReader.readBytes(forwardedReader.remaining)
                    return ForwardedCreateTopicsResponse(
                        header = ResponseHeader.V1(header.correlationId),
                        rawBodyBytes = forwardedBody,
                    )
                }
            }
            val parsedForError = parseTopicsRequest(BinaryReader(rawBodyBytes))
            return CreateTopicsResponse(
                header = ResponseHeader.V1(header.correlationId),
                apiVersion = header.apiVersion,
                results = parsedForError.topics.map { req ->
                    CreatedTopicResult.failure(
                        name = req.name,
                        errorCode = ErrorCode.NOT_CONTROLLER,
                        errorMessage = "Broker $brokerId is not the active KRaft controller (leaderId=$activeLeader)",
                    )
                },
            )
        }

        val parsed = parseTopicsRequest(BinaryReader(rawBodyBytes))
        val seenInBatch = hashSetOf<String>()
        val results = ArrayList<CreatedTopicResult>(parsed.topics.size)

        for (request in parsed.topics) {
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

            results.add(processSingleTopic(request, parsed.validateOnly))
        }

        return CreateTopicsResponse(
            header = ResponseHeader.V1(header.correlationId),
            apiVersion = header.apiVersion,
            results = results,
        )
    }

    private fun parseTopicsRequest(bodyReader: BinaryReader): ParsedCreateTopicsBatch {
        val topicsToCreate = bodyReader.readCompactArray(minElementBytes = 8) {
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
        bodyReader.readInt32() // timeout_ms
        val validateOnly = bodyReader.readBoolean()
        bodyReader.skipTagBuffer()
        return ParsedCreateTopicsBatch(topics = topicsToCreate, validateOnly = validateOnly)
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

        val availableBrokerIds = resolveAvailableLiveBrokerIds()
        val resolvedReplicationFactor: Short = when {
            request.assignments.isNotEmpty() -> {
                val firstSize = request.assignments.first().brokerIds.size.coerceAtLeast(1)
                val allBrokersKnown = request.assignments.all { a ->
                    a.brokerIds.isNotEmpty() && a.brokerIds.all { it in availableBrokerIds }
                }
                if (!allBrokersKnown) {
                    return CreatedTopicResult.failure(
                        name = rawName,
                        errorCode = ErrorCode.INVALID_REPLICATION_FACTOR,
                        errorMessage = "Manual replica assignment references unknown or fenced broker IDs",
                    )
                }
                firstSize.toShort()
            }
            request.replicationFactor == (-1).toShort() -> SINGLE_BROKER_REPLICATION_FACTOR
            request.replicationFactor <= 0 || request.replicationFactor.toInt() > availableBrokerIds.size -> {
                return CreatedTopicResult.failure(
                    name = rawName,
                    errorCode = ErrorCode.INVALID_REPLICATION_FACTOR,
                    errorMessage = "Invalid replication factor ${request.replicationFactor} " +
                        "(available live brokers: ${availableBrokerIds.size})",
                )
            }
            else -> request.replicationFactor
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
                replicationFactor = resolvedReplicationFactor,
            )
        }

        val generatedTopicId = UUID.randomUUID()
        val partitions = buildPartitions(
            topicName = rawName,
            topicId = generatedTopicId,
            partitionCount = resolvedPartitionCount,
            replicationFactor = resolvedReplicationFactor.toInt(),
            availableBrokerIds = availableBrokerIds,
            assignments = request.assignments,
        )

        return try {
            val registered = clusterMetadata.registerTopic(
                name = topicName,
                topicId = generatedTopicId,
                partitions = partitions,
            )
            val actualRf = registered.partitions.firstOrNull()?.replicas?.size?.toShort()
                ?: resolvedReplicationFactor
            CreatedTopicResult(
                name = registered.name.value,
                topicId = registered.topicId,
                errorCode = ErrorCode.NONE,
                errorMessage = null,
                numPartitions = registered.partitions.size,
                replicationFactor = actualRf,
            )
        } catch (e: TopicAlreadyExistsException) {
            CreatedTopicResult.failure(
                name = rawName,
                errorCode = ErrorCode.TOPIC_ALREADY_EXISTS,
                errorMessage = e.message,
            )
        } catch (e: NotControllerException) {
            CreatedTopicResult.failure(
                name = rawName,
                errorCode = ErrorCode.NOT_CONTROLLER,
                errorMessage = e.message,
            )
        }
    }

    private fun resolveAvailableLiveBrokerIds(): List<Int> {
        val snapshot = clusterMetadata.currentSnapshot()
        val liveFromSnapshot = snapshot.liveBrokers().map { it.nodeId }
        if (liveFromSnapshot.isNotEmpty()) {
            return (liveFromSnapshot + brokerId).distinct().sorted()
        }
        val voters = kraftController?.quorumVoters()?.map { it.nodeId }.orEmpty()
        return (voters + brokerId).distinct().sorted()
    }

    private fun buildPartitions(
        topicName: String,
        topicId: UUID,
        partitionCount: Int,
        replicationFactor: Int,
        availableBrokerIds: List<Int>,
        assignments: List<ManualAssignment>,
    ): List<PartitionMetadata> {
        if (assignments.isNotEmpty()) {
            return assignments.map { assignment ->
                val replicas = assignment.brokerIds.distinct().ifEmpty { listOf(brokerId) }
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

        val brokerPool = availableBrokerIds.ifEmpty { listOf(brokerId) }
        val effectiveRf = replicationFactor.coerceIn(1, brokerPool.size)
        val startOffset = (topicName.hashCode() and Int.MAX_VALUE) % brokerPool.size

        return (0 until partitionCount).map { idx ->
            val leaderIndexInPool = (startOffset + idx) % brokerPool.size
            val replicas = (0 until effectiveRf).map { replicaStep ->
                brokerPool[(leaderIndexInPool + replicaStep) % brokerPool.size]
            }
            PartitionMetadata(
                partitionId = PartitionId(idx),
                topicId = topicId,
                leaderId = replicas.first(),
                leaderEpoch = 0,
                replicas = replicas,
                isr = replicas,
            )
        }
    }

    private data class ParsedCreateTopicsBatch(
        val topics: List<CreatableTopicRequest>,
        val validateOnly: Boolean,
    )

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

    private data class ForwardedCreateTopicsResponse(
        override val header: ResponseHeader.V1,
        val rawBodyBytes: ByteArray,
    ) : ApiResponse {
        override fun writeBody(writer: BinaryWriter) {
            writer.writeBytes(rawBodyBytes)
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
