package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.coordinator.GroupCoordinator
import br.com.ocartaxo.kokazero.coordinator.GroupId
import br.com.ocartaxo.kokazero.coordinator.PartitionOffsetFetchResult
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition

/**
 * Handler for `OffsetFetch` (API Key 9, flexible versions `6..9`).
 *
 * Supports both single-group layout (`v6..v7`) and batched multi-group layout (`v8..v9`, KIP-709),
 * including wildcard `topics == null` queries returning all committed offsets for a group.
 */
class OffsetFetchApi(
    private val groupCoordinator: GroupCoordinator,
) : ApiHandler {

    override val apiKey: ApiKey = ApiKey.OFFSET_FETCH
    override val minVersion: Short = 6
    override val maxVersion: Short = 9

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val version = header.apiVersion
        val groupQueries: List<GroupFetchQuery>
        val requireStable: Boolean

        if (version <= 7) {
            val groupId = reader.readCompactString()
            val topics = readNullableTopicsQuery(reader)
            requireStable = if (version >= 7) {
                reader.readBoolean() // require_stable (KIP-447)
            } else {
                false
            }
            reader.skipTagBuffer()
            groupQueries = listOf(
                GroupFetchQuery(
                    groupId = groupId,
                    topics = topics,
                ),
            )
        } else {
            val groups = reader.readCompactArray(minElementBytes = 2) {
                val groupId = readCompactString()
                val memberId = if (version >= 9) readCompactNullableString() else null
                val memberEpoch = if (version >= 9) readInt32() else -1
                val topics = readNullableTopicsQuery(this)
                skipTagBuffer()
                GroupFetchQuery(
                    groupId = groupId,
                    memberId = memberId,
                    memberEpoch = memberEpoch,
                    topics = topics,
                )
            }
            requireStable = reader.readBoolean() // require_stable
            reader.skipTagBuffer()
            groupQueries = groups
        }

        val groupResponses = groupQueries.map { query ->
            resolveGroupOffsets(query, requireStable = requireStable)
        }

        return OffsetFetchResponse(
            header = ResponseHeader.V1(header.correlationId),
            apiVersion = version,
            groups = groupResponses,
        )
    }

    private fun readNullableTopicsQuery(reader: BinaryReader): List<TopicFetchQuery>? =
        reader.readCompactNullableArray(minElementBytes = 3) {
            val name = readCompactString()
            val partitionIndexes = readCompactArray(minElementBytes = 4) { readInt32() }
            skipTagBuffer()
            TopicFetchQuery(
                topicName = name,
                partitionIndexes = partitionIndexes,
            )
        }

    private suspend fun resolveGroupOffsets(
        query: GroupFetchQuery,
        requireStable: Boolean,
    ): GroupOffsetWireResponse {
        val requestedFlat: List<TopicPartition>? = query.topics?.flatMap { topicQuery ->
            val topic = TopicName(topicQuery.topicName)
            topicQuery.partitionIndexes.map { TopicPartition(topic, PartitionId(it)) }
        }

        val (groupError, fetched) = groupCoordinator.fetchOffsets(
            groupId = GroupId(query.groupId),
            requestedPartitions = requestedFlat,
            requireStable = requireStable,
        )

        if (groupError != ErrorCode.NONE) {
            return GroupOffsetWireResponse(
                groupId = query.groupId,
                errorCode = groupError,
                topics = emptyList(),
            )
        }

        val topicsWire = if (query.topics == null) {
            fetched.groupBy { it.topic.value }
                .entries
                .sortedBy { it.key }
                .map { (topicName, parts) ->
                    TopicOffsetWireResponse(
                        topicName = topicName,
                        partitions = parts.sortedBy { it.partition.value }.map { it.toWire() },
                    )
                }
        } else {
            var cursor = 0
            query.topics.map { topicQuery ->
                val partList = topicQuery.partitionIndexes.map {
                    fetched[cursor++].toWire()
                }
                TopicOffsetWireResponse(
                    topicName = topicQuery.topicName,
                    partitions = partList,
                )
            }
        }

        return GroupOffsetWireResponse(
            groupId = query.groupId,
            errorCode = ErrorCode.NONE,
            topics = topicsWire,
        )
    }

    private fun PartitionOffsetFetchResult.toWire(): PartitionOffsetWireResponse =
        PartitionOffsetWireResponse(
            partitionIndex = partition.value,
            committedOffset = committedOffset,
            committedLeaderEpoch = committedLeaderEpoch,
            metadata = metadata,
            errorCode = errorCode,
        )

    private data class TopicFetchQuery(
        val topicName: String,
        val partitionIndexes: List<Int>,
    )

    private data class GroupFetchQuery(
        val groupId: String,
        val memberId: String? = null,
        val memberEpoch: Int = -1,
        val topics: List<TopicFetchQuery>?,
    )

    private data class PartitionOffsetWireResponse(
        val partitionIndex: Int,
        val committedOffset: Long,
        val committedLeaderEpoch: Int,
        val metadata: String?,
        val errorCode: ErrorCode,
    )

    private data class TopicOffsetWireResponse(
        val topicName: String,
        val partitions: List<PartitionOffsetWireResponse>,
    )

    private data class GroupOffsetWireResponse(
        val groupId: String,
        val errorCode: ErrorCode,
        val topics: List<TopicOffsetWireResponse>,
    )

    private data class OffsetFetchResponse(
        override val header: ResponseHeader.V1,
        val apiVersion: Short,
        val groups: List<GroupOffsetWireResponse>,
    ) : ApiResponse {

        override val hasError: Boolean
            get() = groups.any { g ->
                g.errorCode != ErrorCode.NONE || g.topics.any { t -> t.partitions.any { it.errorCode != ErrorCode.NONE } }
            }

        override fun writeBody(writer: BinaryWriter) {
            writer.writeInt32(0) // throttle_time_ms
            if (apiVersion <= 7) {
                val single = groups.firstOrNull() ?: GroupOffsetWireResponse("", ErrorCode.NONE, emptyList())
                writeTopicsArray(writer, single.topics)
                writer.writeInt16(single.errorCode.code)
                writer.writeEmptyTagBuffer()
            } else {
                writer.writeCompactArray(groups) { group ->
                    writer.writeCompactString(group.groupId)
                    writeTopicsArray(writer, group.topics)
                    writer.writeInt16(group.errorCode.code)
                    writer.writeEmptyTagBuffer()
                }
                writer.writeEmptyTagBuffer()
            }
        }

        private fun writeTopicsArray(writer: BinaryWriter, topics: List<TopicOffsetWireResponse>) {
            writer.writeCompactArray(topics) { topic ->
                writer.writeCompactString(topic.topicName)
                writer.writeCompactArray(topic.partitions) { part ->
                    writer.writeInt32(part.partitionIndex)
                    writer.writeInt64(part.committedOffset)
                    writer.writeInt32(part.committedLeaderEpoch)
                    writer.writeCompactNullableString(part.metadata)
                    writer.writeInt16(part.errorCode.code)
                    writer.writeEmptyTagBuffer()
                }
                writer.writeEmptyTagBuffer()
            }
        }
    }
}
