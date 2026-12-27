package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.raft.AlterPartitionRequestData
import br.com.ocartaxo.kokazero.raft.AlterPartitionResponseData
import br.com.ocartaxo.kokazero.raft.BrokerHeartbeatRequestData
import br.com.ocartaxo.kokazero.raft.BrokerHeartbeatResponseData
import br.com.ocartaxo.kokazero.raft.FetchSnapshotRequestData
import br.com.ocartaxo.kokazero.raft.FetchSnapshotResponseData
import br.com.ocartaxo.kokazero.raft.KRaftController
import br.com.ocartaxo.kokazero.raft.RaftAppendRequestData
import br.com.ocartaxo.kokazero.raft.RaftAppendResponseData
import br.com.ocartaxo.kokazero.raft.VoteRequestData
import br.com.ocartaxo.kokazero.raft.VoteResponseData

/**
 * Handler for `Vote` (`ApiKey.VOTE = 52`, flexible versions `0..1`, KIP-996 `PreVote`).
 */
class VoteApi(
    private val kraftController: KRaftController,
) : ApiHandler {
    override val apiKey: ApiKey = ApiKey.VOTE
    override val minVersion: Short = 0
    override val maxVersion: Short = 1

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val req = VoteRequestData.readFrom(reader, apiVersion = header.apiVersion)
        val resp = kraftController.handleVoteRequest(req)
        return VoteApiResponse(header = ResponseHeader.V1(header.correlationId), data = resp)
    }

    private data class VoteApiResponse(
        override val header: ResponseHeader.V1,
        val data: VoteResponseData,
    ) : ApiResponse {
        override val hasError: Boolean
            get() = data.errorCode != ErrorCode.NONE

        override fun writeBody(writer: BinaryWriter) {
            data.writeTo(writer)
        }
    }
}

/**
 * Handler for `RaftAppend` (`ApiKey.RAFT_APPEND = 53`, flexible version `0`).
 */
class RaftAppendApi(
    private val kraftController: KRaftController,
) : ApiHandler {
    override val apiKey: ApiKey = ApiKey.RAFT_APPEND
    override val minVersion: Short = 0
    override val maxVersion: Short = 0

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val req = RaftAppendRequestData.readFrom(reader)
        val resp = kraftController.handleRaftAppend(req)
        return RaftAppendApiResponse(header = ResponseHeader.V1(header.correlationId), data = resp)
    }

    private data class RaftAppendApiResponse(
        override val header: ResponseHeader.V1,
        val data: RaftAppendResponseData,
    ) : ApiResponse {
        override val hasError: Boolean
            get() = data.errorCode != ErrorCode.NONE

        override fun writeBody(writer: BinaryWriter) {
            data.writeTo(writer)
        }
    }
}

/**
 * Handler for `FetchSnapshot` (`ApiKey.FETCH_SNAPSHOT = 59`, flexible version `0`).
 */
class FetchSnapshotApi(
    private val kraftController: KRaftController,
) : ApiHandler {
    override val apiKey: ApiKey = ApiKey.FETCH_SNAPSHOT
    override val minVersion: Short = 0
    override val maxVersion: Short = 0

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val req = FetchSnapshotRequestData.readFrom(reader)
        val resp = kraftController.handleFetchSnapshot(req)
        return FetchSnapshotApiResponse(header = ResponseHeader.V1(header.correlationId), data = resp)
    }

    private data class FetchSnapshotApiResponse(
        override val header: ResponseHeader.V1,
        val data: FetchSnapshotResponseData,
    ) : ApiResponse {
        override val hasError: Boolean
            get() = data.errorCode != ErrorCode.NONE

        override fun writeBody(writer: BinaryWriter) {
            data.writeTo(writer)
        }
    }
}

/**
 * Handler for `BrokerHeartbeat` (`ApiKey.BROKER_HEARTBEAT = 63`, flexible version `0`).
 */
class BrokerHeartbeatApi(
    private val kraftController: KRaftController,
) : ApiHandler {
    override val apiKey: ApiKey = ApiKey.BROKER_HEARTBEAT
    override val minVersion: Short = 0
    override val maxVersion: Short = 0

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val req = BrokerHeartbeatRequestData.readFrom(reader)
        val resp = kraftController.handleBrokerHeartbeat(req)
        return BrokerHeartbeatApiResponse(header = ResponseHeader.V1(header.correlationId), data = resp)
    }

    private data class BrokerHeartbeatApiResponse(
        override val header: ResponseHeader.V1,
        val data: BrokerHeartbeatResponseData,
    ) : ApiResponse {
        override val hasError: Boolean
            get() = data.errorCode != ErrorCode.NONE

        override fun writeBody(writer: BinaryWriter) {
            data.writeTo(writer)
        }
    }
}

/**
 * Handler for `AlterPartition` (`ApiKey.ALTER_PARTITION = 56`, flexible version `0`).
 */
class AlterPartitionApi(
    private val kraftController: KRaftController,
) : ApiHandler {
    override val apiKey: ApiKey = ApiKey.ALTER_PARTITION
    override val minVersion: Short = 0
    override val maxVersion: Short = 0

    override suspend fun handle(header: RequestHeader, reader: BinaryReader): ApiResponse {
        val req = AlterPartitionRequestData.readFrom(reader)
        val resp = kraftController.handleAlterPartition(req)
        return AlterPartitionApiResponse(header = ResponseHeader.V1(header.correlationId), data = resp)
    }

    private data class AlterPartitionApiResponse(
        override val header: ResponseHeader.V1,
        val data: AlterPartitionResponseData,
    ) : ApiResponse {
        override val hasError: Boolean
            get() = data.errorCode != ErrorCode.NONE

        override fun writeBody(writer: BinaryWriter) {
            data.writeTo(writer)
        }
    }
}
