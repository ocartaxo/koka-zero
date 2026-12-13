package br.com.ocartaxo.kokazero.api

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.protocol.BinaryWriter
import br.com.ocartaxo.kokazero.protocol.CorrelationId
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.protocol.RequestHeader
import br.com.ocartaxo.kokazero.protocol.ResponseHeader
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RecordEntry
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.transaction.AbortedTransactionEntry
import br.com.ocartaxo.kokazero.transaction.ControlRecordType
import br.com.ocartaxo.kokazero.transaction.IsolationLevel
import br.com.ocartaxo.kokazero.transaction.TransactionReadFilter
import io.ktor.network.selector.ActorSelectorManager
import io.ktor.network.sockets.aSocket
import io.ktor.network.sockets.openReadChannel
import io.ktor.network.sockets.openWriteChannel
import io.ktor.utils.io.ByteReadChannel
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.readFully
import io.ktor.utils.io.readInt
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class TransactionsIntegrationTest {

    @Test
    fun `executes full TCP idempotent deduplication LSO withholding READ_COMMITTED long-poll wakeup commit abort filtering and restart durability`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val topicName = "ledger-transfers"

        val runtime1 = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--broker-id=0",
                "--port=0",
                "--log-dirs=$tempDir",
                "--flush-on-produce=true",
                "--transaction-state-log-num-partitions=4",
                "--transaction-max-timeout-ms=120000",
                "--metrics-interval-ms=0",
            ),
            env = emptyMap(),
        )
        runtime1.start()

        val topicId: UUID
        val txnPid: Long

        try {
            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", runtime1.boundPort).use { clientSock ->
                    val input = clientSock.openReadChannel()
                    val output = clientSock.openWriteChannel(autoFlush = true)

                    // 1. Verify ApiVersions (v4) advertises INIT_PRODUCER_ID (22), ADD_PARTITIONS_TO_TXN (24), END_TXN (26)
                    sendFrame(output) {
                        RequestHeader(ApiKey.API_VERSIONS.code, 4, CorrelationId(1), "txn-it").writeV2(this)
                        writeCompactString("koka-txn-test")
                        writeCompactString("1.0")
                        writeEmptyTagBuffer()
                    }
                    val verReader = BinaryReader(readFrame(input))
                    ResponseHeader.readV0(verReader)
                    assertEquals(ErrorCode.NONE.code, verReader.readInt16())
                    val advertised = verReader.readCompactArray {
                        val key = readInt16()
                        val min = readInt16()
                        val max = readInt16()
                        skipTagBuffer()
                        key to (min..max)
                    }.toMap()
                    assertTrue(4 in advertised.getValue(ApiKey.INIT_PRODUCER_ID.code))
                    assertTrue(3 in advertised.getValue(ApiKey.ADD_PARTITIONS_TO_TXN.code))
                    assertTrue(4 in advertised.getValue(ApiKey.ADD_PARTITIONS_TO_TXN.code))
                    assertTrue(4 in advertised.getValue(ApiKey.END_TXN.code))

                    // 2. Create target topic (2 partitions: 0 for transactional test, 1 for pure idempotent test)
                    sendFrame(output) {
                        RequestHeader(ApiKey.CREATE_TOPICS.code, 7, CorrelationId(2), "txn-it").writeV2(this)
                        writeCompactArray(listOf(topicName)) { name ->
                            writeCompactString(name)
                            writeInt32(2) // num_partitions
                            writeInt16(1) // replication_factor
                            writeCompactArray(emptyList<Unit>()) {} // assignments
                            writeCompactArray(emptyList<Unit>()) {} // configs
                            writeEmptyTagBuffer()
                        }
                        writeInt32(5_000)
                        writeBoolean(false)
                        writeEmptyTagBuffer()
                    }
                    val createReader = BinaryReader(readFrame(input))
                    ResponseHeader.readV1(createReader)
                    createReader.readInt32() // throttle
                    val created = createReader.readCompactArray {
                        val name = readCompactString()
                        val id = readUuid()
                        val err = readInt16()
                        readCompactNullableString()
                        readInt32()
                        readInt16()
                        readCompactArray { readCompactString(); readCompactNullableString(); readInt8(); readBoolean(); readBoolean(); skipTagBuffer() }
                        skipTagBuffer()
                        Triple(name, id, err)
                    }.single()
                    assertEquals(ErrorCode.NONE.code, created.third)
                    topicId = created.second

                    // 3. Pure Idempotent Producer on partition 1: deduplication + OUT_OF_ORDER + DUPLICATE_SEQUENCE_NUMBER
                    val idemInit = sendInitProducerId(input, output, correlationId = 3, transactionalId = null, timeoutMs = 0)
                    assertEquals(ErrorCode.NONE.code, idemInit.errorCode)

                    val idemBatch0 = encodeBatch(
                        records = listOf("id-0" to "p-0", "id-1" to "p-1"),
                        producerId = idemInit.producerId,
                        producerEpoch = idemInit.producerEpoch,
                        baseSequence = 0,
                        transactional = false,
                    )
                    val p0First = sendProduce(input, output, 4, null, topicName, 1, idemBatch0)
                    assertEquals(ErrorCode.NONE.code, p0First.errorCode)
                    assertEquals(0L, p0First.baseOffset)

                    // Retry identical batch -> ErrorCode.NONE with original baseOffset = 0, zero duplicate log growth!
                    val p0Retry = sendProduce(input, output, 5, null, topicName, 1, idemBatch0)
                    assertEquals(ErrorCode.NONE.code, p0Retry.errorCode)
                    assertEquals(0L, p0Retry.baseOffset)

                    val part1Fetch = sendFetch(input, output, 6, topicId, 1, fetchOffset = 0L, isolation = IsolationLevel.READ_UNCOMMITTED)
                    assertEquals(2L, part1Fetch.highWatermark)

                    // Out-of-order sequence gap (expected 2, sent 9) -> OUT_OF_ORDER_SEQUENCE_NUMBER (45)
                    val gapBatch = encodeBatch(listOf("gap" to "x"), idemInit.producerId, idemInit.producerEpoch, 9, false)
                    val pGap = sendProduce(input, output, 7, null, topicName, 1, gapBatch)
                    assertEquals(ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER.code, pGap.errorCode)

                    // Advance 5 more batches (seq 2..6) to evict seq 0..1 from 5-batch window, then resend batch0 -> DUPLICATE_SEQUENCE_NUMBER (46)
                    for (seq in 2..6) {
                        val nextB = encodeBatch(listOf("id-$seq" to "p-$seq"), idemInit.producerId, idemInit.producerEpoch, seq, false)
                        val res = sendProduce(input, output, 10 + seq, null, topicName, 1, nextB)
                        assertEquals(ErrorCode.NONE.code, res.errorCode)
                    }
                    val pStaleDup = sendProduce(input, output, 20, null, topicName, 1, idemBatch0)
                    assertEquals(ErrorCode.DUPLICATE_SEQUENCE_NUMBER.code, pStaleDup.errorCode)

                    // 4. Transactional Producer on partition 0: LSO retention, READ_COMMITTED long-poll wakeup, COMMIT & ABORT
                    val txnId = "e2e-transfer-producer"
                    val txnInit = sendInitProducerId(input, output, correlationId = 30, transactionalId = txnId, timeoutMs = 60_000)
                    assertEquals(ErrorCode.NONE.code, txnInit.errorCode)
                    assertEquals(0.toShort(), txnInit.producerEpoch)
                    txnPid = txnInit.producerId

                    // Producing before AddPartitionsToTxn is rejected with INVALID_TXN_STATE (48)
                    val prematureBatch = encodeBatch(listOf("tx1" to "v1"), txnPid, 0, 0, transactional = true)
                    val prematureRes = sendProduce(input, output, 31, txnId, topicName, 0, prematureBatch)
                    assertEquals(ErrorCode.INVALID_TXN_STATE.code, prematureRes.errorCode)

                    // AddPartitionsToTxn v3
                    val addV3Err = sendAddPartitionsToTxnV3(input, output, 32, txnId, txnPid, 0, topicName, 0)
                    assertEquals(ErrorCode.NONE.code, addV3Err)

                    // Produce 2 transactional records -> offsets [0, 1]
                    val tx1Batch = encodeBatch(
                        records = listOf("acc-A" to "-100", "acc-B" to "+100"),
                        producerId = txnPid,
                        producerEpoch = 0,
                        baseSequence = 0,
                        transactional = true,
                    )
                    val tx1Prod = sendProduce(input, output, 33, txnId, topicName, 0, tx1Batch)
                    assertEquals(ErrorCode.NONE.code, tx1Prod.errorCode)
                    assertEquals(0L, tx1Prod.baseOffset)

                    // While Txn #1 is OPEN:
                    // - READ_COMMITTED sees HW = 2, LSO = 0, and ZERO records!
                    val rcWhileOpen = sendFetch(
                        input,
                        output,
                        34,
                        topicId,
                        0,
                        fetchOffset = 0L,
                        isolation = IsolationLevel.READ_COMMITTED,
                        maxWaitMs = 0,
                        minBytes = 1,
                    )
                    assertEquals(2L, rcWhileOpen.highWatermark)
                    assertEquals(0L, rcWhileOpen.lastStableOffset)
                    assertEquals(0, assertNotNull(rcWhileOpen.recordsBytes).size)

                    // - READ_UNCOMMITTED sees HW = 2, LSO = 0, and BOTH uncommitted records immediately!
                    val ruWhileOpen = sendFetch(
                        input,
                        output,
                        35,
                        topicId,
                        0,
                        fetchOffset = 0L,
                        isolation = IsolationLevel.READ_UNCOMMITTED,
                        maxWaitMs = 0,
                        minBytes = 1,
                    )
                    assertEquals(2L, ruWhileOpen.highWatermark)
                    assertEquals(0L, ruWhileOpen.lastStableOffset)
                    val ruBatches = RecordBatchCodec.decodeAllBatches(assertNotNull(ruWhileOpen.recordsBytes))
                    assertEquals(listOf("-100", "+100"), ruBatches.flatMap { it.records }.map { it.value?.decodeToString() })

                    // Launch concurrent READ_COMMITTED long-polling consumer on a second TCP socket waiting for EndTxn!
                    val waitingConsumerDeferred = async {
                        aSocket(selector).tcp().connect("127.0.0.1", runtime1.boundPort).use { consumerSock ->
                            val cIn = consumerSock.openReadChannel()
                            val cOut = consumerSock.openWriteChannel(autoFlush = true)
                            sendFetch(
                                cIn,
                                cOut,
                                correlationId = 100,
                                topicId = topicId,
                                partitionIndex = 0,
                                fetchOffset = 0L,
                                isolation = IsolationLevel.READ_COMMITTED,
                                maxWaitMs = 3_000,
                                minBytes = 1,
                            )
                        }
                    }

                    delay(60)
                    // Commit Txn #1 via EndTxn (committed = true) -> appends COMMIT control batch at offset 2, wakes long-poll!
                    val commit1Err = sendEndTxn(input, output, 36, txnId, txnPid, 0, committed = true)
                    assertEquals(ErrorCode.NONE.code, commit1Err)

                    val wokenFetch = waitingConsumerDeferred.await()
                    assertEquals(3L, wokenFetch.highWatermark)
                    assertEquals(3L, wokenFetch.lastStableOffset)
                    assertTrue(wokenFetch.abortedTransactions.isEmpty())
                    val wokenBatches = RecordBatchCodec.decodeAllBatches(assertNotNull(wokenFetch.recordsBytes))
                    assertTrue(wokenBatches.last().isControlBatch)
                    assertEquals(
                        ControlRecordType.COMMIT,
                        ControlRecordType.decodeKey(wokenBatches.last().records.single().key),
                    )
                    val visibleAfterCommit1 = TransactionReadFilter.extractVisibleRecords(
                        batches = wokenBatches,
                        abortedTransactions = wokenFetch.abortedTransactions,
                    )
                    assertEquals(listOf("-100", "+100"), visibleAfterCommit1.map { it.value?.decodeToString() })

                    // 5. Start Txn #2 (via AddPartitionsToTxn v4), produce offsets [3, 4], and ABORT it (ABORT marker at offset 5)
                    val addV4Err = sendAddPartitionsToTxnV4(input, output, 40, txnId, txnPid, 0, topicName, 0)
                    assertEquals(ErrorCode.NONE.code, addV4Err)

                    val tx2AbortedBatch = encodeBatch(
                        records = listOf("acc-A" to "-9999", "acc-B" to "+9999"),
                        producerId = txnPid,
                        producerEpoch = 0,
                        baseSequence = 2,
                        transactional = true,
                    )
                    val tx2Prod = sendProduce(input, output, 41, txnId, topicName, 0, tx2AbortedBatch)
                    assertEquals(ErrorCode.NONE.code, tx2Prod.errorCode)
                    assertEquals(3L, tx2Prod.baseOffset)

                    val abort2Err = sendEndTxn(input, output, 42, txnId, txnPid, 0, committed = false)
                    assertEquals(ErrorCode.NONE.code, abort2Err)

                    // 6. Start Txn #3, produce offset [6], and COMMIT it (COMMIT marker at offset 7)
                    assertEquals(ErrorCode.NONE.code, sendAddPartitionsToTxnV3(input, output, 43, txnId, txnPid, 0, topicName, 0))
                    val tx3CommittedBatch = encodeBatch(
                        records = listOf("acc-C" to "+250"),
                        producerId = txnPid,
                        producerEpoch = 0,
                        baseSequence = 4,
                        transactional = true,
                    )
                    val tx3Prod = sendProduce(input, output, 44, txnId, topicName, 0, tx3CommittedBatch)
                    assertEquals(ErrorCode.NONE.code, tx3Prod.errorCode)
                    assertEquals(6L, tx3Prod.baseOffset)
                    assertEquals(ErrorCode.NONE.code, sendEndTxn(input, output, 45, txnId, txnPid, 0, committed = true))

                    // Fetch full stream [0..8) in READ_COMMITTED -> reports aborted_transactions = [(txnPid, 3)]
                    val fullRcFetch = sendFetch(
                        input,
                        output,
                        46,
                        topicId,
                        0,
                        fetchOffset = 0L,
                        isolation = IsolationLevel.READ_COMMITTED,
                    )
                    assertEquals(8L, fullRcFetch.highWatermark)
                    assertEquals(8L, fullRcFetch.lastStableOffset)
                    assertEquals(
                        listOf(AbortedTransactionEntry(producerId = txnPid, firstOffset = 3L)),
                        fullRcFetch.abortedTransactions,
                    )
                    val allRcBatches = RecordBatchCodec.decodeAllBatches(assertNotNull(fullRcFetch.recordsBytes))
                    val finalVisibleRecords = TransactionReadFilter.extractVisibleRecords(
                        batches = allRcBatches,
                        abortedTransactions = fullRcFetch.abortedTransactions,
                    )
                    // Aborted [-9999, +9999] and control markers are completely filtered; only committed records survive!
                    assertEquals(
                        listOf("-100", "+100", "+250"),
                        finalVisibleRecords.map { it.value?.decodeToString() },
                    )

                    // Direct external Produce to __transaction_state is rejected with INVALID_TOPIC_EXCEPTION (17)
                    val internalTamper = sendProduce(
                        input,
                        output,
                        47,
                        null,
                        "__transaction_state",
                        0,
                        encodeBatch(listOf("x" to "y"), -1L, -1, -1, false),
                    )
                    assertEquals(ErrorCode.INVALID_TOPIC_EXCEPTION.code, internalTamper.errorCode)
                }
            }
        } finally {
            runtime1.shutdown()
        }

        // ==================== PHASE 2: Restart Broker on Same LogDir and Verify Durable __transaction_state Replay ====================
        val runtime2 = BrokerRuntime.bootstrap(
            args = arrayOf(
                "--broker-id=0",
                "--port=0",
                "--log-dirs=$tempDir",
                "--flush-on-produce=true",
                "--transaction-state-log-num-partitions=4",
                "--metrics-interval-ms=0",
            ),
            env = emptyMap(),
        )
        runtime2.start()

        try {
            assertNotNull(runtime2.metadata.getTopic(TopicName("__transaction_state")))

            ActorSelectorManager(Dispatchers.IO).use { selector ->
                aSocket(selector).tcp().connect("127.0.0.1", runtime2.boundPort).use { sock ->
                    val input = sock.openReadChannel()
                    val output = sock.openWriteChannel(autoFlush = true)

                    // Re-initializing existing transactional.id after restart keeps same producerId and bumps epoch 0 -> 1!
                    val reInit = sendInitProducerId(
                        input,
                        output,
                        correlationId = 200,
                        transactionalId = "e2e-transfer-producer",
                        timeoutMs = 60_000,
                    )
                    assertEquals(ErrorCode.NONE.code, reInit.errorCode)
                    assertEquals(txnPid, reInit.producerId)
                    assertEquals(1.toShort(), reInit.producerEpoch)

                    // Aborted transactions index replayed from disk still reports aborted offset 3 in READ_COMMITTED!
                    val postRestartFetch = sendFetch(
                        input,
                        output,
                        correlationId = 201,
                        topicId = topicId,
                        partitionIndex = 0,
                        fetchOffset = 0L,
                        isolation = IsolationLevel.READ_COMMITTED,
                    )
                    assertEquals(8L, postRestartFetch.highWatermark)
                    assertEquals(8L, postRestartFetch.lastStableOffset)
                    assertEquals(
                        listOf(AbortedTransactionEntry(producerId = txnPid, firstOffset = 3L)),
                        postRestartFetch.abortedTransactions,
                    )
                }
            }
        } finally {
            runtime2.shutdown()
        }
    }

    private data class InitPidWireResult(
        val errorCode: Short,
        val producerId: Long,
        val producerEpoch: Short,
    )

    private data class ProducePartitionWireResult(
        val errorCode: Short,
        val baseOffset: Long,
        val logStartOffset: Long,
    )

    private class FetchPartitionWireResult(
        val errorCode: Short,
        val highWatermark: Long,
        val lastStableOffset: Long,
        val abortedTransactions: List<AbortedTransactionEntry>,
        val recordsBytes: ByteArray?,
    )

    private suspend fun sendInitProducerId(
        input: ByteReadChannel,
        output: ByteWriteChannel,
        correlationId: Int,
        transactionalId: String?,
        timeoutMs: Int,
    ): InitPidWireResult {
        sendFrame(output) {
            RequestHeader(ApiKey.INIT_PRODUCER_ID.code, 4, CorrelationId(correlationId), "txn-it").writeV2(this)
            writeCompactNullableString(transactionalId)
            writeInt32(timeoutMs)
            writeInt64(-1L) // expected producer_id
            writeInt16((-1).toShort()) // expected producer_epoch
            writeEmptyTagBuffer()
        }
        val reader = BinaryReader(readFrame(input))
        assertEquals(CorrelationId(correlationId), ResponseHeader.readV1(reader).correlationId)
        reader.readInt32() // throttle_time_ms
        val err = reader.readInt16()
        val pid = reader.readInt64()
        val epoch = reader.readInt16()
        reader.skipTagBuffer()
        return InitPidWireResult(err, pid, epoch)
    }

    private suspend fun sendAddPartitionsToTxnV3(
        input: ByteReadChannel,
        output: ByteWriteChannel,
        correlationId: Int,
        transactionalId: String,
        producerId: Long,
        producerEpoch: Short,
        topic: String,
        partition: Int,
    ): Short {
        sendFrame(output) {
            RequestHeader(ApiKey.ADD_PARTITIONS_TO_TXN.code, 3, CorrelationId(correlationId), "txn-it").writeV2(this)
            writeCompactString(transactionalId)
            writeInt64(producerId)
            writeInt16(producerEpoch)
            writeCompactArray(listOf(topic)) { tName ->
                writeCompactString(tName)
                writeCompactArray(listOf(partition)) { writeInt32(it) }
                writeEmptyTagBuffer()
            }
            writeEmptyTagBuffer()
        }
        val reader = BinaryReader(readFrame(input))
        assertEquals(CorrelationId(correlationId), ResponseHeader.readV1(reader).correlationId)
        reader.readInt32() // throttle_time_ms
        val partError = reader.readCompactArray {
            readCompactString()
            val errs = readCompactArray {
                readInt32()
                val code = readInt16()
                skipTagBuffer()
                code
            }
            skipTagBuffer()
            errs.single()
        }.single()
        reader.skipTagBuffer()
        return partError
    }

    private suspend fun sendAddPartitionsToTxnV4(
        input: ByteReadChannel,
        output: ByteWriteChannel,
        correlationId: Int,
        transactionalId: String,
        producerId: Long,
        producerEpoch: Short,
        topic: String,
        partition: Int,
    ): Short {
        sendFrame(output) {
            RequestHeader(ApiKey.ADD_PARTITIONS_TO_TXN.code, 4, CorrelationId(correlationId), "txn-it").writeV2(this)
            writeCompactArray(listOf(Unit)) {
                writeCompactString(transactionalId)
                writeInt64(producerId)
                writeInt16(producerEpoch)
                writeBoolean(false) // verify_only
                writeCompactArray(listOf(topic)) { tName ->
                    writeCompactString(tName)
                    writeCompactArray(listOf(partition)) { writeInt32(it) }
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writeEmptyTagBuffer()
        }
        val reader = BinaryReader(readFrame(input))
        assertEquals(CorrelationId(correlationId), ResponseHeader.readV1(reader).correlationId)
        reader.readInt32() // throttle_time_ms
        val topErr = reader.readInt16()
        assertEquals(ErrorCode.NONE.code, topErr)
        val partErr = reader.readCompactArray {
            readCompactString() // transactional_id
            val topicErr = readCompactArray {
                readCompactString()
                val pErr = readCompactArray {
                    readInt32()
                    val code = readInt16()
                    skipTagBuffer()
                    code
                }
                skipTagBuffer()
                pErr.single()
            }.single()
            skipTagBuffer()
            topicErr
        }.single()
        reader.skipTagBuffer()
        return partErr
    }

    private suspend fun sendEndTxn(
        input: ByteReadChannel,
        output: ByteWriteChannel,
        correlationId: Int,
        transactionalId: String,
        producerId: Long,
        producerEpoch: Short,
        committed: Boolean,
    ): Short {
        sendFrame(output) {
            RequestHeader(ApiKey.END_TXN.code, 4, CorrelationId(correlationId), "txn-it").writeV2(this)
            writeCompactString(transactionalId)
            writeInt64(producerId)
            writeInt16(producerEpoch)
            writeBoolean(committed)
            writeEmptyTagBuffer()
        }
        val reader = BinaryReader(readFrame(input))
        assertEquals(CorrelationId(correlationId), ResponseHeader.readV1(reader).correlationId)
        reader.readInt32() // throttle_time_ms
        val err = reader.readInt16()
        reader.skipTagBuffer()
        return err
    }

    private suspend fun sendProduce(
        input: ByteReadChannel,
        output: ByteWriteChannel,
        correlationId: Int,
        transactionalId: String?,
        topic: String,
        partitionIndex: Int,
        batchBytes: ByteArray,
    ): ProducePartitionWireResult {
        sendFrame(output) {
            RequestHeader(ApiKey.PRODUCE.code, 11, CorrelationId(correlationId), "txn-it").writeV2(this)
            writeCompactNullableString(transactionalId)
            writeInt16((-1).toShort()) // acks = -1
            writeInt32(5_000)
            writeCompactArray(listOf(topic)) { tName ->
                writeCompactString(tName)
                writeCompactArray(listOf(partitionIndex)) { pIdx ->
                    writeInt32(pIdx)
                    writeCompactNullableBytes(batchBytes)
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writeEmptyTagBuffer()
        }
        val reader = BinaryReader(readFrame(input))
        assertEquals(CorrelationId(correlationId), ResponseHeader.readV1(reader).correlationId)
        val res = reader.readCompactArray {
            readCompactString()
            val part = readCompactArray {
                readInt32()
                val err = readInt16()
                val baseOffset = readInt64()
                readInt64() // log_append_time_ms
                val logStart = readInt64()
                readCompactArray { readInt32(); readCompactNullableString(); skipTagBuffer() }
                readCompactNullableString()
                skipTagBuffer()
                ProducePartitionWireResult(err, baseOffset, logStart)
            }.single()
            skipTagBuffer()
            part
        }.single()
        reader.readInt32() // throttle_time_ms
        reader.skipTagBuffer()
        return res
    }

    private suspend fun sendFetch(
        input: ByteReadChannel,
        output: ByteWriteChannel,
        correlationId: Int,
        topicId: UUID,
        partitionIndex: Int,
        fetchOffset: Long,
        isolation: IsolationLevel,
        maxWaitMs: Int = 0,
        minBytes: Int = 1,
    ): FetchPartitionWireResult {
        sendFrame(output) {
            RequestHeader(ApiKey.FETCH.code, 16, CorrelationId(correlationId), "txn-it").writeV2(this)
            writeInt32(maxWaitMs)
            writeInt32(minBytes)
            writeInt32(1_048_576)
            writeInt8(isolation.code)
            writeInt32(0) // session_id
            writeInt32(-1) // session_epoch
            writeCompactArray(listOf(topicId)) { id ->
                writeUuid(id)
                writeCompactArray(listOf(partitionIndex)) { pIdx ->
                    writeInt32(pIdx)
                    writeInt32(-1) // current_leader_epoch
                    writeInt64(fetchOffset)
                    writeInt32(-1) // last_fetched_epoch
                    writeInt64(-1L) // log_start_offset
                    writeInt32(1_048_576) // partition_max_bytes
                    writeEmptyTagBuffer()
                }
                writeEmptyTagBuffer()
            }
            writeCompactArray(emptyList<Unit>()) {} // forgotten_topics_data
            writeCompactString("") // rack_id
            writeEmptyTagBuffer()
        }
        val reader = BinaryReader(readFrame(input))
        assertEquals(CorrelationId(correlationId), ResponseHeader.readV1(reader).correlationId)
        reader.readInt32() // throttle_time_ms
        assertEquals(ErrorCode.NONE.code, reader.readInt16())
        reader.readInt32() // session_id
        val partRes = reader.readCompactArray {
            readUuid()
            val p = readCompactArray {
                readInt32()
                val err = readInt16()
                val hw = readInt64()
                val lso = readInt64()
                readInt64() // log_start_offset
                val aborted = readCompactNullableArray {
                    val pid = readInt64()
                    val firstOff = readInt64()
                    skipTagBuffer()
                    AbortedTransactionEntry(pid, firstOff)
                }.orEmpty()
                readInt32() // preferred_read_replica
                val records = readCompactNullableBytes()
                skipTagBuffer()
                FetchPartitionWireResult(err, hw, lso, aborted, records)
            }.single()
            skipTagBuffer()
            p
        }.single()
        reader.skipTagBuffer()
        return partRes
    }

    private fun encodeBatch(
        records: List<Pair<String, String>>,
        producerId: Long,
        producerEpoch: Short,
        baseSequence: Int,
        transactional: Boolean,
    ): ByteArray = RecordBatchCodec.encodeBatch(
        records = records.mapIndexed { idx, (k, v) ->
            RecordEntry(
                key = k.encodeToByteArray(),
                value = v.encodeToByteArray(),
                offsetDelta = idx,
            )
        },
        attributes = if (transactional) RecordBatchCodec.IS_TRANSACTIONAL_MASK.toShort() else 0,
        baseTimestamp = 1_700_000_000_000L,
        producerId = producerId,
        producerEpoch = producerEpoch,
        baseSequence = baseSequence,
    )

    private suspend fun sendFrame(output: ByteWriteChannel, block: BinaryWriter.() -> Unit) {
        val bytes = BinaryWriter().apply {
            writeSizePrefixed(block)
        }.toByteArray()
        output.writeFully(bytes, 0, bytes.size)
    }

    private suspend fun readFrame(input: ByteReadChannel): ByteArray {
        val size = input.readInt()
        val payload = ByteArray(size)
        input.readFully(payload, 0, size)
        return payload
    }
}
