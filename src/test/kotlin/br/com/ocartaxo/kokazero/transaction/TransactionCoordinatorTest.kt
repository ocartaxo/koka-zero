package br.com.ocartaxo.kokazero.transaction

import br.com.ocartaxo.kokazero.config.CleanupPolicy
import br.com.ocartaxo.kokazero.metadata.ClusterMetadata
import br.com.ocartaxo.kokazero.metadata.PartitionMetadata
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import br.com.ocartaxo.kokazero.storage.BatchAppendRejectedException
import br.com.ocartaxo.kokazero.storage.LogCleaner
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.ProducerFloorStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RecordEntry
import br.com.ocartaxo.kokazero.storage.TestLogFixtures
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Files
import java.nio.file.Path
import java.time.Clock
import java.time.Instant
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

@OptIn(ExperimentalCoroutinesApi::class)
class TransactionCoordinatorTest {

    @Test
    fun `allocates monotonic producer IDs bumps transactional epochs fences zombies and persists across restarts`(
        @TempDir tempDir: Path,
    ) = runTest {
        val ioDispatcher = StandardTestDispatcher(testScheduler)
        val clock = MutableTestClock(1_000_000L)
        val topic = TopicName("orders")
        val tp = TopicPartition(topic, PartitionId(0))

        val store1 = PartitionLogStore(logDir = tempDir, flushOnProduce = true, ioDispatcher = ioDispatcher, clock = clock)
        val meta1 = ClusterMetadata(store1).also { it.initialize() }
        registerSinglePartitionTopic(meta1, topic)

        val coord1 = TransactionCoordinator(
            clusterMetadata = meta1,
            logStore = store1,
            transactionStateNumPartitions = 4,
            maxTransactionTimeoutMs = 60_000,
            timeoutSweepIntervalMs = 0L,
            clock = clock,
        )
        coord1.initialize()

        // Invalid timeout bounds rejected
        assertEquals(
            ErrorCode.INVALID_TRANSACTION_TIMEOUT,
            coord1.initProducerId("txn-bad-timeout", transactionTimeoutMs = 0).errorCode,
        )
        assertEquals(
            ErrorCode.INVALID_TRANSACTION_TIMEOUT,
            coord1.initProducerId("txn-bad-timeout", transactionTimeoutMs = 60_001).errorCode,
        )

        // Idempotent (non-transactional) monotonic allocation
        val idem1 = coord1.initProducerId(transactionalIdRaw = null, transactionTimeoutMs = 0)
        val idem2 = coord1.initProducerId(transactionalIdRaw = null, transactionTimeoutMs = 0)
        assertEquals(ErrorCode.NONE, idem1.errorCode)
        assertEquals(ErrorCode.NONE, idem2.errorCode)
        assertTrue(idem2.producerId > idem1.producerId)
        assertEquals(0.toShort(), idem1.producerEpoch)

        // Transactional registration + open transaction fenced by re-init
        val txnInit0 = coord1.initProducerId(transactionalIdRaw = "txn-alpha", transactionTimeoutMs = 30_000)
        assertEquals(ErrorCode.NONE, txnInit0.errorCode)
        assertEquals(0.toShort(), txnInit0.producerEpoch)

        val addOut = coord1.addPartitionsToTxn(
            transactionalIdRaw = "txn-alpha",
            producerId = txnInit0.producerId,
            producerEpoch = txnInit0.producerEpoch,
            partitions = listOf(tp),
        )
        assertEquals(ErrorCode.NONE, addOut.partitionErrors[tp])

        // Write 1 uncommitted batch -> LSO held at 0 while HW = 1
        coord1.appendProducedRecords(
            transactionalIdRaw = "txn-alpha",
            topic = topic,
            partition = PartitionId(0),
            rawRecordsBytes = encodeIdempotentBatch(
                records = listOf("k0" to "uncommitted-zombie"),
                producerId = txnInit0.producerId,
                producerEpoch = txnInit0.producerEpoch,
                baseSequence = 0,
                transactional = true,
            ),
        )
        assertEquals(LogOffset(0L), coord1.lastStableOffset(tp, LogOffset(1L)))

        // Re-initializing same transactional.id bumps epoch to 1 and aborts the ongoing epoch-0 transaction!
        val txnInit1 = coord1.initProducerId(transactionalIdRaw = "txn-alpha", transactionTimeoutMs = 30_000)
        assertEquals(ErrorCode.NONE, txnInit1.errorCode)
        assertEquals(txnInit0.producerId, txnInit1.producerId)
        assertEquals(1.toShort(), txnInit1.producerEpoch)

        // LSO immediately released to new HW (2 = 1 data record + 1 ABORT control marker) and aborted index populated
        val hwAfterFence = store1.nextOffset(topic, PartitionId(0))
        assertEquals(LogOffset(2L), hwAfterFence)
        assertEquals(LogOffset(2L), coord1.lastStableOffset(tp, hwAfterFence))
        assertEquals(
            listOf(AbortedTransactionEntry(producerId = txnInit0.producerId, firstOffset = 0L)),
            coord1.abortedTransactions(tp, LogOffset(0L), hwAfterFence),
        )

        // Old epoch 0 is fenced on AddPartitionsToTxn
        val zombieAdd = coord1.addPartitionsToTxn(
            transactionalIdRaw = "txn-alpha",
            producerId = txnInit0.producerId,
            producerEpoch = 0,
            partitions = listOf(tp),
        )
        assertEquals(ErrorCode.INVALID_PRODUCER_EPOCH, zombieAdd.partitionErrors[tp])

        // Simulate broker restart on the same directory
        val store2 = PartitionLogStore(logDir = tempDir, flushOnProduce = true, ioDispatcher = ioDispatcher, clock = clock)
        store2.initialize()
        val meta2 = ClusterMetadata(store2).also { it.initialize() }
        val coord2 = TransactionCoordinator(
            clusterMetadata = meta2,
            logStore = store2,
            transactionStateNumPartitions = 4,
            maxTransactionTimeoutMs = 60_000,
            timeoutSweepIntervalMs = 0L,
            clock = clock,
        )
        coord2.initialize()

        val snap = assertNotNull(coord2.snapshotTransaction(TransactionalId("txn-alpha")))
        assertEquals(txnInit1.producerId, snap.producerId)
        assertEquals(1.toShort(), snap.producerEpoch)
        assertEquals(TransactionState.COMPLETE_ABORT, snap.state)

        // Next allocated PID after restart never collides with pre-restart block
        val postRestartPid = coord2.initProducerId(transactionalIdRaw = null, transactionTimeoutMs = 0)
        assertTrue(postRestartPid.producerId > txnInit1.producerId)

        // Replayed aborted transaction index survives restart
        assertEquals(
            listOf(AbortedTransactionEntry(producerId = txnInit0.producerId, firstOffset = 0L)),
            coord2.abortedTransactions(tp, LogOffset(0L), hwAfterFence),
        )
    }

    @Test
    fun `enforces 5-batch idempotent deduplication OUT_OF_ORDER_SEQUENCE_NUMBER DUPLICATE_SEQUENCE_NUMBER and wraparound`(
        @TempDir tempDir: Path,
    ) = runTest {
        val ioDispatcher = StandardTestDispatcher(testScheduler)
        val store = PartitionLogStore(logDir = tempDir, flushOnProduce = true, ioDispatcher = ioDispatcher)
        val meta = ClusterMetadata(store).also { it.initialize() }
        val topic = TopicName("payments")
        registerSinglePartitionTopic(meta, topic)

        val coord = TransactionCoordinator(
            clusterMetadata = meta,
            logStore = store,
            timeoutSweepIntervalMs = 0L,
        )
        coord.initialize()

        val init = coord.initProducerId(transactionalIdRaw = null, transactionTimeoutMs = 0)
        val pid = init.producerId
        val epoch = init.producerEpoch

        // 1. First batch with non-zero baseSequence -> OUT_OF_ORDER_SEQUENCE_NUMBER
        val firstNonZeroEx = assertFailsWith<BatchAppendRejectedException> {
            coord.appendProducedRecords(
                transactionalIdRaw = null,
                topic = topic,
                partition = PartitionId(0),
                rawRecordsBytes = encodeIdempotentBatch(
                    records = listOf("k" to "v"),
                    producerId = pid,
                    producerEpoch = epoch,
                    baseSequence = 1,
                ),
            )
        }
        assertEquals(ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER, firstNonZeroEx.errorCode)

        // 2. Append 6 sequential batches: seq [0..1], [2], [3], [4], [5], [6]
        val batch0Bytes = encodeIdempotentBatch(
            records = listOf("k0" to "v0", "k1" to "v1"),
            producerId = pid,
            producerEpoch = epoch,
            baseSequence = 0,
        )
        val res0 = coord.appendProducedRecords(null, topic, PartitionId(0), batch0Bytes)
        assertEquals(LogOffset(0L), res0.baseOffset)
        assertFalse(res0.deduplicated)

        // Exact retry of batch0 right away -> deduplicated without advancing nextOffset!
        val dup0 = coord.appendProducedRecords(null, topic, PartitionId(0), batch0Bytes)
        assertEquals(LogOffset(0L), dup0.baseOffset)
        assertTrue(dup0.deduplicated)
        assertEquals(LogOffset(2L), store.nextOffset(topic, PartitionId(0)))

        // Sequence gap (expected 2, sent 4) -> OUT_OF_ORDER_SEQUENCE_NUMBER
        val gapEx = assertFailsWith<BatchAppendRejectedException> {
            coord.appendProducedRecords(
                transactionalIdRaw = null,
                topic = topic,
                partition = PartitionId(0),
                rawRecordsBytes = encodeIdempotentBatch(
                    records = listOf("kgap" to "vgap"),
                    producerId = pid,
                    producerEpoch = epoch,
                    baseSequence = 4,
                ),
            )
        }
        assertEquals(ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER, gapEx.errorCode)

        // Append 5 more batches (seq 2, 3, 4, 5, 6) so seq 0..1 is evicted from the 5-batch window (retained: 2, 3, 4, 5, 6)
        var lastSeq6Bytes = ByteArray(0)
        for (seq in 2..6) {
            val bytes = encodeIdempotentBatch(
                records = listOf("k$seq" to "v$seq"),
                producerId = pid,
                producerEpoch = epoch,
                baseSequence = seq,
            )
            if (seq == 6) lastSeq6Bytes = bytes
            val res = coord.appendProducedRecords(null, topic, PartitionId(0), bytes)
            assertFalse(res.deduplicated)
        }
        assertEquals(LogOffset(7L), store.nextOffset(topic, PartitionId(0)))

        // Retry within retained 5-batch window (seq 6) -> still deduplicated cleanly with original baseOffset = 6!
        val dup6 = coord.appendProducedRecords(null, topic, PartitionId(0), lastSeq6Bytes)
        assertEquals(LogOffset(6L), dup6.baseOffset)
        assertTrue(dup6.deduplicated)
        assertEquals(LogOffset(7L), store.nextOffset(topic, PartitionId(0)))

        // Retry of evicted batch0 (seq 0..1 < oldest retained seq 2) -> DUPLICATE_SEQUENCE_NUMBER (46)!
        val staleDupEx = assertFailsWith<BatchAppendRejectedException> {
            coord.appendProducedRecords(null, topic, PartitionId(0), batch0Bytes)
        }
        assertEquals(ErrorCode.DUPLICATE_SEQUENCE_NUMBER, staleDupEx.errorCode)

        // Verify Int.MAX_VALUE -> 0 sequence arithmetic wrap-around helper
        assertEquals(0, TransactionCoordinator.addSequence(Int.MAX_VALUE, 1))
        assertTrue(TransactionCoordinator.isSequenceBefore(Int.MAX_VALUE - 2, 1))
    }

    @Test
    fun `aborts timed-out ongoing transactions automatically via timeout sweep`(
        @TempDir tempDir: Path,
    ) = runTest {
        val ioDispatcher = StandardTestDispatcher(testScheduler)
        val clock = MutableTestClock(5_000_000L)
        val store = PartitionLogStore(logDir = tempDir, flushOnProduce = true, ioDispatcher = ioDispatcher, clock = clock)
        val meta = ClusterMetadata(store).also { it.initialize() }
        val topic = TopicName("inventory")
        val tp = TopicPartition(topic, PartitionId(0))
        registerSinglePartitionTopic(meta, topic)

        val coord = TransactionCoordinator(
            clusterMetadata = meta,
            logStore = store,
            maxTransactionTimeoutMs = 10_000,
            timeoutSweepIntervalMs = 0L,
            clock = clock,
        )
        coord.initialize()

        val init = coord.initProducerId("txn-expiring", transactionTimeoutMs = 2_000)
        coord.addPartitionsToTxn("txn-expiring", init.producerId, init.producerEpoch, listOf(tp))
        coord.appendProducedRecords(
            transactionalIdRaw = "txn-expiring",
            topic = topic,
            partition = PartitionId(0),
            rawRecordsBytes = encodeIdempotentBatch(
                records = listOf("sku-1" to "reserved"),
                producerId = init.producerId,
                producerEpoch = init.producerEpoch,
                baseSequence = 0,
                transactional = true,
            ),
        )

        assertEquals(LogOffset(0L), coord.lastStableOffset(tp, LogOffset(1L)))

        // Before timeout: sweep aborts 0 transactions
        clock.advanceMs(1_500L)
        assertEquals(0, coord.abortTimedOutTransactions(clock.millis()))
        assertEquals(LogOffset(0L), coord.lastStableOffset(tp, LogOffset(1L)))

        // Past 2_000 ms timeout: sweep aborts transaction, bumps epoch, writes ABORT marker, and releases LSO!
        clock.advanceMs(1_000L)
        assertEquals(1, coord.abortTimedOutTransactions(clock.millis()))

        val hw = store.nextOffset(topic, PartitionId(0))
        assertEquals(LogOffset(2L), hw)
        assertEquals(LogOffset(2L), coord.lastStableOffset(tp, hw))
        val snap = assertNotNull(coord.snapshotTransaction(TransactionalId("txn-expiring")))
        assertEquals(TransactionState.COMPLETE_ABORT, snap.state)
        assertEquals(1.toShort(), snap.producerEpoch)
    }

    @Test
    fun `persists producer-floors bin on retention deletion and recovers epochs 5-batch dedup and cross-segment aborted txns via sum`(
        @TempDir tempDir: Path,
    ) = runTest {
        val ioDispatcher = StandardTestDispatcher(testScheduler)
        val clock = MutableTestClock(8_000_000L)
        val sampleBatch = encodeIdempotentBatch(
            records = listOf("k-00" to "payload-0000"),
            producerId = 1L,
            producerEpoch = 0,
            baseSequence = 0,
        )
        // ~2 single-record batches per segment so rotations occur frequently
        val segmentBytes = sampleBatch.size * 2 + 12
        val topic = TopicName("floors-orders")
        val tp = TopicPartition(topic, PartitionId(0))

        val store1 = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = 0,
            ioDispatcher = ioDispatcher,
            clock = clock,
        )
        val meta1 = ClusterMetadata(store1).also { it.initialize() }
        registerSinglePartitionTopic(meta1, topic)

        val coord1 = TransactionCoordinator(
            clusterMetadata = meta1,
            logStore = store1,
            timeoutSweepIntervalMs = 0L,
            clock = clock,
        )
        coord1.initialize()

        // 1. Producer A (idempotent) writes 6 sequential batches (seq 0..5) across rotated segments [0..5]
        val pidA = coord1.initProducerId(transactionalIdRaw = null, transactionTimeoutMs = 0)
        var pidASeq5Bytes = ByteArray(0)
        var pidASeq0Bytes = ByteArray(0)
        for (seq in 0..5) {
            val batch = encodeIdempotentBatch(
                records = listOf("pa-$seq" to "val-a-$seq"),
                producerId = pidA.producerId,
                producerEpoch = pidA.producerEpoch,
                baseSequence = seq,
            )
            if (seq == 0) pidASeq0Bytes = batch
            if (seq == 5) pidASeq5Bytes = batch
            coord1.appendProducedRecords(null, topic, PartitionId(0), batch)
        }

        // 2. Transactional producer B registers (epoch 0), bumps to epoch 1, writes seq 0, and commits
        coord1.initProducerId(transactionalIdRaw = "txn-floor", transactionTimeoutMs = 20_000)
        val txnB = coord1.initProducerId(transactionalIdRaw = "txn-floor", transactionTimeoutMs = 20_000)
        assertEquals(1.toShort(), txnB.producerEpoch)
        coord1.addPartitionsToTxn("txn-floor", txnB.producerId, txnB.producerEpoch, listOf(tp))
        coord1.appendProducedRecords(
            transactionalIdRaw = "txn-floor",
            topic = topic,
            partition = PartitionId(0),
            rawRecordsBytes = encodeIdempotentBatch(
                records = listOf("tb-0" to "committed-v0"),
                producerId = txnB.producerId,
                producerEpoch = txnB.producerEpoch,
                baseSequence = 0,
                transactional = true,
            ),
        )
        assertEquals(ErrorCode.NONE, coord1.endTxn("txn-floor", txnB.producerId, txnB.producerEpoch, committed = true).errorCode)

        // 3. Append non-idempotent filler records to push Producer A & Transactional B completely into old closed segments,
        // then run LogCleaner size retention so ALL segments containing Producer A & Transactional B are deleted!
        repeat(4) { idx ->
            store1.append(topic, PartitionId(0), TestLogFixtures.singleRecordBatch(key = "filler-$idx", value = "f-$idx"))
        }

        // Also create a cross-segment ABORTED transaction spanning two surviving closed segments!
        val txnCross = coord1.initProducerId(transactionalIdRaw = "txn-cross-abort", transactionTimeoutMs = 20_000)
        coord1.addPartitionsToTxn("txn-cross-abort", txnCross.producerId, txnCross.producerEpoch, listOf(tp))
        val crossStartAppend = coord1.appendProducedRecords(
            transactionalIdRaw = "txn-cross-abort",
            topic = topic,
            partition = PartitionId(0),
            rawRecordsBytes = encodeIdempotentBatch(
                records = listOf("cross-k1" to "aborted-across-seg"),
                producerId = txnCross.producerId,
                producerEpoch = txnCross.producerEpoch,
                baseSequence = 0,
                transactional = true,
            ),
        )
        // Force segment rotation before aborting so firstOffset and ABORT marker live in DIFFERENT segments!
        repeat(2) { idx ->
            store1.append(topic, PartitionId(0), TestLogFixtures.singleRecordBatch(key = "mid-$idx", value = "m-$idx"))
        }
        assertEquals(
            ErrorCode.NONE,
            coord1.endTxn("txn-cross-abort", txnCross.producerId, txnCross.producerEpoch, committed = false).errorCode,
        )
        // Roll the ABORT marker segment into a closed .sum segment as well
        repeat(2) { idx ->
            store1.append(topic, PartitionId(0), TestLogFixtures.singleRecordBatch(key = "tail-$idx", value = "t-$idx"))
        }

        // Delete older closed segments up to crossStartAppend so pidA & txnB segments are physically removed from disk
        val cleaner = LogCleaner(
            logStore = store1,
            retentionMs = -1L,
            retentionBytes = (sampleBatch.size * 6).toLong(),
            cleanupIntervalMs = 0L,
            cleanupPolicy = CleanupPolicy.DELETE,
            clock = clock,
        )
        val cleanupRes = cleaner.runOnce()
        assertTrue(cleanupRes.deletedSegments >= 4)
        assertTrue(cleanupRes.persistedProducerFloors >= 1)
        assertTrue(store1.logStartOffset(topic, PartitionId(0)).value >= 8L)

        val floorFile = ProducerFloorStore.resolveFloorFile(tempDir.resolve("floors-orders-0"))
        assertTrue(Files.isRegularFile(floorFile))
        val onDiskFloor = assertNotNull(ProducerFloorStore.readAndValidateOrNull(tempDir.resolve("floors-orders-0")))
        assertTrue(pidA.producerId in onDiskFloor.producers)
        assertTrue(txnB.producerId in onDiskFloor.producers)

        // 4. Cold restart PartitionLogStore (O(1) .sum boot) + TransactionCoordinator (floor + .sum recovery)
        val store2 = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = true,
            segmentBytes = segmentBytes,
            indexIntervalBytes = 0,
            ioDispatcher = ioDispatcher,
            clock = clock,
        )
        store2.initialize()
        assertTrue(store2.fastPathSummaryLoadsCount() >= 1L)

        val meta2 = ClusterMetadata(store2).also { it.initialize() }
        val coord2 = TransactionCoordinator(
            clusterMetadata = meta2,
            logStore = store2,
            timeoutSweepIntervalMs = 0L,
            clock = clock,
        )
        coord2.initialize()

        // Verify zombie epoch 0 for txnB's producerId is STILL fenced via producer-floors.bin!
        val zombieEpochEx = assertFailsWith<BatchAppendRejectedException> {
            coord2.appendProducedRecords(
                transactionalIdRaw = null,
                topic = topic,
                partition = PartitionId(0),
                rawRecordsBytes = encodeIdempotentBatch(
                    records = listOf("z" to "zombie"),
                    producerId = txnB.producerId,
                    producerEpoch = 0,
                    baseSequence = 0,
                ),
            )
        }
        assertEquals(ErrorCode.INVALID_PRODUCER_EPOCH, zombieEpochEx.errorCode)

        // Verify exact retry of Producer A's seq 5 (within 5-batch window!) is deduplicated even after segment deletion!
        val retrySeq5 = coord2.appendProducedRecords(null, topic, PartitionId(0), pidASeq5Bytes)
        assertTrue(retrySeq5.deduplicated)
        assertEquals(LogOffset(5L), retrySeq5.baseOffset)

        // Verify stale retry of Producer A's seq 0 (evicted from 5-batch window!) is rejected as DUPLICATE_SEQUENCE_NUMBER
        val staleSeq0Ex = assertFailsWith<BatchAppendRejectedException> {
            coord2.appendProducedRecords(null, topic, PartitionId(0), pidASeq0Bytes)
        }
        assertEquals(ErrorCode.DUPLICATE_SEQUENCE_NUMBER, staleSeq0Ex.errorCode)

        // Verify out-of-order gap (seq 9 instead of 6) is rejected
        val gapEx = assertFailsWith<BatchAppendRejectedException> {
            coord2.appendProducedRecords(
                transactionalIdRaw = null,
                topic = topic,
                partition = PartitionId(0),
                rawRecordsBytes = encodeIdempotentBatch(
                    records = listOf("gap" to "v"),
                    producerId = pidA.producerId,
                    producerEpoch = pidA.producerEpoch,
                    baseSequence = 9,
                ),
            )
        }
        assertEquals(ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER, gapEx.errorCode)

        // Verify next valid sequence (seq 6) for Producer A succeeds seamlessly
        val nextSeq6 = coord2.appendProducedRecords(
            transactionalIdRaw = null,
            topic = topic,
            partition = PartitionId(0),
            rawRecordsBytes = encodeIdempotentBatch(
                records = listOf("pa-6" to "val-a-6"),
                producerId = pidA.producerId,
                producerEpoch = pidA.producerEpoch,
                baseSequence = 6,
            ),
        )
        assertFalse(nextSeq6.deduplicated)

        // Verify cross-segment aborted transaction interval was reconstructed from .sum / floor
        val currentHw = store2.nextOffset(topic, PartitionId(0))
        val abortedList = coord2.abortedTransactions(tp, LogOffset(0L), currentHw)
        assertTrue(
            abortedList.any {
                it.producerId == txnCross.producerId && it.firstOffset == crossStartAppend.baseOffset.value
            },
        )
    }

    private suspend fun registerSinglePartitionTopic(metadata: ClusterMetadata, topic: TopicName) {
        val id = UUID.randomUUID()
        metadata.registerTopic(
            name = topic,
            topicId = id,
            partitions = listOf(
                PartitionMetadata(PartitionId(0), id, 0, 0, 0, listOf(0), listOf(0)),
            ),
        )
    }

    private fun encodeIdempotentBatch(
        records: List<Pair<String, String>>,
        producerId: Long,
        producerEpoch: Short,
        baseSequence: Int,
        transactional: Boolean = false,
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

    private class MutableTestClock(initialMs: Long) : Clock() {
        private val currentMs = AtomicLong(initialMs)

        fun advanceMs(deltaMs: Long) {
            currentMs.addAndGet(deltaMs)
        }

        override fun getZone(): ZoneOffset = ZoneOffset.UTC
        override fun withZone(zone: java.time.ZoneId?): Clock = this
        override fun instant(): Instant = Instant.ofEpochMilli(currentMs.get())
        override fun millis(): Long = currentMs.get()
    }
}
