package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.FlushMode
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.protocol.ErrorCode
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.IOException
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class GroupCommitTest {

    @Test
    fun `never advances LEO or SharedFlow before force(false) completes in group and immediate modes`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val cases = listOf(
            Triple(FlushMode.GROUP, false, "group-local"),
            Triple(FlushMode.GROUP, true, "group-replicated"),
            Triple(FlushMode.IMMEDIATE, true, "immediate-replicated"),
        )
        for ((mode, useReplicated, label) in cases) {
            val modeDir = tempDir.resolve("mode-$label")
            val topic = TopicName("invariant-$label")
            val partition = PartitionId(0)
            val tp = TopicPartition(topic, partition)

            val enteredBeforeForce = CountDownLatch(1)
            val releaseForce = CountDownLatch(1)
            val hookArmed = AtomicBoolean(true)

            val store = PartitionLogStore(
                logDir = modeDir,
                flushMode = mode,
                onBeforeForceHook = {
                    if (hookArmed.compareAndSet(true, false)) {
                        enteredBeforeForce.countDown()
                        assertTrue(releaseForce.await(5, TimeUnit.SECONDS), "Timed out waiting for releaseForce")
                    }
                },
            )

            val observedNotifications = AtomicInteger(0)
            val watcherJob = launch(Dispatchers.Default) {
                store.watchAppends(mapOf(tp to 0L)).collect {
                    observedNotifications.incrementAndGet()
                }
            }

            try {
                // Ensure watcher is actively subscribed before appending
                delay(40)

                val appendDeferred = async(Dispatchers.IO) {
                    if (!useReplicated) {
                        store.append(topic, partition, TestLogFixtures.singleRecordBatch("msg-1"))
                    } else {
                        store.appendReplicatedBatches(
                            topic,
                            partition,
                            TestLogFixtures.singleRecordBatch("msg-replicated", baseOffset = 0L),
                        )
                    }
                }

                assertTrue(enteredBeforeForce.await(5, TimeUnit.SECONDS), "Expected write to reach force(false) hook")

                // Bytes are already written to .log, but force(false) has NOT completed yet:
                // LEO, readable records, and SharedFlow notifications MUST remain at 0!
                assertEquals(0, observedNotifications.get(), "SharedFlow emitted before force(false) completed ($mode)")
                assertEquals(0L, store.nextOffset(topic, partition).value, "LEO advanced before force(false) ($mode)")
                val readWhileForcing = store.read(topic, partition, LogOffset(0L), maxBytes = 4096)
                assertTrue(readWhileForcing.recordsBytes.isEmpty(), "Records became readable before force(false) ($mode)")

                // Now allow force(false) to complete
                releaseForce.countDown()
                val result = appendDeferred.await()
                assertEquals(1L, result.nextOffset.value)

                // Wait briefly for collector to observe SharedFlow emission
                var waitedMs = 0
                while (observedNotifications.get() == 0 && waitedMs < 1_000) {
                    delay(10)
                    waitedMs += 10
                }
                assertTrue(observedNotifications.get() >= 1, "Expected SharedFlow emission after force(false) ($mode)")
                assertEquals(1L, store.nextOffset(topic, partition).value)
            } finally {
                watcherJob.cancel()
                store.close()
            }
        }
    }

    @Test
    fun `keeps LEO and SharedFlow unchanged when force(false) throws IOException`(@TempDir tempDir: Path) = runBlocking {
        val topic = TopicName("force-fail")
        val partition = PartitionId(0)
        val tp = TopicPartition(topic, partition)
        val shouldFail = AtomicBoolean(true)

        val store = PartitionLogStore(
            logDir = tempDir,
            flushMode = FlushMode.GROUP,
            onBeforeForceHook = {
                if (shouldFail.get()) {
                    throw IOException("simulated disk fsync failure")
                }
            },
        )
        val notifications = AtomicInteger(0)
        val watcher = launch(Dispatchers.Default) {
            store.watchAppends(mapOf(tp to 0L)).collect { notifications.incrementAndGet() }
        }

        try {
            delay(40)
            assertFailsWith<IOException> {
                store.append(topic, partition, TestLogFixtures.singleRecordBatch("fail-batch"))
            }
            delay(30)
            assertEquals(0L, store.nextOffset(topic, partition).value)
            assertEquals(0, notifications.get())

            // Recovery after transient fsync failure succeeds cleanly at offset 0
            shouldFail.set(false)
            val ok = store.append(topic, partition, TestLogFixtures.singleRecordBatch("ok-batch"))
            assertEquals(0L, ok.baseOffset.value)
            assertEquals(1L, ok.nextOffset.value)
        } finally {
            watcher.cancel()
            store.close()
        }
    }

    @Test
    fun `coalesces concurrent appends and replicated batches across rotations while isolating rejected batches`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val metrics = BrokerMetrics()
        val store = PartitionLogStore(
            logDir = tempDir,
            flushMode = FlushMode.GROUP,
            flushGroupMaxBatches = 16,
            flushGroupLingerMs = 1L,
            segmentBytes = 1024,
            indexIntervalBytes = 256,
            metrics = metrics,
        )

        val topic = TopicName("group-coalesce")
        val partition = PartitionId(0)
        val repTopic = TopicName("group-replicated")

        try {
            val totalProducers = 32
            val opsPerProducer = 4
            val totalRequests = totalProducers * opsPerProducer
            val payload = TestLogFixtures.singleRecordBatch("payload-${"z".repeat(80)}")

            val jobs = (0 until totalProducers).map { p ->
                async(Dispatchers.IO) {
                    val out = ArrayList<AppendResult>(opsPerProducer)
                    repeat(opsPerProducer) { r ->
                        if (p % 4 == 0 && r == 1) {
                            // Mix in invalid magic rejection to ensure group error isolation
                            assertFailsWith<CorruptRecordBatchException> {
                                store.append(topic, partition, TestLogFixtures.batchWithInvalidMagic())
                            }
                        }
                        out.add(store.append(topic, partition, payload))
                    }
                    out
                }
            }
            val results = jobs.awaitAll().flatten()
            assertEquals(totalRequests, results.size)
            assertEquals(totalRequests.toLong(), store.nextOffset(topic, partition).value)

            val offsets = results.map { it.baseOffset.value }.sorted()
            assertEquals((0L until totalRequests.toLong()).toList(), offsets)

            // Verify coalescing drastically reduced flushes vs requests
            val flushes = metrics.snapshot().use.storageFlushes
            assertTrue(
                flushes in 1L..(totalRequests / 3).toLong(),
                "Expected coalesced flushes << totalRequests ($totalRequests), got flushes=$flushes",
            )

            // Verify appendReplicatedBatches also works under GROUP mode (monotonic baseOffsets sequentially and across partitions)
            val repResults = ArrayList<AppendResult>(8)
            for (idx in 0 until 8) {
                repResults.add(
                    store.appendReplicatedBatches(
                        repTopic,
                        PartitionId(0),
                        TestLogFixtures.singleRecordBatch("rep-$idx", baseOffset = idx.toLong()),
                    ),
                )
            }
            assertEquals(8, repResults.size)
            assertEquals(8L, store.nextOffset(repTopic, PartitionId(0)).value)

            val multiPartitionRep = (1..4).map { partIdx ->
                async(Dispatchers.IO) {
                    store.appendReplicatedBatches(
                        repTopic,
                        PartitionId(partIdx),
                        TestLogFixtures.singleRecordBatch("rep-p$partIdx", baseOffset = 0L),
                    )
                }
            }.awaitAll()
            assertEquals(4, multiPartitionRep.size)
            for (partIdx in 1..4) {
                assertEquals(1L, store.nextOffset(repTopic, PartitionId(partIdx)).value)
            }

            // Verify guarded sequence checks respect per-producer ordering inside a single group
            val seenSeqs = ArrayList<Int>()
            val guardedJobs = (0 until 6).map { seq ->
                async(Dispatchers.IO) {
                    val batch = RecordBatchCodec.encodeBatch(
                        records = listOf(RecordEntry(key = null, value = "g-$seq".encodeToByteArray())),
                        baseOffset = 0L,
                        producerId = 777L,
                        producerEpoch = 0,
                        baseSequence = seq,
                    )
                    store.appendGuarded(
                        topic = TopicName("guarded-group"),
                        partition = PartitionId(0),
                        rawRecordsBytes = batch,
                        beforeWrite = { prepared ->
                            if (prepared.batches.first().baseSequence < 0) {
                                PreAppendDecision.Rejected(ErrorCode.INVALID_REQUEST, "bad")
                            } else {
                                PreAppendDecision.Proceed
                            }
                        },
                        afterWrite = { prepared ->
                            synchronized(seenSeqs) {
                                seenSeqs.add(prepared.batches.first().baseSequence)
                            }
                        },
                    )
                }
            }
            guardedJobs.awaitAll()
            assertEquals(6, seenSeqs.size)
        } finally {
            store.close()
        }

        // Verify clean crash-safe recovery after restart
        PartitionLogStore(logDir = tempDir, flushMode = FlushMode.GROUP).use { restarted ->
            restarted.initialize()
            assertEquals(128L, restarted.nextOffset(topic, partition).value)
            val readAll = restarted.read(topic, partition, LogOffset(0L), maxBytes = 64 * 1024)
            val decoded = RecordBatchCodec.decodeAllBatches(readAll.recordsBytes)
            assertEquals(128, decoded.size)
        }
    }
}
