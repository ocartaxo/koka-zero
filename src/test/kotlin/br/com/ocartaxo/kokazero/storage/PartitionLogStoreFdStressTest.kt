package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.CleanupPolicy
import com.sun.management.UnixOperatingSystemMXBean
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.management.ManagementFactory
import java.nio.channels.ClosedChannelException
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.io.path.exists
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class PartitionLogStoreFdStressTest {

    @Test
    fun `bounds open file descriptors across 400 concurrent partitions with logMaxOpenFiles 64`(
        @TempDir tempDir: Path,
    ) = runBlocking {
        val partitionCount = 400
        val maxOpenFiles = 64
        val topic = TopicName("fd-stress-400")

        val baselineProcFds = countProcSelfFds()
        val baselineBeanFds = openFileDescriptorCountOrNull()

        val peakProcFds = AtomicInteger(baselineProcFds)
        val peakBeanFds = AtomicLong(baselineBeanFds ?: -1L)
        val peakStoreFds = AtomicInteger(0)
        val closedChannelExceptions = AtomicInteger(0)

        fun sampleFds() {
            val procNow = countProcSelfFds()
            peakProcFds.accumulateAndGet(procNow, ::maxOf)
            val storeNow = countStoreFdsUnder(tempDir)
            peakStoreFds.accumulateAndGet(storeNow, ::maxOf)
            openFileDescriptorCountOrNull()?.let { beanNow ->
                peakBeanFds.accumulateAndGet(beanNow, ::maxOf)
            }
        }

        val store = PartitionLogStore(
            logDir = tempDir,
            flushOnProduce = false,
            segmentBytes = 256, // Forces segment rotation -> both closed and active .log segments
            indexIntervalBytes = 64,
            logMaxOpenFiles = maxOpenFiles,
        )
        val cleaner = LogCleaner(
            logStore = store,
            retentionMs = -1L,
            retentionBytes = 512L,
            cleanupIntervalMs = 0L,
            cleanupPolicy = CleanupPolicy.DELETE,
        )

        try {
            // Phase 1: Concurrent writes across 400 partitions (each generating closed + active segments)
            val batchPayload = TestLogFixtures.singleRecordBatch(value = "x".repeat(160))
            val writeJobs = (0 until partitionCount).map { p ->
                async(Dispatchers.IO) {
                    val pid = PartitionId(p)
                    repeat(4) {
                        try {
                            store.append(topic, pid, batchPayload)
                        } catch (_: ClosedChannelException) {
                            closedChannelExceptions.incrementAndGet()
                        }
                    }
                    if (p % 25 == 0) sampleFds()
                }
            }
            writeJobs.awaitAll()
            sampleFds()

            val sampleSegments = store.listSegments(topic, PartitionId(0))
            assertTrue(sampleSegments.size >= 2, "Expected segment rotation to create closed + active segments")

            // Phase 2: Concurrent readers across all 400 partitions + simultaneous LogCleaner invalidations
            val cleanerJob = async(Dispatchers.IO) {
                repeat(2) {
                    cleaner.runOnce()
                    sampleFds()
                }
            }
            val readJobs = (0 until partitionCount).map { p ->
                async(Dispatchers.IO) {
                    val pid = PartitionId(p)
                    repeat(3) { round ->
                        try {
                            val res = store.read(topic, pid, LogOffset(round.toLong()), maxBytes = 8192)
                            assertTrue(res.recordsBytes.isNotEmpty() || round > 0)
                        } catch (_: ClosedChannelException) {
                            closedChannelExceptions.incrementAndGet()
                        }
                    }
                    if (p % 20 == 0) sampleFds()
                }
            }
            readJobs.awaitAll()
            cleanerJob.await()
            sampleFds()

            val postStressProcFds = countProcSelfFds()
            val postStressBeanFds = openFileDescriptorCountOrNull()
            val postStressStoreFds = countStoreFdsUnder(tempDir)
            val openIndexTargets = findOpenIndexFdTargets(tempDir)

            println(
                "[T2.1-FD-STRESS] partitions=$partitionCount maxOpenFiles=$maxOpenFiles " +
                    "baselineProcFd=$baselineProcFds peakProcFd=${peakProcFds.get()} postStressProcFd=$postStressProcFds " +
                    "baselineBeanFd=$baselineBeanFds peakBeanFd=${peakBeanFds.get()} postStressBeanFd=$postStressBeanFds " +
                    "peakStoreFd=${peakStoreFds.get()} postStressStoreFd=$postStressStoreFds " +
                    "cacheOpen=${store.channelCache.openChannelCount()} cachePeak=${store.channelCache.peakOpenChannelCount()} " +
                    "cacheHits=${store.channelCache.hitCount()} cacheMisses=${store.channelCache.missCount()} " +
                    "cacheEvictions=${store.channelCache.evictionCount()} deferredCloses=${store.channelCache.deferredCloseCount()} " +
                    "openIndexFds=${openIndexTargets.size}",
            )

            assertEquals(0, closedChannelExceptions.get(), "Expected zero ClosedChannelException under FD stress")
            assertTrue(
                store.channelCache.peakOpenChannelCount() <= maxOpenFiles,
                "Cache peak (${store.channelCache.peakOpenChannelCount()}) exceeded budget ($maxOpenFiles)",
            )
            assertTrue(
                store.channelCache.openChannelCount() <= maxOpenFiles,
                "Cache open count (${store.channelCache.openChannelCount()}) exceeded budget ($maxOpenFiles)",
            )
            assertTrue(
                store.channelCache.evictionCount() > 0L,
                "Expected LRU evictions when accessing 400 partitions with maxOpenFiles=$maxOpenFiles",
            )
            assertTrue(
                openIndexTargets.isEmpty(),
                "Expected zero open .index/.timeindex FDs, found: $openIndexTargets",
            )

            if (postStressStoreFds >= 0) {
                assertTrue(
                    postStressStoreFds <= maxOpenFiles,
                    "Post-stress store FDs ($postStressStoreFds) exceeded maxOpenFiles=$maxOpenFiles",
                )
                assertTrue(
                    peakStoreFds.get() <= maxOpenFiles + 64,
                    "Peak store FDs (${peakStoreFds.get()}) grew unboundedly vs maxOpenFiles=$maxOpenFiles",
                )
            }

            if (baselineProcFds >= 0) {
                val postStressProcDelta = postStressProcFds - baselineProcFds
                assertTrue(
                    postStressProcDelta <= maxOpenFiles + 16,
                    "Post-stress /proc/self/fd delta ($postStressProcDelta) exceeded budget ($maxOpenFiles)",
                )
            }
            if (baselineBeanFds != null && postStressBeanFds != null) {
                val postStressBeanDelta = postStressBeanFds - baselineBeanFds
                assertTrue(
                    postStressBeanDelta <= maxOpenFiles + 16,
                    "Post-stress openFileDescriptorCount delta ($postStressBeanDelta) exceeded budget ($maxOpenFiles)",
                )
            }
        } finally {
            store.close()
        }

        val afterCloseProcFds = countProcSelfFds()
        val afterCloseBeanFds = openFileDescriptorCountOrNull()
        val afterCloseStoreFds = countStoreFdsUnder(tempDir)
        println(
            "[T2.1-FD-CLOSE] cacheOpen=${store.channelCache.openChannelCount()} " +
                "afterCloseStoreFd=$afterCloseStoreFds afterCloseProcFd=$afterCloseProcFds afterCloseBeanFd=$afterCloseBeanFds",
        )
        assertEquals(0, store.channelCache.openChannelCount())
        if (afterCloseStoreFds >= 0) {
            assertEquals(0, afterCloseStoreFds, "Expected zero store FDs open after PartitionLogStore.close()")
        }
    }

    private fun countProcSelfFds(): Int {
        val procFd = Path.of("/proc/self/fd")
        if (!procFd.exists()) return -1
        return Files.list(procFd).use { it.count().toInt() }
    }

    private fun countStoreFdsUnder(logRoot: Path): Int {
        val procFd = Path.of("/proc/self/fd")
        if (!procFd.exists()) return -1
        val rootPrefix = logRoot.toAbsolutePath().normalize().toString()
        return Files.list(procFd).use { stream ->
            stream.map { fdPath ->
                runCatching { Files.readSymbolicLink(fdPath).toString() }.getOrDefault("")
            }.filter { target ->
                target.startsWith(rootPrefix)
            }.count().toInt()
        }
    }

    private fun findOpenIndexFdTargets(logRoot: Path): List<String> {
        val procFd = Path.of("/proc/self/fd")
        if (!procFd.exists()) return emptyList()
        val rootPrefix = logRoot.toAbsolutePath().normalize().toString()
        return Files.list(procFd).use { stream ->
            stream.map { fdPath ->
                runCatching { Files.readSymbolicLink(fdPath).toString() }.getOrDefault("")
            }.filter { target ->
                target.startsWith(rootPrefix) &&
                    (target.endsWith(".index") || target.endsWith(".timeindex"))
            }.toList()
        }
    }

    private fun openFileDescriptorCountOrNull(): Long? {
        val osBean = ManagementFactory.getOperatingSystemMXBean()
        return (osBean as? UnixOperatingSystemMXBean)?.openFileDescriptorCount
    }
}
