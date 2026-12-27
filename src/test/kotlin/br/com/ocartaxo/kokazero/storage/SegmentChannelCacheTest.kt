package br.com.ocartaxo.kokazero.storage

import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class SegmentChannelCacheTest {

    @Test
    fun `evicts LRU idle channels within budget and defers close for pinned handles`(@TempDir tempDir: Path) = runBlocking {
        val f1 = tempDir.resolve("0001.log")
        val f2 = tempDir.resolve("0002.log")
        val f3 = tempDir.resolve("0003.log")
        Files.write(f1, "alpha".encodeToByteArray())
        Files.write(f2, "bravo".encodeToByteArray())
        Files.write(f3, "charlie".encodeToByteArray())

        SegmentChannelCache(maxOpenFiles = 2).use { cache ->
            val lease1 = cache.acquireForRead(f1)
            val lease2 = cache.acquireForRead(f2)
            assertEquals(2, cache.openChannelCount())
            assertEquals(2, cache.pinnedChannelCount())

            // Release f1 first, then f2, then touch f1 so f2 becomes LRU
            lease1.close()
            lease2.close()
            assertEquals(0, cache.pinnedChannelCount())
            assertEquals(2, cache.openChannelCount())

            cache.acquireForRead(f1).use {
                assertTrue(it.channel.isOpen)
            }

            // Opening f3 must evict f2 (LRU), keeping f1 cached
            cache.acquireForRead(f3).use {
                assertEquals(2, cache.openChannelCount())
                assertEquals(1L, cache.evictionCount())
            }

            // Pin f1 & f3: a third acquire suspends cleanly until one lease closes
            val pinned1 = cache.acquireForRead(f1)
            val pinned3 = cache.acquireForRead(f3)
            assertEquals(2, cache.pinnedChannelCount())

            val deferredAcquire = async {
                cache.acquireForRead(f2)
            }
            delay(30)
            assertFalse(deferredAcquire.isCompleted)

            // Invalidate f1 while pinned: channel must stay open until pinned1.close()
            cache.invalidate(f1)
            assertTrue(pinned1.channel.isOpen)
            assertEquals(2, cache.openChannelCount())

            pinned1.close()
            assertFalse(pinned1.channel.isOpen)
            assertEquals(1L, cache.deferredCloseCount())

            val lease2b = deferredAcquire.await()
            assertTrue(lease2b.channel.isOpen)
            assertTrue(cache.peakOpenChannelCount() <= 2)

            lease2b.close()
            pinned3.close()
        }
    }

    @Test
    fun `handles read to write upgrade and close with active lease cleanly`(@TempDir tempDir: Path) = runBlocking {
        val logFile = tempDir.resolve("0000.log")
        Files.write(logFile, "init".encodeToByteArray())

        val cache = SegmentChannelCache(maxOpenFiles = 2)
        val readLease = cache.acquireForRead(logFile)
        val writeLease = cache.acquireForWrite(logFile)

        // Old read lease stays open until released; write lease is functional at positional offset
        assertTrue(readLease.channel.isOpen)
        assertTrue(writeLease.channel.isOpen)
        val written = writeLease.channel.write(ByteBuffer.wrap("!".encodeToByteArray()), 4L)
        assertEquals(1, written)
        assertEquals("init!", Files.readString(logFile))

        readLease.close()
        assertFalse(readLease.channel.isOpen)
        assertTrue(writeLease.channel.isOpen)

        // Closing cache while writeLease is still pinned must defer closing writeLease until release
        cache.close()
        assertTrue(writeLease.channel.isOpen)
        assertFailsWith<IllegalStateException> {
            runBlocking { cache.acquireForRead(logFile) }
        }

        writeLease.close()
        assertFalse(writeLease.channel.isOpen)
        assertEquals(0, cache.openChannelCount())
    }
}
