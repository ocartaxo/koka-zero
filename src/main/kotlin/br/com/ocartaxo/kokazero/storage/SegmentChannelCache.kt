package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.BrokerConfig
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import java.nio.channels.FileChannel
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Global bounded LRU cache of `.log` [FileChannel] descriptors with reference pinning and deferred closing.
 *
 * Guarantees:
 * - Enforces the global open file descriptor budget (`openCount + openingCount <= maxOpenFiles`) across all
 *   partitions and segments, covering closed `.log` segments and idle active `.log` segments (sparse `.index`
 *   and `.timeindex` files are never cached here).
 * - Never closes a `FileChannel` while any caller holds an active [ChannelLease] (`refCount > 0`); LRU evictions
 *   and [invalidate] calls mark pinned entries as `retired` and defer `FileChannel.close()` until `refCount == 0`.
 * - Performs all `FileChannel.open` and `FileChannel.close` system calls outside `synchronized(lock)`.
 */
class SegmentChannelCache(
    val maxOpenFiles: Int = BrokerConfig.DEFAULT_LOG_MAX_OPEN_FILES,
) : AutoCloseable {

    init {
        require(maxOpenFiles >= 1) {
            "maxOpenFiles must be >= 1, got: $maxOpenFiles"
        }
    }

    private val lock = Any()
    private val lruMap = LinkedHashMap<Path, CachedEntry>(16, 0.75f, true)
    private val slotWaiters = ArrayDeque<CompletableDeferred<Unit>>()

    private var openCount: Int = 0
    private var openingCount: Int = 0
    private var peakOpenCount: Int = 0
    private var pinnedCount: Int = 0
    private var invalidationGen: Long = 0L
    private var cacheClosed: Boolean = false

    private var hits: Long = 0L
    private var misses: Long = 0L
    private var evictions: Long = 0L
    private var deferredCloses: Long = 0L

    /**
     * Reference-counted lease keeping [channel] open and pinned against eviction/invalidation until [close].
     */
    inner class ChannelLease internal constructor(
        private val entry: CachedEntry,
    ) : AutoCloseable {
        private val released = AtomicBoolean(false)

        val channel: FileChannel
            get() = entry.channel

        override fun close() {
            if (released.compareAndSet(false, true)) {
                releaseEntry(entry)
            }
        }
    }

    internal class CachedEntry(
        val path: Path,
        val channel: FileChannel,
        val writable: Boolean,
        var refCount: Int = 0,
        var retired: Boolean = false,
        var closed: Boolean = false,
    )

    suspend fun acquireForRead(path: Path): ChannelLease = acquire(path, needWrite = false)

    suspend fun acquireForWrite(path: Path): ChannelLease = acquire(path, needWrite = true)

    private suspend fun acquire(path: Path, needWrite: Boolean): ChannelLease {
        val normalizedPath = path.toAbsolutePath().normalize()

        while (true) {
            var toClose: ArrayList<FileChannel>? = null
            var waiter: CompletableDeferred<Unit>? = null
            var openGen = 0L

            synchronized(lock) {
                if (cacheClosed) {
                    throw IllegalStateException("SegmentChannelCache is closed")
                }

                val existing = lruMap[normalizedPath]
                if (existing != null) {
                    if (!needWrite || existing.writable) {
                        pinEntryLocked(existing)
                        hits += 1L
                        return ChannelLease(existing)
                    }

                    // Upgrade read-only entry to writable: retire existing entry
                    lruMap.remove(normalizedPath)
                    existing.retired = true
                    if (existing.refCount == 0 && !existing.closed) {
                        existing.closed = true
                        openCount -= 1
                        toClose = (toClose ?: ArrayList()).apply { add(existing.channel) }
                    }
                }

                if (openCount + openingCount >= maxOpenFiles) {
                    val iterator = lruMap.entries.iterator()
                    while (iterator.hasNext() && openCount + openingCount >= maxOpenFiles) {
                        val candidate = iterator.next().value
                        if (candidate.refCount == 0) {
                            iterator.remove()
                            candidate.retired = true
                            evictions += 1L
                            if (!candidate.closed) {
                                candidate.closed = true
                                openCount -= 1
                                toClose = (toClose ?: ArrayList()).apply { add(candidate.channel) }
                            }
                        }
                    }
                }

                if (openCount + openingCount >= maxOpenFiles) {
                    val deferred = CompletableDeferred<Unit>()
                    slotWaiters.addLast(deferred)
                    waiter = deferred
                } else {
                    openingCount += 1
                    misses += 1L
                    openGen = invalidationGen
                }
            }

            closeChannelsQuietly(toClose)

            val activeWaiter = waiter
            if (activeWaiter != null) {
                try {
                    activeWaiter.await()
                } catch (e: CancellationException) {
                    synchronized(lock) {
                        slotWaiters.remove(activeWaiter)
                        wakeNextWaiterLocked()
                    }
                    throw e
                }
                continue
            }

            val openedChannel = try {
                openLogChannel(normalizedPath, writable = needWrite)
            } catch (t: Throwable) {
                synchronized(lock) {
                    openingCount -= 1
                    wakeNextWaiterLocked()
                }
                throw t
            }

            var redundantToClose: ArrayList<FileChannel>? = null
            var acquiredLease: ChannelLease? = null
            var throwClosed = false

            synchronized(lock) {
                openingCount -= 1
                if (cacheClosed) {
                    redundantToClose = (redundantToClose ?: ArrayList()).apply { add(openedChannel) }
                    wakeAllWaitersOnCloseLocked()
                    throwClosed = true
                } else {
                    val raced = lruMap[normalizedPath]
                    if (raced != null && (!needWrite || raced.writable)) {
                        pinEntryLocked(raced)
                        redundantToClose = (redundantToClose ?: ArrayList()).apply { add(openedChannel) }
                        if (openCount + openingCount < maxOpenFiles) {
                            wakeNextWaiterLocked()
                        }
                        acquiredLease = ChannelLease(raced)
                    } else {
                        if (raced != null) {
                            lruMap.remove(normalizedPath)
                            raced.retired = true
                            if (raced.refCount == 0 && !raced.closed) {
                                raced.closed = true
                                openCount -= 1
                                redundantToClose = (redundantToClose ?: ArrayList()).apply { add(raced.channel) }
                            }
                        }

                        openCount += 1
                        if (openCount > peakOpenCount) {
                            peakOpenCount = openCount
                        }
                        val newEntry = CachedEntry(
                            path = normalizedPath,
                            channel = openedChannel,
                            writable = needWrite,
                        )
                        pinEntryLocked(newEntry)

                        if (invalidationGen != openGen) {
                            newEntry.retired = true
                        } else {
                            lruMap[normalizedPath] = newEntry
                        }
                        acquiredLease = ChannelLease(newEntry)
                    }
                }
            }

            closeChannelsQuietly(redundantToClose)
            if (throwClosed) {
                throw IllegalStateException("SegmentChannelCache is closed")
            }
            return acquiredLease!!
        }
    }

    fun invalidate(path: Path) {
        val normalizedPath = path.toAbsolutePath().normalize()
        var channelToClose: FileChannel? = null

        synchronized(lock) {
            invalidationGen += 1L
            val existing = lruMap.remove(normalizedPath)
            if (existing != null) {
                existing.retired = true
                if (existing.refCount == 0 && !existing.closed) {
                    existing.closed = true
                    openCount -= 1
                    channelToClose = existing.channel
                    wakeNextWaiterLocked()
                }
            }
        }

        if (channelToClose != null) {
            runCatching { channelToClose.close() }
        }
    }

    override fun close() {
        var channelsToClose: ArrayList<FileChannel>? = null
        var waitersToFail: ArrayList<CompletableDeferred<Unit>>? = null

        synchronized(lock) {
            if (cacheClosed) return
            cacheClosed = true

            if (slotWaiters.isNotEmpty()) {
                waitersToFail = ArrayList(slotWaiters)
                slotWaiters.clear()
            }

            if (lruMap.isNotEmpty()) {
                val list = ArrayList<FileChannel>(lruMap.size)
                for (entry in lruMap.values) {
                    entry.retired = true
                    if (entry.refCount == 0 && !entry.closed) {
                        entry.closed = true
                        openCount -= 1
                        list.add(entry.channel)
                    }
                }
                lruMap.clear()
                if (list.isNotEmpty()) {
                    channelsToClose = list
                }
            }
        }

        waitersToFail?.forEach { waiter ->
            waiter.completeExceptionally(IllegalStateException("SegmentChannelCache is closed"))
        }
        closeChannelsQuietly(channelsToClose)
    }

    fun openChannelCount(): Int = synchronized(lock) { openCount }

    fun peakOpenChannelCount(): Int = synchronized(lock) { peakOpenCount }

    fun pinnedChannelCount(): Int = synchronized(lock) { pinnedCount }

    fun cachedEntryCount(): Int = synchronized(lock) { lruMap.size }

    fun hitCount(): Long = synchronized(lock) { hits }

    fun missCount(): Long = synchronized(lock) { misses }

    fun evictionCount(): Long = synchronized(lock) { evictions }

    fun deferredCloseCount(): Long = synchronized(lock) { deferredCloses }

    private fun pinEntryLocked(entry: CachedEntry) {
        if (entry.refCount == 0) {
            pinnedCount += 1
        }
        entry.refCount += 1
    }

    private fun releaseEntry(entry: CachedEntry) {
        var channelToClose: FileChannel? = null

        synchronized(lock) {
            entry.refCount -= 1
            if (entry.refCount == 0) {
                pinnedCount -= 1
                if (entry.retired && !entry.closed) {
                    entry.closed = true
                    openCount -= 1
                    deferredCloses += 1L
                    channelToClose = entry.channel
                    wakeNextWaiterLocked()
                } else if (slotWaiters.isNotEmpty()) {
                    wakeNextWaiterLocked()
                }
            }
        }

        if (channelToClose != null) {
            runCatching { channelToClose.close() }
        }
    }

    private fun wakeNextWaiterLocked() {
        while (slotWaiters.isNotEmpty()) {
            val next = slotWaiters.removeFirst()
            if (next.complete(Unit)) {
                break
            }
        }
    }

    private fun wakeAllWaitersOnCloseLocked() {
        val exc = IllegalStateException("SegmentChannelCache is closed")
        while (slotWaiters.isNotEmpty()) {
            slotWaiters.removeFirst().completeExceptionally(exc)
        }
    }

    private fun openLogChannel(path: Path, writable: Boolean): FileChannel =
        if (writable) {
            // Never combine READ + APPEND in NIO FileChannel.open; use positional writes on READ + WRITE
            FileChannel.open(
                path,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE,
            )
        } else {
            FileChannel.open(path, StandardOpenOption.READ)
        }

    private fun closeChannelsQuietly(channels: List<FileChannel>?) {
        if (channels == null) return
        for (ch in channels) {
            runCatching { ch.close() }
        }
    }
}
