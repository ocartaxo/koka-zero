package br.com.ocartaxo.kokazero.storage

import br.com.ocartaxo.kokazero.config.BrokerConfig
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import java.util.TreeMap

/**
 * Strictly byte-bounded in-memory LRU cache of recently appended `RecordBatch` v2 frames
 * indexed by `(TopicPartition, structureGeneration, baseOffset)`.
 *
 * Guarantees:
 * - Never exceeds [maxBytes] (`usedBytes <= maxBytes`); batches larger than [maxBytes] are skipped
 *   without evicting valid entries.
 * - Any structural mutation (truncation, retention deletion, compaction, offloading) increments the
 *   partition's `structureGeneration` seqlock and invokes [invalidatePartition], preventing stale reads.
 * - Sequential range reads (`readSequential`) require contiguous cached coverage up to either
 *   `maxOffsetExclusive` or `maxBytes`, falling back cleanly to disk on any gap.
 */
class HotBatchCache(
    val maxBytes: Long = BrokerConfig.DEFAULT_LOG_BATCH_CACHE_BYTES,
    private val metrics: BrokerMetrics? = null,
) {
    init {
        require(maxBytes >= 0L) { "maxBytes must be >= 0, got: $maxBytes" }
    }

    private val lock = Any()
    private val lruMap = LinkedHashMap<CacheKey, CachedBatch>(64, 0.75f, true)
    private val partitionOffsets = HashMap<PartitionGenKey, TreeMap<Long, CacheKey>>()

    private var usedBytes: Long = 0L
    private var evictionCount: Long = 0L
    private var hitCount: Long = 0L
    private var missCount: Long = 0L

    fun put(
        topicPartition: TopicPartition,
        structureGeneration: Long,
        baseOffset: Long,
        lastOffset: Long,
        batchBytes: ByteArray,
    ): Boolean {
        if (maxBytes == 0L || batchBytes.isEmpty() || batchBytes.size.toLong() > maxBytes) {
            return false
        }
        val copy = batchBytes.copyOf()
        val copySize = copy.size.toLong()
        val key = CacheKey(
            topicPartition = topicPartition,
            structureGeneration = structureGeneration,
            baseOffset = baseOffset,
        )
        val partGenKey = PartitionGenKey(topicPartition, structureGeneration)
        val entry = CachedBatch(baseOffset = baseOffset, lastOffset = lastOffset, bytes = copy)

        synchronized(lock) {
            val previous = lruMap.remove(key)
            if (previous != null) {
                usedBytes -= previous.bytes.size.toLong()
            }

            while (usedBytes + copySize > maxBytes && lruMap.isNotEmpty()) {
                val eldest = lruMap.entries.iterator().next()
                lruMap.remove(eldest.key)
                removeOffsetMappingLocked(eldest.key)
                usedBytes -= eldest.value.bytes.size.toLong()
                evictionCount += 1L
                metrics?.recordBatchCacheEviction()
            }

            if (usedBytes + copySize > maxBytes) {
                return false
            }

            lruMap[key] = entry
            partitionOffsets.getOrPut(partGenKey) { TreeMap() }[baseOffset] = key
            usedBytes += copySize
            return true
        }
    }

    fun readSequential(
        topicPartition: TopicPartition,
        structureGeneration: Long,
        fetchOffset: Long,
        maxOffsetExclusive: Long,
        maxBytes: Int,
    ): ByteArray? {
        if (this.maxBytes == 0L || maxBytes <= 0 || fetchOffset >= maxOffsetExclusive) {
            return null
        }

        val partGenKey = PartitionGenKey(topicPartition, structureGeneration)

        synchronized(lock) {
            val offsetsMap = partitionOffsets[partGenKey]
            if (offsetsMap == null || offsetsMap.isEmpty()) {
                missCount += 1L
                return null
            }

            val firstEntry = offsetsMap.floorEntry(fetchOffset)
            if (firstEntry == null) {
                missCount += 1L
                return null
            }
            val firstBatch = lruMap[firstEntry.value]
            if (firstBatch == null || firstBatch.baseOffset > fetchOffset || firstBatch.lastOffset < fetchOffset) {
                missCount += 1L
                return null
            }

            val collected = ArrayList<ByteArray>(4)
            var totalBytes = 0
            var expectedNextOffset = firstBatch.baseOffset
            var stoppedAtBudget = false

            for ((batchBaseOffset, key) in offsetsMap.tailMap(firstEntry.key, true)) {
                if (batchBaseOffset >= maxOffsetExclusive) {
                    break
                }
                val batch = lruMap[key]
                if (batch == null) {
                    missCount += 1L
                    return null
                }
                if (collected.isNotEmpty() && batch.baseOffset != expectedNextOffset) {
                    missCount += 1L
                    return null
                }
                if (totalBytes.toLong() + batch.bytes.size.toLong() > maxBytes.toLong()) {
                    stoppedAtBudget = true
                    break
                }
                collected.add(batch.bytes)
                totalBytes += batch.bytes.size
                expectedNextOffset = batch.lastOffset + 1L
            }

            val coveredRange = stoppedAtBudget || expectedNextOffset >= maxOffsetExclusive
            if (!coveredRange || collected.isEmpty()) {
                missCount += 1L
                return null
            }

            val result = ByteArray(totalBytes)
            var cursor = 0
            for (chunk in collected) {
                chunk.copyInto(result, destinationOffset = cursor)
                cursor += chunk.size
            }
            hitCount += 1L
            return result
        }
    }

    fun invalidatePartition(topicPartition: TopicPartition) {
        synchronized(lock) {
            val genIterator = partitionOffsets.entries.iterator()
            while (genIterator.hasNext()) {
                val (genKey, offsets) = genIterator.next()
                if (genKey.topicPartition == topicPartition) {
                    for (cacheKey in offsets.values) {
                        val removed = lruMap.remove(cacheKey)
                        if (removed != null) {
                            usedBytes -= removed.bytes.size.toLong()
                        }
                    }
                    genIterator.remove()
                }
            }
        }
    }

    fun clear() {
        synchronized(lock) {
            lruMap.clear()
            partitionOffsets.clear()
            usedBytes = 0L
        }
    }

    fun usedBytes(): Long = synchronized(lock) { usedBytes }

    fun entryCount(): Int = synchronized(lock) { lruMap.size }

    fun hitCount(): Long = synchronized(lock) { hitCount }

    fun missCount(): Long = synchronized(lock) { missCount }

    fun evictionCount(): Long = synchronized(lock) { evictionCount }

    private fun removeOffsetMappingLocked(key: CacheKey) {
        val partGenKey = PartitionGenKey(key.topicPartition, key.structureGeneration)
        val offsets = partitionOffsets[partGenKey] ?: return
        offsets.remove(key.baseOffset)
        if (offsets.isEmpty()) {
            partitionOffsets.remove(partGenKey)
        }
    }

    private data class CacheKey(
        val topicPartition: TopicPartition,
        val structureGeneration: Long,
        val baseOffset: Long,
    )

    private data class PartitionGenKey(
        val topicPartition: TopicPartition,
        val structureGeneration: Long,
    )

    private class CachedBatch(
        val baseOffset: Long,
        val lastOffset: Long,
        val bytes: ByteArray,
    )
}
