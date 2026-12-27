package br.com.ocartaxo.kokazero.chaos

import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.protocol.BinaryReader
import br.com.ocartaxo.kokazero.raft.InterBrokerRpcClient
import br.com.ocartaxo.kokazero.raft.InterBrokerRpcInterceptor
import kotlinx.coroutines.delay
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.random.Random

/**
 * Deterministic fault-injecting inter-broker RPC transport implementing [InterBrokerRpcInterceptor].
 *
 * Supports asymmetric directional partitions, node isolation, seeded probabilistic/counted
 * selective `ApiKey` drops, deterministic intercept callbacks, and seeded latency jitter.
 */
class FaultInjectingRpcTransport(
    val seed: Long = DEFAULT_SEED,
) : InterBrokerRpcInterceptor {

    private val rngLock = Any()
    private val rng = Random(seed)

    private val portToNodeId = ConcurrentHashMap<Int, Int>()
    private val blockedDirections = ConcurrentHashMap.newKeySet<Direction>()
    private val isolatedNodes = ConcurrentHashMap.newKeySet<Int>()
    private val dropRules = ConcurrentHashMap<ApiKey, MutableList<DropRule>>()
    private val interceptHooks = ConcurrentHashMap<ApiKey, MutableList<InterceptHook>>()

    @Volatile
    private var jitterRangeMs: LongRange? = null

    val totalIntercepted = AtomicLong(0L)
    val totalDropped = AtomicLong(0L)
    val partitionDrops = AtomicLong(0L)
    val droppedByApiKey = ConcurrentHashMap<ApiKey, AtomicLong>()

    fun registerEndpoint(nodeId: Int, port: Int) {
        portToNodeId[port] = nodeId
    }

    fun unregisterEndpoint(port: Int) {
        portToNodeId.remove(port)
    }

    fun blockDirection(fromNodeId: Int, toNodeId: Int) {
        blockedDirections.add(Direction(fromNodeId, toNodeId))
    }

    fun healDirection(fromNodeId: Int, toNodeId: Int) {
        blockedDirections.remove(Direction(fromNodeId, toNodeId))
    }

    fun isolateNode(nodeId: Int) {
        isolatedNodes.add(nodeId)
    }

    fun healNode(nodeId: Int) {
        isolatedNodes.remove(nodeId)
    }

    fun partition(groupA: Set<Int>, groupB: Set<Int>) {
        for (a in groupA) {
            for (b in groupB) {
                blockDirection(a, b)
                blockDirection(b, a)
            }
        }
    }

    fun healAll() {
        blockedDirections.clear()
        isolatedNodes.clear()
    }

    fun dropApiKey(
        apiKey: ApiKey,
        fromNodeId: Int? = null,
        toNodeId: Int? = null,
        probability: Double = 1.0,
    ) {
        require(probability in 0.0..1.0) { "probability must be in 0.0..1.0" }
        dropRules.computeIfAbsent(apiKey) { mutableListOf() }.add(
            DropRule(
                fromNodeId = fromNodeId,
                toNodeId = toNodeId,
                probability = probability,
                remainingDrops = null,
            ),
        )
    }

    fun dropNextN(
        apiKey: ApiKey,
        count: Int,
        fromNodeId: Int? = null,
        toNodeId: Int? = null,
    ) {
        require(count >= 0) { "count must be >= 0" }
        dropRules.computeIfAbsent(apiKey) { mutableListOf() }.add(
            DropRule(
                fromNodeId = fromNodeId,
                toNodeId = toNodeId,
                probability = 1.0,
                remainingDrops = AtomicInteger(count),
            ),
        )
    }

    fun clearDrops() {
        dropRules.clear()
        interceptHooks.clear()
    }

    fun onApiKeyIntercept(
        apiKey: ApiKey,
        predicate: (fromNodeId: Int, toNodeId: Int?) -> Boolean = { _, _ -> true },
        action: suspend (fromNodeId: Int, toNodeId: Int?) -> Boolean,
    ) {
        interceptHooks.computeIfAbsent(apiKey) { mutableListOf() }.add(
            InterceptHook(predicate = predicate, action = action),
        )
    }

    fun setJitterRangeMs(range: LongRange?) {
        jitterRangeMs = range
    }

    override suspend fun intercept(
        fromNodeId: Int,
        toHost: String,
        toPort: Int,
        lane: InterBrokerRpcClient.ChannelLane,
        apiKey: ApiKey,
        apiVersion: Short,
        proceed: suspend () -> BinaryReader?,
    ): BinaryReader? {
        totalIntercepted.incrementAndGet()
        val toNodeId = portToNodeId[toPort]

        if (isBlocked(fromNodeId, toNodeId)) {
            partitionDrops.incrementAndGet()
            recordDrop(apiKey)
            return null
        }

        val hooks = interceptHooks[apiKey]?.toList().orEmpty()
        for (hook in hooks) {
            if (hook.predicate(fromNodeId, toNodeId)) {
                val shouldDrop = hook.action(fromNodeId, toNodeId)
                if (shouldDrop) {
                    recordDrop(apiKey)
                    return null
                }
            }
        }

        if (shouldDropByRule(apiKey, fromNodeId, toNodeId)) {
            recordDrop(apiKey)
            return null
        }

        val jitter = jitterRangeMs
        if (jitter != null && jitter.last > 0L) {
            val delayMs = synchronized(rngLock) {
                if (jitter.first >= jitter.last) jitter.first else rng.nextLong(jitter.first, jitter.last + 1L)
            }
            if (delayMs > 0L) {
                delay(delayMs)
            }
        }

        val response = proceed()
        if (toNodeId != null && isBlocked(fromNodeId = toNodeId, toNodeId = fromNodeId)) {
            partitionDrops.incrementAndGet()
            recordDrop(apiKey)
            return null
        }
        return response
    }

    private fun isBlocked(fromNodeId: Int, toNodeId: Int?): Boolean {
        if (fromNodeId in isolatedNodes) return true
        if (toNodeId != null) {
            if (toNodeId in isolatedNodes) return true
            if (Direction(fromNodeId, toNodeId) in blockedDirections) return true
        }
        return false
    }

    private fun shouldDropByRule(apiKey: ApiKey, fromNodeId: Int, toNodeId: Int?): Boolean {
        val rules = dropRules[apiKey]?.toList() ?: return false
        for (rule in rules) {
            if (rule.fromNodeId != null && rule.fromNodeId != fromNodeId) continue
            if (rule.toNodeId != null && rule.toNodeId != toNodeId) continue
            val counter = rule.remainingDrops
            if (counter != null) {
                while (true) {
                    val cur = counter.get()
                    if (cur <= 0) break
                    if (counter.compareAndSet(cur, cur - 1)) {
                        return true
                    }
                }
            } else {
                val hit = synchronized(rngLock) { rng.nextDouble() < rule.probability }
                if (hit) return true
            }
        }
        return false
    }

    private fun recordDrop(apiKey: ApiKey) {
        totalDropped.incrementAndGet()
        droppedByApiKey.computeIfAbsent(apiKey) { AtomicLong(0L) }.incrementAndGet()
    }

    data class Direction(val fromNodeId: Int, val toNodeId: Int)

    private data class DropRule(
        val fromNodeId: Int?,
        val toNodeId: Int?,
        val probability: Double,
        val remainingDrops: AtomicInteger?,
    )

    private data class InterceptHook(
        val predicate: (fromNodeId: Int, toNodeId: Int?) -> Boolean,
        val action: suspend (fromNodeId: Int, toNodeId: Int?) -> Boolean,
    )

    companion object {
        const val DEFAULT_SEED: Long = 0x4B4F4B41_000304L
    }
}
