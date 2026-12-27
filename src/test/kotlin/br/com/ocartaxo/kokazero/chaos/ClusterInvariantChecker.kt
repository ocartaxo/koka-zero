package br.com.ocartaxo.kokazero.chaos

import br.com.ocartaxo.kokazero.BrokerRuntime
import br.com.ocartaxo.kokazero.protocol.ApiKey
import br.com.ocartaxo.kokazero.raft.RaftRole
import br.com.ocartaxo.kokazero.storage.LogOffset
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.TopicName
import br.com.ocartaxo.kokazero.storage.TopicPartition
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import java.time.Duration
import java.util.Properties
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong
import org.apache.kafka.common.TopicPartition as KafkaTopicPartition

/**
 * Independent invariant checker for multi-broker KRaft chaos tests.
 *
 * Continuously samples cluster consensus and partition watermark state during fault injection and
 * performs post-recovery audits across four invariants:
 * 1. At most 1 KRaft leader per Raft term (`<= 1 leader/term`).
 * 2. Monotonicity and bounds of `High Watermark` (`HW`) and `Last Stable Offset` (`LSO <= HW <= LEO`).
 * 3. Zero loss of `acks = -1` acknowledged records on active partition logs.
 * 4. Zero leakage of aborted transactions and zero duplicate keys under `READ_COMMITTED`.
 */
class ClusterInvariantChecker(
    private val nodesProvider: () -> Map<Int, BrokerRuntime>,
    private val watchedTopics: Set<String>,
    private val transport: FaultInjectingRpcTransport? = null,
) {
    data class AcksAllRecordExpectation(
        val topic: String,
        val partition: Int,
        val offset: Long,
        val key: String,
        val value: String,
    )

    data class InvariantViolation(
        val invariant: String,
        val detail: String,
    )

    data class ChaosReport(
        val scenario: String,
        val seed: Long,
        val samplesCollected: Long,
        val maxObservedTerm: Long,
        val distinctTermsObserved: Int,
        val hwLsoChecks: Long,
        val acksAllVerifiedCount: Int,
        val readCommittedVerifiedCount: Int,
        val totalRpcIntercepted: Long,
        val totalRpcDropped: Long,
        val partitionDrops: Long,
        val droppedByApiKey: Map<ApiKey, Long>,
        val violations: List<InvariantViolation>,
    ) {
        fun format(): String = buildString {
            appendLine("=== ClusterInvariantChecker Report [$scenario] ===")
            appendLine("seed=0x${seed.toULong().toString(16)}, samples=$samplesCollected, maxTerm=$maxObservedTerm, distinctTerms=$distinctTermsObserved")
            appendLine("hwLsoChecks=$hwLsoChecks, acksAllVerified=$acksAllVerifiedCount, readCommittedVerified=$readCommittedVerifiedCount")
            appendLine("rpcIntercepted=$totalRpcIntercepted, rpcDropped=$totalRpcDropped, partitionDrops=$partitionDrops, droppedByApi=$droppedByApiKey")
            appendLine("violations=${violations.size}")
            for (v in violations) {
                appendLine("  VIOLATION [${v.invariant}]: ${v.detail}")
            }
        }
    }

    private val violations = CopyOnWriteArrayList<InvariantViolation>()
    private val leadersByTerm = ConcurrentHashMap<Long, MutableSet<Int>>()
    private val lastHwByNodePartition = ConcurrentHashMap<Pair<Int, TopicPartition>, Long>()
    private val lastLsoByNodePartition = ConcurrentHashMap<Pair<Int, TopicPartition>, Long>()
    private val acksAllExpectations = CopyOnWriteArrayList<AcksAllRecordExpectation>()
    private val expectedCommittedByKey = ConcurrentHashMap<String, String>()
    private val abortedKeys = ConcurrentHashMap.newKeySet<String>()

    private val samplesCount = AtomicLong(0L)
    private val hwLsoChecksCount = AtomicLong(0L)
    private val readCommittedCheckedCount = AtomicLong(0L)

    @Volatile
    private var samplerJob: Job? = null

    fun recordAcksAllWrite(topic: String, partition: Int, offset: Long, key: String, value: String) {
        acksAllExpectations.add(AcksAllRecordExpectation(topic, partition, offset, key, value))
    }

    fun recordCommittedExpectation(key: String, value: String) {
        expectedCommittedByKey[key] = value
    }

    fun recordAbortedKey(key: String) {
        abortedKeys.add(key)
    }

    fun startSampling(scope: CoroutineScope, intervalMs: Long = 25L) {
        if (samplerJob?.isActive == true) return
        samplerJob = scope.launch(Dispatchers.Default + CoroutineName("koka-chaos-invariant-sampler")) {
            while (isActive) {
                try {
                    sampleOnce()
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    violations.add(InvariantViolation("SAMPLER_ERROR", e.message ?: e.javaClass.simpleName))
                }
                delay(intervalMs)
            }
        }
    }

    suspend fun stopSampling() {
        val job = samplerJob
        samplerJob = null
        if (job != null) {
            job.cancelAndJoin()
        }
    }

    suspend fun sampleOnce() {
        samplesCount.incrementAndGet()
        val liveNodes = nodesProvider().values.filter { it.isActive }
        for (node in liveNodes) {
            val status = node.kraftController.currentStatus()
            if (status.role == RaftRole.LEADER) {
                val leaders = leadersByTerm.computeIfAbsent(status.currentTerm) { ConcurrentHashMap.newKeySet() }
                leaders.add(node.config.nodeId)
                if (leaders.size > 1) {
                    violations.add(
                        InvariantViolation(
                            "SINGLE_LEADER_PER_TERM",
                            "Multiple leaders observed for term ${status.currentTerm}: ${leaders.sorted()}",
                        ),
                    )
                }
            }

            val snap = node.metadata.currentSnapshot()
            for (topicNameStr in watchedTopics) {
                val topicName = TopicName(topicNameStr)
                val topicMeta = snap.topicsByName[topicName] ?: continue
                for (partMeta in topicMeta.partitions) {
                    if (partMeta.leaderId != node.config.nodeId) continue
                    val tp = TopicPartition(topicName, partMeta.partitionId)
                    val leo = node.logStore.nextOffset(topicName, partMeta.partitionId)
                    val hw = node.replicaManager.committedHighWatermark(tp, leo)
                    val lso = node.transactionCoordinator.lastStableOffset(tp, hw)
                    hwLsoChecksCount.incrementAndGet()

                    if (hw.value > leo.value) {
                        violations.add(
                            InvariantViolation(
                                "HW_BOUND",
                                "Node ${node.config.nodeId} ${tp.topic.value}-${tp.partition.value}: HW=${hw.value} > LEO=${leo.value}",
                            ),
                        )
                    }
                    if (lso.value > hw.value) {
                        violations.add(
                            InvariantViolation(
                                "LSO_BOUND",
                                "Node ${node.config.nodeId} ${tp.topic.value}-${tp.partition.value}: LSO=${lso.value} > HW=${hw.value}",
                            ),
                        )
                    }

                    val key = node.config.nodeId to tp
                    val prevHw = lastHwByNodePartition.put(key, hw.value)
                    if (prevHw != null && hw.value < prevHw) {
                        violations.add(
                            InvariantViolation(
                                "HW_MONOTONICITY",
                                "Node ${node.config.nodeId} ${tp.topic.value}-${tp.partition.value}: HW regressed $prevHw -> ${hw.value}",
                            ),
                        )
                    }
                    val prevLso = lastLsoByNodePartition.put(key, lso.value)
                    if (prevLso != null && lso.value < prevLso) {
                        violations.add(
                            InvariantViolation(
                                "LSO_MONOTONICITY",
                                "Node ${node.config.nodeId} ${tp.topic.value}-${tp.partition.value}: LSO regressed $prevLso -> ${lso.value}",
                            ),
                        )
                    }
                }
            }
        }
    }

    suspend fun auditFinalInvariants(
        scenario: String,
        bootstrapServers: String,
        readCommittedTopics: Set<String> = emptySet(),
    ): ChaosReport {
        sampleOnce()
        val liveNodes = nodesProvider()

        // Audit 3: 0 loss in acks = -1
        for (exp in acksAllExpectations) {
            val topicName = TopicName(exp.topic)
            val partId = PartitionId(exp.partition)
            val leaderId = liveNodes.values.firstNotNullOfOrNull { rt ->
                rt.metadata.getTopic(topicName)?.findPartition(partId)?.leaderId?.takeIf { it >= 0 }
            }
            val leaderRuntime = leaderId?.let { liveNodes[it] }
            if (leaderRuntime == null) {
                violations.add(
                    InvariantViolation(
                        "ACKS_ALL_DURABILITY",
                        "No live leader found for ${exp.topic}-${exp.partition} to verify offset ${exp.offset}",
                    ),
                )
                continue
            }

            val raw = leaderRuntime.logStore.read(
                topic = topicName,
                partition = partId,
                fetchOffset = LogOffset(exp.offset),
                maxBytes = Int.MAX_VALUE,
            )
            val batches = RecordBatchCodec.decodeAllBatches(raw.recordsBytes)
            var matched = false
            for (batch in batches) {
                for ((idx, rec) in batch.records.withIndex()) {
                    val recOffset = batch.baseOffset + idx.toLong()
                    if (recOffset == exp.offset) {
                        val actualKey = rec.key?.decodeToString()
                        val actualVal = rec.value?.decodeToString()
                        if (actualKey == exp.key && actualVal == exp.value) {
                            matched = true
                        }
                    }
                }
            }
            if (!matched) {
                violations.add(
                    InvariantViolation(
                        "ACKS_ALL_DURABILITY",
                        "Missing or mismatched acks=-1 record ${exp.topic}-${exp.partition}@${exp.offset} (${exp.key}=${exp.value}) on leader $leaderId",
                    ),
                )
            }
        }

        // Audit 4: 0 leakage and 0 duplication in READ_COMMITTED
        if (readCommittedTopics.isNotEmpty() && (expectedCommittedByKey.isNotEmpty() || abortedKeys.isNotEmpty())) {
            val seenCommitted = HashMap<String, String>()
            val topicPartitions = liveNodes.values.first().let { ref ->
                readCommittedTopics.flatMap { topicStr ->
                    val t = ref.metadata.getTopic(TopicName(topicStr))
                    t?.partitions?.map { KafkaTopicPartition(topicStr, it.partitionId.value) }.orEmpty()
                }
            }

            KafkaConsumer<String, String>(
                Properties().apply {
                    put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
                    put(ConsumerConfig.GROUP_ID_CONFIG, "chaos-invariant-audit-${System.nanoTime()}")
                    put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
                    put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed")
                    put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
                    put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")
                },
            ).use { consumer ->
                consumer.assign(topicPartitions)
                topicPartitions.forEach { consumer.seek(it, 0L) }

                withTimeout(10_000L) {
                    var idlePolls = 0
                    while (seenCommitted.size < expectedCommittedByKey.size || idlePolls < 3) {
                        val records = consumer.poll(Duration.ofMillis(100))
                        if (records.isEmpty) {
                            idlePolls += 1
                        } else {
                            idlePolls = 0
                            for (rec in records) {
                                readCommittedCheckedCount.incrementAndGet()
                                val key = rec.key()
                                val value = rec.value()
                                if (key in abortedKeys) {
                                    violations.add(
                                        InvariantViolation(
                                            "READ_COMMITTED_LEAK",
                                            "Aborted record leaked in READ_COMMITTED: $key=$value on ${rec.topic()}-${rec.partition()}@${rec.offset()}",
                                        ),
                                    )
                                }
                                val prev = seenCommitted.put(key, value)
                                if (prev != null) {
                                    violations.add(
                                        InvariantViolation(
                                            "READ_COMMITTED_DUPLICATE",
                                            "Duplicate key '$key' observed in READ_COMMITTED (prev='$prev', new='$value')",
                                        ),
                                    )
                                }
                            }
                        }
                        if (seenCommitted.size >= expectedCommittedByKey.size && idlePolls >= 2) break
                    }
                }
            }

            for ((expectedKey, expectedValue) in expectedCommittedByKey) {
                val actual = seenCommitted[expectedKey]
                if (actual == null) {
                    violations.add(
                        InvariantViolation(
                            "READ_COMMITTED_MISSING",
                            "Committed record missing in READ_COMMITTED: $expectedKey=$expectedValue",
                        ),
                    )
                } else if (actual != expectedValue) {
                    violations.add(
                        InvariantViolation(
                            "READ_COMMITTED_MISMATCH",
                            "Committed record value mismatch for '$expectedKey': expected='$expectedValue', actual='$actual'",
                        ),
                    )
                }
            }
        }

        val maxTerm = leadersByTerm.keys.maxOrNull() ?: 0L
        return ChaosReport(
            scenario = scenario,
            seed = transport?.seed ?: FaultInjectingRpcTransport.DEFAULT_SEED,
            samplesCollected = samplesCount.get(),
            maxObservedTerm = maxTerm,
            distinctTermsObserved = leadersByTerm.size,
            hwLsoChecks = hwLsoChecksCount.get(),
            acksAllVerifiedCount = acksAllExpectations.size,
            readCommittedVerifiedCount = readCommittedCheckedCount.get().toInt(),
            totalRpcIntercepted = transport?.totalIntercepted?.get() ?: 0L,
            totalRpcDropped = transport?.totalDropped?.get() ?: 0L,
            partitionDrops = transport?.partitionDrops?.get() ?: 0L,
            droppedByApiKey = transport?.droppedByApiKey?.mapValues { it.value.get() } ?: emptyMap(),
            violations = violations.toList(),
        )
    }
}
