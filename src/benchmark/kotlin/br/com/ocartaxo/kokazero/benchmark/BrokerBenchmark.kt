package br.com.ocartaxo.kokazero.benchmark

import br.com.ocartaxo.kokazero.config.FlushMode
import br.com.ocartaxo.kokazero.observability.BrokerMetrics
import br.com.ocartaxo.kokazero.storage.PartitionId
import br.com.ocartaxo.kokazero.storage.PartitionLogStore
import br.com.ocartaxo.kokazero.storage.RecordBatchCodec
import br.com.ocartaxo.kokazero.storage.RecordEntry
import br.com.ocartaxo.kokazero.storage.TopicName
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import java.nio.file.Files
import java.nio.file.Path
import java.util.Locale
import kotlin.math.ceil

private data class BenchmarkOptions(
    val mode: String = "all",
    val flushModes: List<String> = listOf("none", "immediate", "group"),
    val producersList: List<Int> = listOf(16, 32),
    val singleWarmupOps: Int = 150,
    val singleOps: Int = 400,
    val concurrentOps: Int = 1280,
    val payloadBytes: Int = 1024,
    val lingerMs: Long = 0L,
)

fun main(args: Array<String>) = runBlocking {
    val opts = parseArgs(args)
    val topic = TopicName("bench-topic")
    val partition = PartitionId(0)
    val payload = ByteArray(opts.payloadBytes) { (it and 0x7F).toByte() }
    val batchBytes = RecordBatchCodec.encodeBatch(
        records = listOf(
            RecordEntry(
                key = "bench-key".encodeToByteArray(),
                value = payload,
                timestampDelta = 0L,
            ),
        ),
        baseOffset = 0L,
        baseTimestamp = 1_700_000_000_000L,
    )

    println(
        "KoKa Zero Benchmark | mode=${opts.mode} flushModes=${opts.flushModes} " +
            "producers=${opts.producersList} singleOps=${opts.singleOps} concurrentOps=${opts.concurrentOps} " +
            "payloadBytes=${opts.payloadBytes} lingerMs=${opts.lingerMs}",
    )

    for (flushMode in opts.flushModes) {
        if (opts.mode == "all" || opts.mode == "single") {
            runSingleProducer(
                flushMode = flushMode,
                topic = topic,
                partition = partition,
                batchBytes = batchBytes,
                warmupOps = opts.singleWarmupOps,
                measuredOps = opts.singleOps,
                lingerMs = opts.lingerMs,
            )
        }
        if (opts.mode == "all" || opts.mode == "concurrent") {
            for (producerCount in opts.producersList) {
                runConcurrentProducers(
                    flushMode = flushMode,
                    topic = topic,
                    partition = partition,
                    batchBytes = batchBytes,
                    producerCount = producerCount,
                    totalOps = opts.concurrentOps,
                    lingerMs = opts.lingerMs,
                )
            }
        }
    }
}

private suspend fun runSingleProducer(
    flushMode: String,
    topic: TopicName,
    partition: PartitionId,
    batchBytes: ByteArray,
    warmupOps: Int,
    measuredOps: Int,
    lingerMs: Long,
) {
    val tempDir = Files.createTempDirectory("koka-bench-single-$flushMode-")
    try {
        val metrics = BrokerMetrics()
        val store = createStore(tempDir, flushMode, metrics, lingerMs)
        try {
            repeat(warmupOps) {
                store.append(topic, partition, batchBytes)
            }
            val flushesBefore = metrics.snapshot().use.storageFlushes

            val latenciesNs = LongArray(measuredOps)
            val wallStart = System.nanoTime()
            for (i in 0 until measuredOps) {
                val t0 = System.nanoTime()
                store.append(topic, partition, batchBytes)
                latenciesNs[i] = System.nanoTime() - t0
            }
            val wallNs = System.nanoTime() - wallStart
            val flushesDelta = metrics.snapshot().use.storageFlushes - flushesBefore
            printReport(
                scenario = "single-producer",
                flushMode = flushMode,
                producers = 1,
                ops = measuredOps,
                wallNs = wallNs,
                latenciesNs = latenciesNs,
                flushesDelta = flushesDelta,
                metrics = metrics,
            )
        } finally {
            store.close()
        }
    } finally {
        deleteRecursively(tempDir)
    }
}

private suspend fun runConcurrentProducers(
    flushMode: String,
    topic: TopicName,
    partition: PartitionId,
    batchBytes: ByteArray,
    producerCount: Int,
    totalOps: Int,
    lingerMs: Long,
) {
    val tempDir = Files.createTempDirectory("koka-bench-conc-$flushMode-p$producerCount-")
    try {
        val metrics = BrokerMetrics()
        val store = createStore(tempDir, flushMode, metrics, lingerMs)
        try {
            // Warmup outside measurement
            repeat(64) {
                store.append(topic, partition, batchBytes)
            }
            val flushesBefore = metrics.snapshot().use.storageFlushes

            val opsPerProducer = (totalOps / producerCount).coerceAtLeast(1)
            val actualOps = opsPerProducer * producerCount
            val perProducerLatencies = Array(producerCount) { LongArray(opsPerProducer) }

            val wallStart = System.nanoTime()
            val jobs = (0 until producerCount).map { pIdx ->
                kotlinx.coroutines.CoroutineScope(Dispatchers.IO).async {
                    val arr = perProducerLatencies[pIdx]
                    for (i in 0 until opsPerProducer) {
                        val t0 = System.nanoTime()
                        store.append(topic, partition, batchBytes)
                        arr[i] = System.nanoTime() - t0
                    }
                }
            }
            jobs.awaitAll()
            val wallNs = System.nanoTime() - wallStart
            val flushesDelta = metrics.snapshot().use.storageFlushes - flushesBefore

            val merged = LongArray(actualOps)
            var cursor = 0
            for (arr in perProducerLatencies) {
                arr.copyInto(merged, cursor)
                cursor += arr.size
            }

            printReport(
                scenario = "concurrent-p$producerCount",
                flushMode = flushMode,
                producers = producerCount,
                ops = actualOps,
                wallNs = wallNs,
                latenciesNs = merged,
                flushesDelta = flushesDelta,
                metrics = metrics,
            )
        } finally {
            store.close()
        }
    } finally {
        deleteRecursively(tempDir)
    }
}

private fun createStore(
    dir: Path,
    flushMode: String,
    metrics: BrokerMetrics,
    lingerMs: Long,
): PartitionLogStore {
    val parsedMode = FlushMode.parse(flushMode)
    return PartitionLogStore(
        logDir = dir,
        flushMode = parsedMode,
        flushGroupLingerMs = lingerMs,
        segmentBytes = 64 * 1024 * 1024,
        indexIntervalBytes = 4096,
        metrics = metrics,
    )
}

private fun printReport(
    scenario: String,
    flushMode: String,
    producers: Int,
    ops: Int,
    wallNs: Long,
    latenciesNs: LongArray,
    flushesDelta: Long,
    metrics: BrokerMetrics,
) {
    latenciesNs.sort()
    val p50Us = percentile(latenciesNs, 0.50) / 1_000.0
    val p95Us = percentile(latenciesNs, 0.95) / 1_000.0
    val p99Us = percentile(latenciesNs, 0.99) / 1_000.0
    val meanUs = latenciesNs.average() / 1_000.0
    val wallSec = wallNs / 1_000_000_000.0
    val opsPerSec = ops / wallSec
    val fsyncPerOp = flushesDelta.toDouble() / ops.toDouble()
    val snap = metrics.snapshot().use

    println(
        String.format(
            Locale.ROOT,
            "[BENCH] %-15s flush=%-9s producers=%-2d ops=%-5d wallMs=%7.1f ops/s=%8.1f " +
                "p50=%.1fus p95=%.1fus p99=%.1fus mean=%.1fus flushes=%d fsync/op=%.3f diskWrite=%dB",
            scenario,
            flushMode,
            producers,
            ops,
            wallSec * 1000.0,
            opsPerSec,
            p50Us,
            p95Us,
            p99Us,
            meanUs,
            flushesDelta,
            fsyncPerOp,
            snap.storageBytesAppended,
        ),
    )
}

private fun percentile(sorted: LongArray, q: Double): Double {
    if (sorted.isEmpty()) return 0.0
    val rank = ceil(q * sorted.size).toInt().coerceIn(1, sorted.size) - 1
    return sorted[rank].toDouble()
}

private fun parseArgs(args: Array<String>): BenchmarkOptions {
    var opts = BenchmarkOptions()
    for (arg in args) {
        when {
            arg.startsWith("--mode=") -> opts = opts.copy(mode = arg.substringAfter('=').lowercase())
            arg.startsWith("--flush-mode=") -> {
                val modes = arg.substringAfter('=').split(',').map { it.trim().lowercase() }.filter { it.isNotEmpty() }
                opts = opts.copy(flushModes = modes)
            }
            arg.startsWith("--producers=") -> {
                val list = arg.substringAfter('=').split(',').map { it.trim().toInt() }
                opts = opts.copy(producersList = list)
            }
            arg.startsWith("--single-ops=") -> opts = opts.copy(singleOps = arg.substringAfter('=').toInt())
            arg.startsWith("--concurrent-ops=") -> opts = opts.copy(concurrentOps = arg.substringAfter('=').toInt())
            arg.startsWith("--payload-bytes=") -> opts = opts.copy(payloadBytes = arg.substringAfter('=').toInt())
            arg.startsWith("--linger-ms=") -> opts = opts.copy(lingerMs = arg.substringAfter('=').toLong())
        }
    }
    return opts
}

private fun deleteRecursively(root: Path) {
    Files.walk(root).use { stream ->
        stream.sorted(Comparator.reverseOrder()).forEach { Files.deleteIfExists(it) }
    }
}
