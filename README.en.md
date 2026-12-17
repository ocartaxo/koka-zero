<div align="center">

<img src="docs/assets/koka-zero-logo.jpeg" alt="KoKa Zero Logo" width="640" height="360" />

# KoKa Zero — A Kotlin Kafka Implementation From Scratch

[![CI](https://github.com/ocartaxo/koka-zero/actions/workflows/ci.yml/badge.svg)](https://github.com/ocartaxo/koka-zero/actions/workflows/ci.yml)
[![Tag](https://img.shields.io/github/v/tag/ocartaxo/koka-zero?sort=semver&label=tag)](https://github.com/ocartaxo/koka-zero/tags)

**Language:** English (US) | [Português (Brasil)](README.md)

</div>

**KoKa Zero** is a standalone, self-contained broker wire-compatible with the **Apache Kafka Wire Protocol**, designed and implemented from scratch in **Kotlin 2.2.0 (JVM 21)** with structured concurrency via **Kotlin Coroutines** and asynchronous TCP transport on top of **`ktor-network`**.

The project reproduces the end-to-end execution flow of a modern Kafka broker (post-KIP-482 / KRaft): API version negotiation, dynamic topic creation and discovery backed by durable metadata in `__cluster_metadata-0`, concurrent append-only writes in Kafka's native binary **`RecordBatch` v2** format (with hardware-accelerated `CRC32C` verification), sequential consumption by topic `UUID`, and lightweight asynchronous observability (**RED** + **USE**).

---

## Table of Contents

1. [Architectural Highlights](#1-architectural-highlights)
2. [Architecture and Execution Flow](#2-architecture-and-execution-flow)
3. [Supported Kafka Wire Protocol APIs](#3-supported-kafka-wire-protocol-apis)
4. [Package Structure and Responsibilities](#4-package-structure-and-responsibilities)
5. [Prerequisites, Build, Testing, and Running](#5-prerequisites-build-testing-and-running)
6. [Configuration (`server.properties`, Environment, and CLI)](#6-configuration-serverproperties-environment-and-cli)
7. [Reproducible End-to-End Walkthrough](#7-reproducible-end-to-end-walkthrough)
8. [Asynchronous Observability (RED & USE)](#8-asynchronous-observability-red--use)
9. [CI/CD, Releases, and Running with Docker](#9-cicd-releases-and-running-with-docker)
10. [Known Limitations and Next Steps](#10-known-limitations-and-next-steps)
11. [Architecture Decision Records (ADRs)](#11-architecture-decision-records-adrs)

---

## 1. Architectural Highlights

* **100% Coroutines-First & Structured Concurrency**: no `GlobalScope`, no `!!`, and no unnecessary thread blocking. Each TCP connection runs in an isolated coroutine under a `SupervisorJob`, ensuring that client failures or malformed frames never impact neighboring connections or the accept loop.
* **Native Asynchronous Transport (`ktor-network`)**: suspending reads and writes over `ByteReadChannel` / `ByteWriteChannel` with exact length-prefixed framing (4-byte `message_size`), sequential per-socket pipelining, and deterministic graceful shutdown under `NonCancellable`.
* **Native `RecordBatch` v2 Storage & Zero Re-serialization on `Fetch`**: `.log` segments are written directly in Kafka's binary on-disk layout (`magic = 2`, 61-byte header, varint/varlong-encoded records, and Castagnoli `CRC32C` checksums via `java.util.zip.CRC32C`). On `Fetch`, stored batches are served byte-for-byte directly from disk without re-encoding.
* **True Parallelism Without Global Contention**:
  * **Lock-free metadata reads** backed by immutable snapshots published through `StateFlow<MetadataSnapshot>`.
  * **Fine-grained per-partition writes** serialized by a dedicated `kotlinx.coroutines.sync.Mutex` per `(TopicName, PartitionId)`, with disk I/O confined to `Dispatchers.IO`.
* **Defensive Systems Programming**: configurable `max.request.size` limit enforced before allocating frame buffers, pre-allocation bounds checking on `COMPACT_ARRAY`/`COMPACT_BYTES` lengths to defend against memory exhaustion (OOM/DoS) attacks, and strict path normalization to prevent path traversal.

---

## 2. Architecture and Execution Flow

```mermaid
flowchart LR
    Client["Kafka TCP Clients<br/>(Producers / Consumers / Admin)"]
    subgraph BrokerRuntime["BrokerRuntime (Root CoroutineScope + SupervisorJob)"]
        TCP["KafkaServer<br/>ktor-network + ActorSelectorManager<br/>(1 Coroutine per Connection)"]
        Router["RequestRouter (suspend)<br/>Header v1/v2 + RED Metrics"]
        subgraph Handlers["API Handlers (suspend)"]
            AV["ApiVersions (18)<br/>v0–v4"]
            CT["CreateTopics (19)<br/>v5–v7"]
            MD["Metadata (3)<br/>v9–v12"]
            DTP["DescribeTopicPartitions (75)<br/>v0"]
            PR["Produce (0)<br/>v9–v11"]
            FE["Fetch (1)<br/>v13–v16"]
        end
        Meta["ClusterMetadata<br/>StateFlow#lt;MetadataSnapshot#gt;<br/>(Lock-Free Reads)"]
        Store["PartitionLogStore<br/>Mutex per (Topic, Partition)<br/>+ withContext(Dispatchers.IO)"]
        Obs["BrokerMetrics & MetricsReporter<br/>(Per-ApiKey RED + TCP/Disk USE)"]
    end
    Disk[("Append-Only Segments (.log)<br/>__cluster_metadata-0/<br/>#lt;topic#gt;-#lt;partition#gt;/00000000000000000000.log")]

    Client <==>|"Big-Endian Frames<br/>[message_size + payload]"| TCP
    TCP --> Router
    TCP -.->|"USE Metrics"| Obs
    Router --> AV & CT & MD & DTP & PR & FE
    Router -.->|"RED Metrics"| Obs
    CT -->|"Register Topic + UUID"| Meta
    MD & DTP & PR & FE -->|"O(1) Snapshot"| Meta
    Meta <==>|"TOPIC_RECORD &<br/>PARTITION_RECORD"| Store
    PR -->|"Append RecordBatch v2"| Store
    FE -->|"Positional FileChannel Read"| Store
    Store -.->|"Disk I/O Metrics"| Obs
    Store <==>|"CRC32C + optional fsync"| Disk
```

---

## 3. Supported Kafka Wire Protocol APIs

| API Key | API Name | Supported Versions | Request Header | Response Header | Implementation Highlights | Status |
| :---: | :--- | :---: | :---: | :---: | :--- | :---: |
| `0` | **`Produce`** | `v9 – v11` | `v2` (flexible) | `v1` (flexible) | Multi-topic/multi-partition support, two-stage validation, `__cluster_metadata` write protection, sequential `base_offset` assignment, and `CRC32C` verification. | Complete |
| `1` | **`Fetch`** | `v13 – v16` | `v2` (flexible) | `v1` (flexible) | Topic resolution by `topic_id` (`UUID`, KIP-516), KIP-903 compatible (`v15+`), `partition_max_bytes`/`max_bytes` budgeting, `UNKNOWN_TOPIC_ID (100)`, and byte-for-byte `.log` streaming. | Complete |
| `3` | **`Metadata`** | `v9 – v12` | `v2` (flexible) | `v1` (flexible) | Broker/controller topology reporting, full cluster discovery (`topics = null`), or filtered lookup by name/`UUID`. | Complete |
| `18` | **`ApiVersions`** | `v0 – v4` | `v1` (`v0–v2`) / `v2` (`v3–v4`) | `v0` (always) | KIP-511 negotiation with `v0` fallback (`UNSUPPORTED_VERSION = 35`) and automatic capability discovery from `RequestRouter`. | Complete |
| `19` | **`CreateTopics`** | `v5 – v7` | `v2` (flexible) | `v1` (flexible) | Topic name and partition validation, `validate_only` and manual replica assignments support, `UUID` generation, and atomic persistence to `__cluster_metadata-0`. | Complete |
| `75` | **`DescribeTopicPartitions`** | `v0` | `v2` (flexible) | `v1` (flexible) | KIP-966: alphabetical sorting by `topic_name`, detailed partition metadata, and `UNKNOWN_TOPIC_OR_PARTITION (3)` with a zero `UUID` for missing topics. | Complete |

---

## 4. Package Structure and Responsibilities

```text
.
├── .github/
│   ├── workflows/
│   │   ├── ci.yml                              # CI orchestrator (PR/main -> _gradle-build + _docker-pipeline)
│   │   ├── release.yml                         # Release orchestrator (verify SemVer/main -> CI -> GHCR Cosign + jlink bundles -> Release)
│   │   ├── _gradle-build.yml                   # Reusable Gradle workflow (check, Kover, installDist, distTar/distZip)
│   │   └── _docker-pipeline.yml                # Reusable Docker workflow (smoke test, Trivy, multi-arch GHCR, Cosign & jlink)
│   └── dependabot.yml                          # Weekly dependency updates (Gradle, GitHub Actions, and Docker)
├── scripts/
│   └── docker-smoke-test.sh                    # Reusable smoke test for container images and standalone jlink bundles
├── Dockerfile                                  # Multi-target BuildKit (runtime-prebuilt, standalone-bundle jlink, and local runtime)
├── gradle.properties                           # Canonical project version (version=0.1.0) and Gradle caching/parallelism
├── build.gradle.kts                            # Gradle Kotlin DSL build (JVM Toolchain 21, Application, Kover)
├── settings.gradle.kts                         # Root project definition (koka-zero)
├── gradle/libs.versions.toml                   # Centralized Version Catalog (Kotlin 2.2.0, Coroutines 1.10.2, Ktor 3.1.3)
├── docs/adr/                                   # Architecture Decision Records (ADR-0001 through ADR-0007)
└── src/
    ├── main/
    │   ├── kotlin/br/com/ocartaxo/kokazero/
    │   │   ├── App.kt                          # BrokerRuntime (composition root), CLI/env bootstrap, and graceful shutdown
    │   │   ├── config/
    │   │   │   └── BrokerConfig.kt             # Immutable configuration (Defaults < server.properties < Env < CLI)
    │   │   ├── protocol/
    │   │   │   ├── ApiKey.kt                   # Strongly typed Kafka Wire Protocol API key enum
    │   │   │   ├── ErrorCode.kt                # Official Kafka error codes (NONE, CORRUPT_MESSAGE, UNKNOWN_TOPIC_ID, etc.)
    │   │   │   ├── ProtocolTypes.kt            # CorrelationId (value class), TaggedField, and ProtocolDecodeException
    │   │   │   ├── BinaryReader.kt             # Big-endian reader + varints/COMPACT_*/TAG_BUFFER with anti-OOM guards
    │   │   │   ├── BinaryWriter.kt             # Big-endian writer + exact writeSizePrefixed framing
    │   │   │   ├── Headers.kt                  # RequestHeader (v1/v2) and sealed interface ResponseHeader (V0/V1)
    │   │   │   └── Crc32c.kt                   # Native Castagnoli CRC32C checksum (JDK 21)
    │   │   ├── broker/
    │   │   │   ├── KafkaServer.kt              # Asynchronous TCP server (ktor-network + SupervisorJob)
    │   │   │   └── RequestRouter.kt            # Suspending dispatcher by ApiKey + RED instrumentation
    │   │   ├── api/
    │   │   │   ├── ApiHandler.kt               # ApiHandler, ApiResponse, and ApiVersionRange contracts
    │   │   │   ├── ApiVersionsApi.kt           # ApiVersions handler (v0–v4)
    │   │   │   ├── CreateTopicsApi.kt          # CreateTopics handler (v5–v7)
    │   │   │   ├── MetadataApi.kt              # Metadata handler (v9–v12)
    │   │   │   ├── DescribeTopicPartitionsApi.kt # DescribeTopicPartitions handler (v0)
    │   │   │   ├── ProduceApi.kt               # Produce handler (v9–v11)
    │   │   │   └── FetchApi.kt                 # Fetch handler (v13–v16)
    │   │   ├── metadata/
    │   │   │   ├── MetadataModels.kt           # TopicMetadata, PartitionMetadata, MetadataSnapshot, and MetadataRecord
    │   │   │   ├── MetadataRecordCodec.kt      # Binary KRaft codec (TOPIC_RECORD = 2, PARTITION_RECORD = 3)
    │   │   │   └── ClusterMetadata.kt          # Replay/persistence on __cluster_metadata-0 + lock-free StateFlow
    │   │   ├── storage/
    │   │   │   ├── StorageTypes.kt             # TopicName, PartitionId, LogOffset, LogReadResult, and TopicValidator
    │   │   │   ├── RecordBatchCodec.kt         # Native RecordBatch v2 codec (61-byte header + v2 records)
    │   │   │   └── PartitionLogStore.kt        # Async append-only engine with per-partition Mutex and CRC32C checks
    │   │   └── observability/
    │   │       ├── BrokerMetrics.kt            # Lock-free RED (per-ApiKey) and USE (TCP/network/disk) counters
    │   │       └── MetricsReporter.kt          # Periodic reporter running in a structured child coroutine
    │   └── resources/logback.xml               # Structured SLF4J/Logback logging configuration
    └── test/
        └── kotlin/br/com/ocartaxo/kokazero/    # 64 unit tests, binary fixtures, and E2E TCP suites with broker restart
```

---

## 5. Prerequisites, Build, Testing, and Running

### Prerequisites
* **JDK 21** installed (the bundled Gradle Wrapper `8.14` automatically configures `jvmToolchain(21)`).
* Linux, macOS, or Windows (no external services such as ZooKeeper or Docker are required).

### Build and Run the Full Test Suite
```bash
# Compile production/test sources and run the full JUnit 5 suite (64 tests)
./gradlew check

# Run tests only with plain console output
./gradlew test --console=plain

# Build an executable distribution (build/install/koka-zero/bin/koka-zero)
./gradlew installDist
```

### Run the Standalone Broker
Using command-line arguments:
```bash
./gradlew run --args="--broker-id=0 --host=0.0.0.0 --port=9092 --log-dirs=/tmp/koka-zero-logs --flush-on-produce=true"
```

Or by passing a `server.properties` file:
```properties
# server.properties
broker.id=0
host.name=0.0.0.0
port=9092
log.dirs=/tmp/koka-zero-logs
max.request.size=1048576
flush.on.produce=true
metrics.report.interval.ms=30000
```

```bash
./gradlew run --args="--config /path/to/server.properties"
```

---

## 6. Configuration (`server.properties`, Environment, and CLI)

`BrokerConfig` strictly enforces the following precedence order:
**`Defaults < server.properties < Environment Variables < CLI Flags`**.

| Property (`server.properties`) | Environment Variable | CLI Flag | Default | Description |
| :--- | :--- | :--- | :---: | :--- |
| `broker.id` | `KAFKA_BROKER_ID` | `--broker-id` | `0` | Non-negative integer identifier for the broker. |
| `host.name` | `KAFKA_HOST` | `--host` | `0.0.0.0` | TCP bind address / network interface. |
| `port` | `KAFKA_PORT` | `--port` | `9092` | TCP listen port (`0` selects an ephemeral port automatically). |
| `log.dirs` | `KAFKA_LOG_DIRS` | `--log-dirs` / `--log-dir` | `/tmp/koka-zero-logs` | Base directory for `.log` segments and `__cluster_metadata-0`. |
| `max.request.size` | `KAFKA_MAX_REQUEST_SIZE` | `--max-request-size` | `1048576` (1 MiB) | Maximum allowed TCP frame size (`16 B .. 100 MiB`). |
| `flush.on.produce` | `KAFKA_FLUSH_ON_PRODUCE` | `--flush-on-produce` | `false` | When `true`, calls `FileChannel.force(false)` (`fsync`) on every `Produce`. |
| `metrics.report.interval.ms` | `KAFKA_METRICS_INTERVAL_MS` | `--metrics-interval-ms` | `60000` | Interval for periodic RED/USE metric logs (`0` disables reporting). |
| *(File path)* | `KAFKA_CONFIG_FILE` | `--config` *(or positional)* | — | Optional `.properties` file loaded at startup. |

Ad-hoc property overrides can also be supplied via `--override key=value` (e.g., `--override max.request.size=2097152`).

---

## 7. Reproducible End-to-End Walkthrough

### Option 1 — Run the Automated End-to-End Test Suite (with Broker Restart)
`BrokerEndToEndIntegrationTest` exercises the complete lifecycle over real TCP sockets: `ApiVersions (v4)` -> `CreateTopics (v7)` -> `Metadata (v12)` -> `DescribeTopicPartitions (v0)` -> concurrent `Produce (v11)` across 8 connections -> `Fetch (v16)` -> **Broker Shutdown & Restart** -> `__cluster_metadata-0` recovery and offset continuity:

```bash
./gradlew test --tests "br.com.ocartaxo.kokazero.BrokerEndToEndIntegrationTest" --info
```

### Option 2 — Interact Using Standard Kafka Clients (`kcat` / Official Apache Kafka CLI)
1. **Start KoKa Zero** in Terminal 1:
   ```bash
   ./gradlew run --args="--port=9092 --log-dirs=/tmp/koka-demo --flush-on-produce=true --metrics-interval-ms=15000"
   ```
2. **Create a topic, produce records, and consume them** in Terminal 2 (using Apache Kafka 3.7+ CLI tools or any client compatible with `Produce v9–v11` and `Fetch v13–v16`):
   ```bash
   # Create topic "events" with 2 partitions (CreateTopics API)
   kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic events --partitions 2 --replication-factor 1

   # Inspect topic metadata and partitions (Metadata / DescribeTopicPartitions API)
   kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --describe --topic events

   # Produce events (Produce API)
   printf "order-1:created\norder-2:paid\norder-3:shipped\n" | \
     kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic events \
       --property parse.key=true --property key.separator=:

   # Consume from the beginning (Fetch API)
   kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic events \
     --from-beginning --property print.key=true --max-messages 3
   ```
3. **Inspect the native segment files persisted on disk**:
   ```bash
   ls -lh /tmp/koka-demo/
   # __cluster_metadata-0/00000000000000000000.log
   # events-0/00000000000000000000.log
   # events-1/00000000000000000000.log
   ```
   If you stop the broker (`Ctrl+C`) and restart it pointing at `--log-dirs=/tmp/koka-demo`, the `events` topic, its `UUID`, and all persisted messages remain intact and immediately readable.

---

## 8. Asynchronous Observability (RED & USE)

The `br.com.ocartaxo.kokazero.observability` package gathers contention-free in-memory telemetry backed by `LongAdder` and `AtomicLong`:

* **Per-`ApiKey` RED Metrics** (`ApiRedSnapshot`):
  * **Rate / Volume**: total `requests` dispatched per API key (`PRODUCE`, `FETCH`, `METADATA`, `API_VERSIONS`, `CREATE_TOPICS`, `DESCRIBE_TOPIC_PARTITIONS`) plus `unknownApiRequests`.
  * **Errors**: `errors` incremented both on protocol/version failures and whenever a handler returns a non-zero Kafka error code (`error_code != 0`).
  * **Duration**: `avgLatencyMs` and `maxLatencyMs` measured using the monotonic `System.nanoTime()` clock.
* **Resource USE Metrics** (`UseMetricsSnapshot`):
  * **Utilization & Saturation**: `activeConnections`, `peakConnections`, `totalConnectionsAccepted`, `bytesRead`, `bytesWritten`, `storageBytesAppended`, and `storageBytesRead`.
  * **Errors**: `protocolErrors` (frames outside the `10..maxRequestBytes` range or corrupted binary payloads).

`MetricsReporter` runs as a child coroutine inside `KafkaServer`'s `serverScope`, emitting structured summaries periodically and during graceful shutdown:

```text
BrokerMetrics[brokerId=0 | USE: activeConn=0, peakConn=8, accepted=10, netIn=2148B, netOut=1892B, diskWrite=1124B, diskRead=1460B, protoErr=0 | RED: PRODUCE(req=8,err=0,avgMs=0.42,maxMs=1.15), FETCH(req=1,err=0,avgMs=0.31,maxMs=0.31), METADATA(req=1,err=0,avgMs=0.18,maxMs=0.18), CREATE_TOPICS(req=1,err=0,avgMs=1.04,maxMs=1.04), unknownApiReq=0]
```

---

## 9. CI/CD, Releases, and Running with Docker

### CI/CD Pipeline (GitHub Actions — *Build Once, Verify Everywhere*)
* **CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml))**: triggered on `push` to `main`, `pull_request`, and `workflow_dispatch` with least-privilege permissions (`contents: read`) and SHA-pinned Actions. Calls [`_gradle-build.yml`](.github/workflows/_gradle-build.yml) (single compile, test suite, Kover coverage, and `installDist`) and [`_docker-pipeline.yml`](.github/workflows/_docker-pipeline.yml) (live smoke test via [`scripts/docker-smoke-test.sh`](scripts/docker-smoke-test.sh) plus **Trivy** `HIGH/CRITICAL` vulnerability scan).
* **CD / Release ([`.github/workflows/release.yml`](.github/workflows/release.yml))**: triggered by `vX.Y.Z` / `vX.Y.Z-rc.N` tag pushes (or `workflow_dispatch` from `main`). Enforces strict SemVer 2.0.0 matching [`gradle.properties`](gradle.properties) and `main` branch ancestry, runs full CI, packages both **universal JVM distributions** (`.tar.gz` / `.zip`) and **standalone Linux `amd64`/`arm64` bundles with an embedded minimal JRE 21 via `jlink`**, publishes and keyless-signs (**Sigstore Cosign OIDC** + `provenance`/`sbom`) the multi-arch (`linux/amd64,linux/arm64`) **GHCR** image, and creates the **GitHub Release** with unified `SHA256SUMS`.
* **Dependabot ([`.github/dependabot.yml`](.github/dependabot.yml))**: checks weekly for Gradle dependency, GitHub Actions, and Docker base image updates.

### Cutting a New Release & Verifying Cosign Signatures
```bash
# 1. Ensure `version=X.Y.Z` in gradle.properties is committed on main
git tag v0.1.0
git push origin v0.1.0

# 2. Verify the keyless Cosign signature on the published GHCR image
cosign verify ghcr.io/ocartaxo/koka-zero:v0.1.0 \
  --certificate-identity-regexp '^https://github\.com/ocartaxo/koka-zero/\.github/workflows/_docker-pipeline\.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

### Running the Broker with Docker
Build locally or pull the published image from GHCR (`ghcr.io/ocartaxo/koka-zero`):

```bash
# Build the multi-stage image locally (JRE 21 Alpine, non-root user)
docker build -t koka-zero:local .

# Run with a named volume for persistence and port 9092 exposed
docker run --rm -it \
  --name koka-zero \
  -p 9092:9092 \
  -v koka-zero-data:/var/lib/kafka/data \
  -e KAFKA_FLUSH_ON_PRODUCE=true \
  ghcr.io/ocartaxo/koka-zero:latest
```

To start with a custom `server.properties` file or CLI flags (the exec-form `ENTRYPOINT` forwards arguments directly to the JVM and preserves `SIGTERM` handling):

```bash
docker run --rm -it \
  -p 9092:9092 \
  -v koka-zero-data:/var/lib/kafka/data \
  -v "$(pwd)/server.properties:/etc/koka-zero/server.properties:ro" \
  ghcr.io/ocartaxo/koka-zero:latest \
  --config /etc/koka-zero/server.properties
```

---

## 10. Known Limitations and Next Steps

As a standalone replica focused on the core broker architecture, the following capabilities are deliberately out of scope for now and represent natural next steps:

1. **Segment Rotation and Sparse Indexes (`.index` / `.timeindex`)**: each partition currently writes to a single active segment (`00000000000000000000.log`) scanned sequentially by 61-byte headers; adding size-based rotation (`segment.bytes`) and binary `offset -> file position` indexes will reduce lookups on large logs to $O(\log N)$.
2. **Time/Size-Based Retention and Log Compaction**: asynchronous cleanup of expired segments (`retention.ms`) and key-based log compaction.
3. **True Long Polling for `Fetch` (`max_wait_ms` / `min_bytes`)**: `FetchApi` currently returns available batches immediately (or an empty response when caught up to the `high_watermark`); waking suspended consumers via `SharedFlow` upon new appends will cut down idle polling.
4. **Consumer Group Coordination (`FindCoordinator`, `JoinGroup`, `SyncGroup`, `OffsetCommit`, `OffsetFetch` / KIP-848)**: persisting consumer group offsets in the internal `__consumer_offsets` topic.
5. **Batch Compression (`gzip`, `snappy`, `lz4`, `zstd`) and Transactions (`InitProducerId`, LSO, `READ_COMMITTED` isolation)**.
6. **Multi-Broker Replication and Full Raft Consensus (KRaft)**: leader election, ISR replication across multiple nodes, and compacted `__cluster_metadata` snapshots.

---

## 11. Architecture Decision Records (ADRs)

All design decisions, evaluated alternatives, and concrete implementation trade-offs are documented under [`docs/adr/`](docs/README.md) *(currently written in Portuguese)*:

* [**ADR Index**](docs/README.md)
* [**ADR-0001** — Modular Architecture and Idiomatic Kotlin](./docs/adr/0001-arquitetura-modular-e-kotlin-idiomatico.md)
* [**ADR-0002** — Structured Concurrency with Coroutines and `ktor-network`](./docs/adr/0002-concorrencia-estruturada-com-coroutines-e-ktor-network.md)
* [**ADR-0003** — Custom Binary Codec and Defensive Programming](./docs/adr/0003-codec-binario-e-programacao-defensiva.md)
* [**ADR-0004** — Append-Only Storage, Per-Partition `Mutex`, and Durability](./docs/adr/0004-armazenamento-append-only-mutex-por-particao-e-durabilidade.md)
* [**ADR-0005** — Durable Metadata Management and Immutable Snapshots](./docs/adr/0005-gestao-de-metadados-e-snapshots-imutaveis.md)
* [**ADR-0006** — Binary-Contract Testing Strategy and RED/USE Observability](./docs/adr/0006-estrategia-de-testes-e-observabilidade.md)
* [**ADR-0007** — CI/CD Pipeline, Distributable Packaging, and Secure Containerization](./docs/adr/0007-pipeline-ci-cd-e-empacotamento.md)
