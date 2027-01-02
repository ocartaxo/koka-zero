<div align="center">

<img src="docs/assets/koka-zero-logo.jpeg" alt="KoKa Zero Logo" />

# KoKa Zero — A Functional & Distributed Apache Kafka Replica in Kotlin (Coroutines-First)

[![CI](https://github.com/ocartaxo/koka-zero/actions/workflows/ci.yml/badge.svg)](https://github.com/ocartaxo/koka-zero/actions/workflows/ci.yml)
[![Tag](https://img.shields.io/github/v/tag/ocartaxo/koka-zero?sort=semver&label=tag)](https://github.com/ocartaxo/koka-zero/tags)

**Language:** English (US) | [Português (Brasil)](README.md)

</div>

**KoKa Zero** is a standalone and distributed (multi-broker) broker wire-compatible with the **Apache Kafka Wire Protocol**, designed and implemented from scratch in **Kotlin 2.2.0 (JVM 21)** with structured concurrency via **Kotlin Coroutines** and asynchronous TCP transport on top of **`ktor-network`**.

The project reproduces end-to-end the architecture of a modern **Zero-ZooKeeper / KRaft** Kafka cluster: native Raft consensus with compacted `.checkpoint` snapshots of `__cluster_metadata-0`, grouped pull-based multi-broker replication with dynamic `ISR` and `Produce(acks = -1)`, multi-segment storage in Kafka's native binary **`RecordBatch` v2** format with sparse `.index` / `.timeindex` indexes and immutable `<baseOffset>.sum` segment summaries for **$O(1)$ cold boot**, automatic active-tail *torn write* recovery, asynchronous time/size retention and key-based *Log Compaction* with durable `producer-floors.bin`, cooperative `SharedFlow` *Long Polling*, native batch compression (`gzip`, `snappy`, `lz4`, `zstd`), full **Consumer Group** coordination (`__consumer_offsets`), **Idempotent Producers and ACID Transactions** (`__transaction_state`, `LSO`, and `READ_COMMITTED` isolation), unified security (**TLS 1.2/1.3 & mTLS**, **SASL `PLAIN`/`SCRAM-SHA-256`**, and centralized **ACLs** in `RequestRouter`), and asynchronous observability (**RED** + **USE** + **Prometheus** & **KEDA** Admin HTTP server).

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
10. [Current Boundaries and Future Evolution](#10-current-boundaries-and-future-evolution)
11. [Architecture Decision Records (ADRs)](#11-architecture-decision-records-adrs)

---

## 1. Architectural Highlights

* **100% Coroutines-First & Structured Concurrency**: zero `GlobalScope`, zero `!!`, and zero unnecessary thread blocking. TCP connections, rebalance timers, transaction expiration sweeps, segment cleanup, KRaft consensus, and grouped replication workers run under a strict `SupervisorJob` hierarchy with deterministic graceful shutdown.
* **Multi-Segment Storage Engine, Global `SegmentChannelCache`, and In-Flight Group Commit**:
  * Native `RecordBatch` v2 `.log` segments (`magic = 2`, hardware-accelerated Castagnoli `CRC32C`) rotated at `segment.bytes`, paired with sparse binary `.index` (`OffsetIndex`, 8 B) and `.timeindex` (`TimeIndex`, 12 B) files supporting lock-free $O(\log N)$ binary search, immutable `<baseOffset>.sum` (`"KZSS"` + `CRC32C`) summaries skipping closed `.log` scans on startup, selective auto-truncation of torn writes on the active segment tail (`truncatedTornBatches`), and zero-copy in-place `truncateFromOffset`.
  * **`SegmentChannelCache`**: global LRU cache bounded by `log.max.open.files` (default `256`) covering only `.log` file descriptors (indexes stay in memory with zero persistent FDs), with reference pinning, deferred close (`refCount == 0`), and safe invalidation on `LogCleaner` and truncations.
  * **Configurable Durability & In-Flight Group Commit (`flush.mode = none | group | immediate`)**: queue-driven in-flight coalescing (`flush.group.max.batches = 256`, `flush.group.linger.ms = 0`) using gathering writes `FileChannel.write(Array<ByteBuffer>)` (`writev`) + a single `force(false)` under concurrency (up to `31.3x` ops/s at 32 producers with zero idle linger overhead), strictly guaranteeing `LEO` and `SharedFlow` never advance before `force(false)` completes.
  * **`IoLanes`, `HotBatchCache`, `DiskSpaceMonitor` & `RemoteSegmentTierStore` (`.s3`)**: cooperative disk isolation across `Write`, `Tail Read`, and `Historical Read` lanes with token-bucket `historical.io.max.mbps` throttling (zero nested permits); byte-bounded `HotBatchCache` (`log.batch.cache.bytes`, default `32 MiB`) invalidated instantaneously via `structureGeneration` seqlock serving tail consumers and ISR followers with zero `FileChannel.read`; preventive `DiskSpaceMonitor` (`disk.circuit.breaker.pct`, default `90%`) rejecting user-topic `Produce` with `KAFKA_STORAGE_ERROR (56)` while preserving internal topics and `LogCleaner`; and `RemoteSegmentTierStore` (`LocalRemoteSegmentTierStore` + `<baseOffset>.s3` `"KZS3"` + `CRC32C` markers) for zero-recompression offloading and single-flight on-demand hydration.
  * Asynchronous `LogCleaner` enforcing time retention (`retention.ms`), size retention (`retention.bytes`), key-based *Log Compaction* (`cleanup.policy = compact` / `delete,compact`), and optional age-based offloading (`remote.storage.min.age.ms`) strictly on closed segments, persisting idempotent floors to `producer-floors.bin` (`"KZPF"` + `CRC32C`) prior to segment deletion and coordinating lock-free readers via seqlock generations.
* **Anti-Slowloris Hardened TCP Edge with Strict Per-Connection FIFO**: `KafkaServer` preserves strict per-connection FIFO request execution (verified against official `kafka-clients` with `enable.idempotence = true` and `max.in.flight.requests.per.connection = 5`) while enforcing `max.connections`, global `queued.max.request.bytes` budget, `connections.max.idle.ms`, and non-resetting `request.frame.timeout.ms` with immediate socket closure.
* **`gzip` / `snappy` / `lz4` / `zstd` Compression with *Zero Re-compression***: bounded streaming decompression guards against zip/decompression bombs on `Produce` while preserving compressed batch payloads byte-for-byte on disk and across `Fetch`.
* **Reactive Cooperative Long Polling (`SharedFlow`)**: `Fetch` requests with `min_bytes` and `max_wait_ms` suspend cooperatively without tying up OS threads, waking in sub-millisecond latency on new appends, `LastStableOffset` (`LSO`) advances, or replicated `High Watermark` advances.
* **Native Consumer Group Coordination & Multi-Broker *Exactly-Once* Transactions**:
  * **`GroupCoordinator`**: lazy replicated `__consumer_offsets` creation via `InternalTopicManager` (`offsets.topic.replication.factor`), real multi-broker `FindCoordinator` routing (single & batch), per-`GroupId` state machine (`Mutex` + `CompletableDeferred` barriers for `JoinGroup`/`SyncGroup`), `GroupMetadata` (v2/v3) persistence, `acks = -1` quorum writes via `ReplicaManager.awaitHighWatermark`, and async leadership transitions (`COORDINATOR_LOAD_IN_PROGRESS` / `NOT_COORDINATOR`).
  * **`TransactionCoordinator`**: durable `(producer_id, producer_epoch)` allocation (`InitProducerId`), 5-batch sliding window idempotent deduplication backed by `.sum` and `producer-floors.bin`, `AddOffsetsToTxn` (`25`), `TxnOffsetCommit` (`28`), `WriteTxnMarkers` (`27, v1`) over `ChannelLane.CONTROL` with `coordinator_epoch` fencing and exponential retry, `PREPARE_COMMIT`/`PREPARE_ABORT` crash recovery, `LSO` gating, and `READ_COMMITTED` filtering (`aborted_transactions`) backed by `__transaction_state`.
* **Multi-Broker KRaft Consensus, Dual-Lane Replication & Chaos Testing**:
  * **`KRaftController`**: term/vote leader election with **KIP-996 `Pre-Vote`** (`Vote v1`), `CheckQuorum` automatic step-down on quorum partition, periodic preferred leader balancer (`leader.imbalance.check.interval.ms`) restricted to `unfenced` in-ISR replicas, log replication and heartbeats (`RaftAppend`), atomic `.checkpoint` snapshots of `__cluster_metadata-0` with prefix truncation and `FetchSnapshot` catch-up, liveness monitoring via `BrokerHeartbeat`, and automatic partition leader failover.
  * **`InterBrokerRpcClient` & `ReplicaManager`**: dual-lane `ktor-network` TCP client (`CONTROL` vs. `REPLICATION`) **multiplexed by `CorrelationId`** (`CompletableDeferred` + bounded in-flight `Semaphore`, socket-drop fail-fast, optional TLS/mTLS + SASL handshake, and `InterBrokerRpcInterceptor` supporting `FaultInjectingRpcTransport`), paired with **1 grouped follower fetcher per `leaderBrokerId`** (`Fetch v14` multi-partition round-robin), in-place truncation by `leader_epoch`, dynamic `ISR` (`AlterPartition`), and `Produce(acks = -1)` quorum commits.
* **Unified Security (`AuthorizedRouter`, TLS/mTLS, SASL, and ACLs)**: optional `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, and `SASL_SSL` (`PLAIN` and `SCRAM-SHA-256` on `java.base` with keyed-digest LRU `SaslAuthCache` anti-DoS), centralized `AclAuthorizer` in `RequestRouter` (`superUsers -> DENY -> ALLOW -> allowEveryoneIfNoAclFound`, keeping `PLAINTEXT` open by default), and automatic inter-broker authentication.
* **Admin HTTP Server for Prometheus & KEDA (`admin.port`)**: lightweight optional HTTP/1.1 server on `ktor-network` exposing `/healthz`, `/metrics` (Prometheus exposition for RED, USE, KRaft, ISR, cache, security, and `consumer_group_lag`), and `/keda/groups/{groupId}` guarded with HTTP `503` during coordinator absence/election/failover to prevent false scale-down.

---

## 2. Architecture and Execution Flow

```mermaid
flowchart LR
    Clients["Kafka TCP Clients\n(Producers / Consumers / Admin)"]
    Peers["KoKa Zero Cluster Peers\n(KRaft Voters & Follower Replicas)"]

    subgraph BrokerRuntime["BrokerRuntime (Root CoroutineScope + SupervisorJob)"]
        TCP["KafkaServer (ktor-network)\nStrict FIFO + Anti-Slowloris\n+ Optional TLS/mTLS (SSLEngine)"]
        Router["RequestRouter / AuthorizedRouter\nHeader v1/v2 + SASL Gate + ACLs + RED"]

        subgraph ApiLayer["Kafka Wire Protocol Handlers (26 APIs)"]
            AdminApis["Discovery & Admin\nApiVersions (18) | Metadata (3)\nCreateTopics (19) | DescribeTopicPartitions (75)"]
            SecApis["SASL Authentication\nSaslHandshake (17) | SaslAuthenticate (36)"]
            DataApis["Data Plane + Long Polling\nProduce (0) | Fetch (1)"]
            GroupApis["Consumer Groups\nFindCoordinator (10) | Join/Sync/Leave (11,14,13)\nHeartbeat (12) | OffsetCommit/Fetch (8,9)\nTxnOffsetCommit (28)"]
            TxnApis["Idempotence & EOS Transactions\nInitProducerId (22) | AddPartitionsToTxn (24)\nAddOffsetsToTxn (25) | EndTxn (26)\nWriteTxnMarkers (27)"]
            RaftApis["KRaft Inter-Broker RPCs\nVote PreVote (52) | RaftAppend (53) | FetchSnapshot (59)\nBrokerHeartbeat (63) | AlterPartition (56)"]
        end

        Meta["ClusterMetadata + InternalTopicManager\nStateFlow MetadataSnapshot\n+ MetadataSnapshotStore (.checkpoint)"]
        KRaft["KRaftController + RaftStorage\nPre-Vote (KIP-996), CheckQuorum,\nPreferred Leader & Failover"]
        RepMgr["ReplicaManager\n1 Follower Fetcher / Leader, Dynamic ISR\n& High Watermark SharedFlow"]
        Rpc["InterBrokerRpcClient\nDual-Lane Multiplexed by CorrelationId"]
        GrpCoord["GroupCoordinator\nMutex per GroupId + CompletableDeferred"]
        TxnCoord["TransactionCoordinator\nSequences, producer-floors.bin & LSO"]
        Codec["RecordBatchCodec + BatchCompressor\n(none, gzip, snappy, lz4, zstd)"]
        Store["PartitionLogStore\nSegmentChannelCache LRU, Group Commit (writev),\nO(1) Boot (.sum), Torn-Write Healing & Seqlock"]
        Cleaner["LogCleaner (Scheduled Coroutine)\nRetention (ms/bytes) & Log Compaction"]
        Obs["BrokerMetrics & MetricsReporter\n(Per-ApiKey RED + TCP/Disk/Sec USE)"]
        AdminHttp["AdminHttpServer (ktor-network)\n/healthz | /metrics | /keda/groups/{id}"]
    end

    Disk[(" Native On-Disk Storage\n__cluster_metadata-0/ (.log + .checkpoint + quorum-state.bin)\n__consumer_offsets-N/ & __transaction_state-N/ (compact)\n<topic>-<partition>/<20-digit-offset>.{log,index,timeindex,sum,s3} + producer-floors.bin ")]

    Clients <==>|"Big-Endian Frames (Plain/TLS)"| TCP
    Peers <==>|"KRaft & Follower Fetch (Plain/TLS+SASL)"| TCP
    TCP --> Router
    TCP -.->|"USE"| Obs
    Router --> AdminApis & SecApis & DataApis & GroupApis & TxnApis & RaftApis
    Router -.->|"RED"| Obs
    Obs --> AdminHttp
    GrpCoord -->|"Lag"| AdminHttp

    AdminApis --> Meta & KRaft
    RaftApis --> KRaft
    KRaft <==>|"Proposals / Commits / Snapshots"| Meta
    KRaft <==>|"CONTROL Lane"| Rpc
    RepMgr <==>|"REPLICATION Lane (Grouped Fetch v14)"| Rpc
    Rpc <==>|"Persistent TCP"| Peers

    GroupApis --> GrpCoord
    GrpCoord -->|"__consumer_offsets"| Store

    TxnApis --> TxnCoord
    TxnCoord -->|"__transaction_state + Control Batches"| Store

    DataApis --> RepMgr & TxnCoord & Codec & Store
    RepMgr <==>|"HW / LEO / In-Place Truncate"| Store
    Codec --> Store
    Cleaner <==>|"Delete / Compact (Closed Segments)"| Store
    Store -.->|"Disk I/O"| Obs
    Store <==>|"CRC32C + Sparse Indexes + .sum"| Disk
    Meta <==>|"CRC32C .checkpoint"| Disk
```

---

## 3. Supported Kafka Wire Protocol APIs

`RequestRouter` registers and advertises **26 API keys** via `ApiVersions`, fully compatible with post-KIP-482 flexible versions:

| API Key | API Name | Versions | Req / Resp Header | Implementation Highlights | Status |
| :---: | :--- | :---: | :---: | :--- | :---: |
| `0` | **`Produce`** | `v9 – v11` | `v2` / `v1` | Multi-topic/partition, leader validation (`NOT_LEADER_OR_FOLLOWER`), `acks = -1` quorum, `gzip`/`snappy`/`lz4`/`zstd` compression, idempotent deduplication, and transactional validation. | Complete |
| `1` | **`Fetch`** | `v13 – v16` | `v2` / `v1` | `topic_id` lookup (`UUID`, KIP-516), cooperative *Long Polling* (`max_wait_ms` / `min_bytes`), multi-segment `.index` traversal, `READ_COMMITTED` (`LSO` + `aborted_transactions`), and follower replication (`replica_id >= 0`, KIP-903). | Complete |
| `3` | **`Metadata`** | `v9 – v12` | `v2` / `v1` | Advertises all live registered cluster brokers, active KRaft `controller_id`, `leader_id`, `leader_epoch`, `replicas`, `isr`, and `offline_replicas`. | Complete |
| `8` | **`OffsetCommit`** | `v8 – v9` | `v2` / `v1` | Generation/member validation and durable offset & metadata persistence in `__consumer_offsets`. | Complete |
| `9` | **`OffsetFetch`** | `v6 – v9` | `v2` / `v1` | Lock-free committed offset lookup (single-group `v6–v7` and multi-group batch `v8–v9`). | Complete |
| `10` | **`FindCoordinator`** | `v3 – v6` | `v2` / `v1` | Single and batch (`coordinator_keys`) discovery for `GROUP (0)` and `TRANSACTION (1)` with lazy replicated creation and real multi-broker routing. | Complete |
| `11` | **`JoinGroup`** | `v6 – v9` | `v2` / `v1` | Cooperative rebalance barrier, leader and protocol election, `MEMBER_ID_REQUIRED` handshake, and static `group_instance_id` fencing. | Complete |
| `12` | **`Heartbeat`** | `v4` | `v2` / `v1` | Non-blocking session renewal and `REBALANCE_IN_PROGRESS (27)` / `ILLEGAL_GENERATION (22)` signaling. | Complete |
| `13` | **`LeaveGroup`** | `v4 – v5` | `v2` / `v1` | Clean batch departure for dynamic/static members triggering immediate rebalance. | Complete |
| `14` | **`SyncGroup`** | `v4 – v5` | `v2` / `v1` | Disseminates partition assignments from elected group leader to followers via `CompletableDeferred`. | Complete |
| `17` | **`SaslHandshake`** | `v0 – v1` | `v1` / `v0` | Negotiates enabled SASL mechanisms (`PLAIN`, `SCRAM-SHA-256`) bound to the TCP connection context. | Complete |
| `18` | **`ApiVersions`** | `v0 – v4` | `v1` (`v0–v2`) `v2` (`v3–v4`) / `v0` | KIP-511 negotiation with `v0` fallback (`UNSUPPORTED_VERSION = 35`) and dynamic advertisement of all 26 APIs. | Complete |
| `19` | **`CreateTopics`** | `v5 – v7` | `v2` / `v1` | Replicated creation via KRaft consensus, transparent forwarding to controller leader, round-robin replica assignment (`replication_factor`), and `validate_only`. | Complete |
| `22` | **`InitProducerId`** | `v2 – v4` | `v2` / `v1` | Durable monotonic `producer_id` allocation, transactional fencing epoch bumps, and recovery from `__transaction_state`. | Complete |
| `24` | **`AddPartitionsToTxn`** | `v3 – v4` | `v2` / `v1` | Transactional partition registration in single-transaction (`v3`) and multi-transaction (`v4`) layouts. | Complete |
| `25` | **`AddOffsetsToTxn`** | `v3 – v4` | `v2` / `v1` | Registers the consumer group's `__consumer_offsets` partition inside the active transaction in `__transaction_state`. | Complete |
| `26` | **`EndTxn`** | `v3 – v4` | `v2` / `v1` | Two-phase atomic Commit/Abort (`PREPARE_*` -> local or `WriteTxnMarkers` *Control RecordBatch* -> `LSO` update -> `COMPLETE_*`). | Complete |
| `27` | **`WriteTxnMarkers`** | `v1` | `v2` / `v1` | Inter-broker `COMMIT`/`ABORT` marker writes over `ChannelLane.CONTROL` with `coordinator_epoch` fencing, `acks = -1`, and exponential retry. | Complete |
| `28` | **`TxnOffsetCommit`** | `v3 – v4` | `v2` / `v1` | Transactional consumer offset persistence in `__consumer_offsets` (`acks = -1`) kept pending until `WriteTxnMarkers` (`consume-transform-produce`). | Complete |
| `36` | **`SaslAuthenticate`** | `v0 – v2` | `v1`/`v2` / `v0`/`v1` | `PLAIN` (single round-trip) and `SCRAM-SHA-256` (two round-trips RFC 5802/7677) with anti-DoS LRU `SaslAuthCache`. | Complete |
| `52` | **`Vote`** | `v0 – v1` | `v2` / `v1` | KRaft quorum leader election with KIP-996 `PreVote` (`v1`) and log completeness verification (`lastLogTerm`, `lastLogIndex`). | Complete |
| `53` | **`RaftAppend`** | `v0` | `v2` / `v1` | `__cluster_metadata-0` log replication, leader heartbeats, and `commitIndex` advancement. | Complete |
| `56` | **`AlterPartition`** | `v0` | `v2` / `v1` | Dynamic `ISR` shrink and expansion submitted by partition leaders to the KRaft controller. | Complete |
| `59` | **`FetchSnapshot`** | `v0` | `v2` / `v1` | Atomic transfer and installation of compacted `.checkpoint` (`CRC32C`) snapshots for lagging followers. | Complete |
| `63` | **`BrokerHeartbeat`** | `v0` | `v2` / `v1` | Dynamic broker endpoint registration, liveness monitoring, fencing, and automatic partition failover. | Complete |
| `75` | **`DescribeTopicPartitions`** | `v0` | `v2` / `v1` | KIP-966: alphabetical pagination exposing `leader_id`, `leader_epoch`, `replicas`, `isr`, and `offline_replicas`. | Complete |

---

## 4. Package Structure and Responsibilities

```text
.
├── .github/
│   ├── workflows/
│   │   ├── ci.yml                                # CI orchestrator (PR/main -> _gradle-build + _docker-pipeline)
│   │   ├── release.yml                           # Release orchestrator (verify SemVer/main -> CI -> GHCR Cosign + jlink bundles -> Release)
│   │   ├── _gradle-build.yml                     # Reusable Gradle workflow (check, Kover, installDist, distTar/distZip)
│   │   └── _docker-pipeline.yml                  # Reusable Docker workflow (smoke test, Trivy, multi-arch GHCR, Cosign & jlink)
│   └── dependabot.yml                            # Weekly dependency updates (Gradle, GitHub Actions, and Docker)
├── scripts/
│   └── docker-smoke-test.sh                      # Reusable smoke test for container images and standalone jlink bundles
├── Dockerfile                                    # Multi-target BuildKit (runtime-prebuilt, standalone-bundle jlink, and local runtime)
├── gradle.properties                             # Canonical project version (version=0.6.0) and Gradle caching/parallelism
├── build.gradle.kts                              # Gradle Kotlin DSL build (JVM Toolchain 21, Application, Kover, benchmark)
├── settings.gradle.kts                           # Root project definition (koka-zero)
├── gradle/libs.versions.toml                     # Version Catalog (Kotlin 2.2.0, Coroutines 1.10.2, Ktor 3.1.3, Snappy, LZ4, Zstd, kafka-clients test)
├── docs/
│   ├── README.md                                 # General index of Architecture Decision Records
│   └── adr/                                      # ADRs 0001 through 0018 (MADR / Michael Nygard format)
└── src/
    ├── benchmark/                                # Storage & Group Commit microbenchmark harness (./gradlew benchmark)
    ├── main/
    │   ├── kotlin/br/com/ocartaxo/kokazero/
    │   │   ├── App.kt                            # BrokerRuntime (composition root), joinQuorum, and graceful shutdown
    │   │   ├── config/
    │   │   │   └── BrokerConfig.kt               # Immutable configuration (Defaults < server.properties < Env < CLI)
    │   │   ├── protocol/
    │   │   │   ├── ApiKey.kt                     # Strongly typed enum of all 26 Kafka Wire Protocol API keys
    │   │   │   ├── ErrorCode.kt                  # Official Kafka protocol error codes
    │   │   │   ├── ProtocolTypes.kt              # CorrelationId (value class), TaggedField, and ProtocolDecodeException
    │   │   │   ├── BinaryReader.kt               # Big-endian reader + varints/COMPACT_*/TAG_BUFFER anti-OOM guards
    │   │   │   ├── BinaryWriter.kt               # Big-endian writer + exact writeSizePrefixed framing
    │   │   │   ├── Headers.kt                    # RequestHeader (v1/v2) and sealed interface ResponseHeader (V0/V1)
    │   │   │   └── Crc32c.kt                     # Hardware-accelerated Castagnoli CRC32C checksum (JDK 21)
    │   │   ├── broker/
    │   │   │   ├── KafkaServer.kt                # Strict-FIFO anti-Slowloris TCP server + optional TLS/mTLS
    │   │   │   └── RequestRouter.kt              # Single AuthorizedRouter boundary (SASL gate + ACLs + RED)
    │   │   ├── security/
    │   │   │   ├── SecurityModels.kt             # SecurityProtocol, SaslMechanism, SslClientAuth, KafkaPrincipal, AclRule
    │   │   │   ├── ScramSha256.kt                # Pure java.base SCRAM-SHA-256 (RFC 5802/7677)
    │   │   │   ├── CredentialStore.kt            # Passwordless credential store + keyed-digest LRU SaslAuthCache
    │   │   │   ├── AclAuthorizer.kt              # Centralized ACL evaluator (superUsers > DENY > ALLOW)
    │   │   │   └── TlsSupport.kt                 # SSLContext & TlsChannelTransport (SSLEngine + TLS 1.3 writeMutex)
    │   │   ├── admin/
    │   │   │   └── AdminHttpServer.kt            # Optional HTTP/1.1 Admin server (/healthz, /metrics Prometheus, /keda/groups)
    │   │   ├── api/                              # Wire handlers for all 26 supported Kafka APIs (including SaslHandshake, SaslAuthenticate, WriteTxnMarkers, TxnOffsetCommit)
    │   │   ├── metadata/
    │   │   │   ├── MetadataModels.kt             # TopicMetadata, PartitionMetadata, RegisteredBroker, MetadataSnapshot
    │   │   │   ├── MetadataRecordCodec.kt        # Binary KRaft codec (BrokerRegistration, TopicRecord, PartitionRecord)
    │   │   │   ├── MetadataSnapshotStore.kt      # Atomic .checkpoint snapshot reader/writer with CRC32C
    │   │   │   ├── InternalTopicManager.kt       # Lazy replicated creation of __consumer_offsets & __transaction_state
    │   │   │   └── ClusterMetadata.kt            # .checkpoint + __cluster_metadata-0 suffix replay + lock-free StateFlow
    │   │   ├── storage/
    │   │   │   ├── StorageTypes.kt               # TopicName, PartitionId, LogOffset, TopicPartition, and TopicValidator
    │   │   │   ├── IoLanes.kt                    # Write/Tail/Historical I/O isolation & CooperativeBandwidthLimiter
    │   │   │   ├── HotBatchCache.kt              # Byte-bounded LRU tail cache invalidated via structureGeneration seqlock
    │   │   │   ├── DiskSpaceMonitor.kt           # Periodic disk monitor & circuit breaker (KAFKA_STORAGE_ERROR)
    │   │   │   ├── RemoteSegmentTierStore.kt     # Tiered Storage contract, LocalRemoteSegmentTierStore & .s3 marker
    │   │   │   ├── SegmentChannelCache.kt        # Global FD LRU cache (.log) with reference pinning & deferred close
    │   │   │   ├── SegmentIndex.kt               # SegmentFileNames, OffsetIndex (.index / lookupFloor), TimeIndex (.timeindex)
    │   │   │   ├── SegmentSummary.kt             # Immutable <baseOffset>.sum ("KZSS") summaries & producer-floors.bin ("KZPF")
    │   │   │   ├── RecordBatchCodec.kt           # Native RecordBatch v2 codec + compression & control batch support
    │   │   │   ├── PartitionLogStore.kt          # Multi-segment engine, Group Commit (writev), O(1) boot, torn-write healing
    │   │   │   ├── LogCleaner.kt                 # Asynchronous time/size retention and key-based Log Compaction scheduler
    │   │   │   └── compression/
    │   │   │       └── CompressionCodec.kt       # CompressionType & BatchCompressor (gzip, snappy, lz4, zstd + anti-bomb)
    │   │   ├── coordinator/                      # GroupCoordinator, GroupModels, and ConsumerOffsetsCodec (__consumer_offsets)
    │   │   ├── transaction/                      # TransactionCoordinator (5-batch dedup + producer-floors.bin, 2PC, LSO)
    │   │   ├── raft/
    │   │   │   ├── RaftModels.kt                 # Wire models and codecs for KRaft consensus RPCs
    │   │   │   ├── RaftStorage.kt                # quorum-state.bin, Raft log in __cluster_metadata-0, and truncation
    │   │   │   ├── InterBrokerRpcClient.kt       # Dual-lane TCP client multiplexed by CorrelationId + in-flight Semaphore
    │   │   │   └── KRaftController.kt            # Raft consensus state machine, snapshots, and broker failover
    │   │   ├── replication/
    │   │   │   └── ReplicaManager.kt             # 1 grouped follower Fetch v14 worker per leader, High Watermark & dynamic ISR
    │   │   └── observability/
    │   │       ├── BrokerMetrics.kt              # Lock-free RED (per-ApiKey) and USE (TCP/network/disk/tornWrites) counters
    │   │       └── MetricsReporter.kt            # Periodic telemetry reporter in a structured child coroutine
    │   └── resources/logback.xml                 # Structured SLF4J/Logback logging configuration
    └── test/
        └── kotlin/br/com/ocartaxo/kokazero/      # 156 tests across 49 suites (unit, IoLanes/HotBatchCache/Tiering, TLS/SASL/ACLs, Admin HTTP KEDA, 3-node EOS, and Chaos Testing)
```

---

## 5. Prerequisites, Build, Testing, and Running

### Prerequisites
* **JDK 21** installed (the bundled Gradle Wrapper `8.14` automatically configures `jvmToolchain(21)`).
* Linux, macOS, or Windows (no external services such as ZooKeeper or Docker are required).

### Build, Verify Coverage, and Run All Tests
```bash
# Compile code, run the full JUnit 5 suite (156 tests across 49 suites), and verify Kover coverage
./gradlew check --no-daemon

# Run storage and Group Commit microbenchmark (none / immediate / group)
./gradlew benchmark --no-daemon

# Run tests with plain console output
./gradlew test --console=plain

# Assemble executable distribution & universal archives
./gradlew installDist distTar distZip --no-daemon
```

### Run the Standalone Broker
```bash
./gradlew run --args="--node-id=0 --host=0.0.0.0 --port=9092 --log-dirs=/tmp/koka-zero-logs --flush-on-produce=true"
```

---

## 6. Configuration (`server.properties`, Environment, and CLI)

`BrokerConfig` strictly enforces the precedence order:
**`Defaults < server.properties < Environment Variables < CLI Flags`**.

| Property (`server.properties`) | Environment Variable | CLI Flag | Default | Description |
| :--- | :--- | :--- | :---: | :--- |
| `node.id` / `broker.id` | `KAFKA_NODE_ID` / `KAFKA_BROKER_ID` | `--node-id` / `--broker-id` | `0` | Unique non-negative node ID in the KRaft cluster. |
| `host.name` | `KAFKA_HOST` | `--host` | `0.0.0.0` | TCP bind address / network interface. |
| `port` | `KAFKA_PORT` | `--port` | `9092` | TCP listen port (`0` selects an ephemeral port automatically). |
| `log.dirs` | `KAFKA_LOG_DIRS` | `--log-dirs` / `--log-dir` | `/tmp/koka-zero-logs` | Base directory for `.log` segments, indexes, `.sum`, and snapshots. |
| `max.request.size` | `KAFKA_MAX_REQUEST_SIZE` | `--max-request-size` | `1048576` (1 MiB) | Maximum allowed TCP frame size (`16 B .. 100 MiB`). |
| `max.connections` | `KAFKA_MAX_CONNECTIONS` | `--max-connections` | `1024` | Global maximum concurrent TCP connections (`>= 1`). |
| `queued.max.request.bytes` | `KAFKA_QUEUED_MAX_REQUEST_BYTES` | `--queued-max-request-bytes` | `67108864` (64 MiB) | Global in-flight request byte budget across all connections. |
| `connections.max.idle.ms` | `KAFKA_CONNECTIONS_MAX_IDLE_MS` | `--connections-max-idle-ms` | `600000` (10 min) | Idle connection timeout between complete frames before socket closure. |
| `request.frame.timeout.ms` | `KAFKA_REQUEST_FRAME_TIMEOUT_MS` | `--request-frame-timeout-ms` | `30000` (30 s) | Maximum time allowed to finish reading a single frame (anti-Slowloris). |
| `flush.mode` | `KAFKA_FLUSH_MODE` | `--flush-mode` | `none` | Durability flush policy: `none`, `group` (in-flight coalescing), or `immediate`. |
| `flush.group.max.batches` | `KAFKA_FLUSH_GROUP_MAX_BATCHES` | `--flush-group-max-batches` | `256` | Maximum requests coalesced into a single `force(false)` in `group` mode. |
| `flush.group.linger.ms` | `KAFKA_FLUSH_GROUP_LINGER_MS` | `--flush-group-linger-ms` | `0` | Optional coalescing linger in ms (`0` = zero wait when idle). |
| `flush.on.produce` | `KAFKA_FLUSH_ON_PRODUCE` | `--flush-on-produce` | `false` | Legacy alias: `true` maps to `flush.mode=immediate`. |
| `log.max.open.files` | `KAFKA_LOG_MAX_OPEN_FILES` | `--log-max-open-files` | `256` | Global LRU budget of open `.log` descriptors in `SegmentChannelCache`. |
| `historical.io.max.mbps` | `KAFKA_HISTORICAL_IO_MAX_MBPS` | `--historical-io-max-mbps` | `0.0` | Cooperative MiB/s limit on the Historical Lane (`0.0` disables throttling). |
| `log.batch.cache.bytes` | `KAFKA_LOG_BATCH_CACHE_BYTES` | `--log-batch-cache-bytes` | `33554432` (32 MiB) | Maximum byte budget for `HotBatchCache` (`0` disables). |
| `disk.circuit.breaker.pct` | `KAFKA_DISK_CIRCUIT_BREAKER_PCT` | `--disk-circuit-breaker-pct` | `90.0` | Disk usage percentage triggering `KAFKA_STORAGE_ERROR` for user topics (`0.0` disables). |
| `remote.storage.local.dir` | `KAFKA_REMOTE_STORAGE_LOCAL_DIR` | `--remote-storage-local-dir` | *(disabled)* | Optional local directory backing `LocalRemoteSegmentTierStore` (`.s3`). |
| `remote.storage.min.age.ms` | `KAFKA_REMOTE_STORAGE_MIN_AGE_MS` | `--remote-storage-min-age-ms` | `-1` | Minimum age (ms) for automatic closed-segment offloading in `LogCleaner` (`-1` disables). |
| `metrics.report.interval.ms` | `KAFKA_METRICS_INTERVAL_MS` | `--metrics-interval-ms` | `60000` | Interval for periodic RED/USE metric logs (`0` disables reporting). |
| `segment.bytes` | `KAFKA_SEGMENT_BYTES` | `--segment-bytes` | `1073741824` (1 GiB) | Maximum `.log` segment size before rotation (`>= 64 B`). |
| `index.interval.bytes` | `KAFKA_INDEX_INTERVAL_BYTES` | `--index-interval-bytes` | `4096` (4 KiB) | Byte granularity between sparse entries in `.index` / `.timeindex`. |
| `retention.ms` | `KAFKA_RETENTION_MS` | `--retention-ms` | `604800000` (7 days) | Maximum retention age for closed segments (`-1` unlimited). |
| `retention.bytes` | `KAFKA_RETENTION_BYTES` | `--retention-bytes` | `-1` | Maximum total closed-segment bytes per partition (`-1` unlimited). |
| `log.cleanup.interval.ms` | `KAFKA_LOG_CLEANUP_INTERVAL_MS` | `--log-cleanup-interval-ms` | `300000` (5 min) | Interval between background `LogCleaner` passes (`0` disables). |
| `cleanup.policy` | `KAFKA_CLEANUP_POLICY` | `--cleanup-policy` | `delete` | Cleanup policy: `delete`, `compact`, or `delete,compact`. |
| `offsets.topic.num.partitions` | `KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS` | `--offsets-topic-num-partitions` | `16` | Partition count for `__consumer_offsets` (`1..1024`). |
| `offsets.topic.replication.factor` | `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | `--offsets-topic-replication-factor` | `3` | Desired replication factor for `__consumer_offsets` (`1..100`). |
| `group.min.session.timeout.ms` | `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS` | `--group-min-session-timeout-ms` | `1000` | Minimum `session_timeout_ms` accepted in `JoinGroup`. |
| `group.max.session.timeout.ms` | `KAFKA_GROUP_MAX_SESSION_TIMEOUT_MS` | `--group-max-session-timeout-ms` | `1800000` (30 min) | Maximum `session_timeout_ms` accepted in `JoinGroup`. |
| `group.initial.rebalance.delay.ms` | `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `--group-initial-rebalance-delay-ms` | `0` | Initial delay when forming a new Consumer Group. |
| `transaction.state.log.num.partitions` | `KAFKA_TRANSACTION_STATE_LOG_NUM_PARTITIONS` | `--transaction-state-log-num-partitions` | `8` | Partition count for `__transaction_state` (`1..1024`). |
| `transaction.state.log.replication.factor` | `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR` | `--transaction-state-log-replication-factor` | `3` | Desired replication factor for `__transaction_state` (`1..100`). |
| `transaction.max.timeout.ms` | `KAFKA_TRANSACTION_MAX_TIMEOUT_MS` | `--transaction-max-timeout-ms` | `900000` (15 min) | Upper ceiling allowed for `transaction_timeout_ms`. |
| `controller.quorum.voters` | `KAFKA_CONTROLLER_QUORUM_VOTERS` | `--controller-quorum-voters` | *(empty = single-node)* | KRaft quorum voters formatted as `id@host:port,id2@host2:port2`. |
| `advertised.listeners` | `KAFKA_ADVERTISED_LISTENERS` | `--advertised-listeners` | *(inferred from host:port)* | Endpoints advertised to clients and peers (`PLAINTEXT://host:port,...`). |
| `inter.broker.listener.name` | `KAFKA_INTER_BROKER_LISTENER_NAME` | `--inter-broker-listener-name` | `PLAINTEXT` | Listener name in `advertised.listeners` used for inter-broker RPCs. |
| `metadata.max.records.between.snapshots` | `KAFKA_METADATA_MAX_RECORDS_BETWEEN_SNAPSHOTS` | `--metadata-max-records-between-snapshots` | `1000` | Applied record threshold on `__cluster_metadata-0` triggering `.checkpoint`. |
| `leader.imbalance.check.interval.ms` | `KAFKA_LEADER_IMBALANCE_CHECK_INTERVAL_MS` | `--leader-imbalance-check-interval-ms` | `300000` (5 min) | Periodic preferred leader balancer check interval (`0` disables). |
| `security.protocol` | `KAFKA_SECURITY_PROTOCOL` | `--security-protocol` | `PLAINTEXT` | Listener transport/auth mode (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`). |
| `sasl.enabled.mechanisms` | `KAFKA_SASL_ENABLED_MECHANISMS` | `--sasl-enabled-mechanisms` | `PLAIN,SCRAM-SHA-256` | Comma-separated enabled SASL mechanisms. |
| `sasl.mechanism.inter.broker.protocol` | `KAFKA_SASL_INTER_BROKER_MECHANISM` | `--sasl-inter-broker-mechanism` | `PLAIN` | SASL mechanism used by inter-broker RPC connections. |
| `sasl.users` | `KAFKA_SASL_USERS` | `--sasl-users` | *(empty)* | User credentials formatted as `user=pass,user2=pass2`. |
| `sasl.inter.broker.username` / `password` | `KAFKA_SASL_INTER_BROKER_USERNAME` / `PASSWORD` | `--sasl-inter-broker-username` / `password` | *(null)* | Optional credentials for inter-broker SASL authentication. |
| `sasl.auth.cache.max.entries` | `KAFKA_SASL_AUTH_CACHE_MAX_ENTRIES` | `--sasl-auth-cache-max-entries` | `1024` | Bounded LRU cache size for verified SASL digests (`0` disables). |
| `sasl.auth.cache.ttl.ms` | `KAFKA_SASL_AUTH_CACHE_TTL_MS` | `--sasl-auth-cache-ttl-ms` | `300000` (5 min) | TTL in ms for cached SASL entries (`0` disables). |
| `ssl.keystore.location` / `password` / `type` | `KAFKA_SSL_KEYSTORE_*` | `--ssl-keystore-*` | *(null / PKCS12)* | Keystore required for `SSL` and `SASL_SSL` (`ssl.key.password` optional). |
| `ssl.truststore.location` / `password` / `type` | `KAFKA_SSL_TRUSTSTORE_*` | `--ssl-truststore-*` | *(null / PKCS12)* | Optional truststore for inter-broker RPC clients and mTLS peer validation. |
| `ssl.client.auth` | `KAFKA_SSL_CLIENT_AUTH` | `--ssl-client-auth` | `none` | Client mTLS mode: `none`, `requested`, or `required`. |
| `acl.rules` | `KAFKA_ACL_RULES` | `--acl-rules` | *(empty)* | Rules formatted as `<ALLOW\|DENY>:<principal>:<RESOURCE>:<name>:<OPERATION>`. |
| `acl.super.users` | `KAFKA_ACL_SUPER_USERS` | `--acl-super-users` | *(empty)* | Super-user principals (`User:admin,...`) bypassing ACL checks. |
| `acl.allow.everyone.if.no.acl.found` | `KAFKA_ACL_ALLOW_EVERYONE_IF_NO_ACL_FOUND` | `--acl-allow-everyone-if-no-acl-found` | `true` | Allows access when no ACL matches (`true` preserves open default). |
| `admin.host` / `admin.port` | `KAFKA_ADMIN_HOST` / `KAFKA_ADMIN_PORT` | `--admin-host` / `--admin-port` | `0.0.0.0` / `0` | Admin HTTP server bind (`/healthz`, `/metrics`, `/keda/groups`); `0` disables. |
| *(File path)* | `KAFKA_CONFIG_FILE` | `--config` *(or positional)* | — | Optional `.properties` file loaded at startup. |

Ad-hoc property overrides can also be supplied via `--override key=value` (e.g., `--override cleanup.policy=delete,compact`).

---

## 7. Reproducible End-to-End Walkthrough

### Option 1 — Run the Automated End-to-End Suites
```bash
# Real 3-broker TCP KRaft cluster: Raft election, CreateTopics(RF=3), grouped Fetch v14 without HoL blocking, Produce(acks=-1), leader failover, and .checkpoint snapshots
./gradlew test --tests "br.com.ocartaxo.kokazero.cluster.MultiBrokerClusterIntegrationTest" --info

# KRaft resilience: KIP-996 Pre-Vote, CheckQuorum step-down, and preferred leader balancer
./gradlew test --tests "br.com.ocartaxo.kokazero.raft.KRaftResilienceTest" --info

# Real multi-broker coordination: FindCoordinator routing, __consumer_offsets acks=-1, immediate leader kill after commitSync
./gradlew test --tests "br.com.ocartaxo.kokazero.cluster.MultiBrokerCoordinatorIntegrationTest" --info

# End-to-end 3-broker EOS: consume-transform-produce with WriteTxnMarkers, AddOffsetsToTxn, and TxnOffsetCommit
./gradlew test --tests "br.com.ocartaxo.kokazero.cluster.MultiBrokerEosIntegrationTest" --info

# Chaos Testing with FaultInjectingRpcTransport + ClusterInvariantChecker (5 scenarios: asymmetric partition, 2PC crash, TxnOffsetCommit failover, random torn writes + restart, and SASL SCRAM + DiskSpaceMonitor)
./gradlew test --tests "br.com.ocartaxo.kokazero.chaos.ChaosClusterFaultInjectionTest" --info

# Security TLS/mTLS, SASL PLAIN & SCRAM-SHA-256, and ACLs (single-node and 3-node SASL_SSL cluster)
./gradlew test --tests "br.com.ocartaxo.kokazero.security.*" --info

# Admin HTTP server (/healthz, Prometheus /metrics, and /keda/groups/{id} guarded with HTTP 503 on failover)
./gradlew test --tests "br.com.ocartaxo.kokazero.admin.AdminHttpServerTest" --info

# Storage resilience: active-tail torn write healing, in-place truncateFromOffset, and O(1) .sum boot
./gradlew test --tests "br.com.ocartaxo.kokazero.storage.PartitionLogStoreTest" --info

# Idempotent Producers, producer-floors.bin retention durability, and READ_COMMITTED transactions
./gradlew test --tests "br.com.ocartaxo.kokazero.transaction.TransactionCoordinatorTest" --info
```

### Option 2 — Local 3-Node Multi-Broker KRaft Cluster
Build the executable once (`./gradlew installDist`) and start 3 local brokers in separate terminals:

```bash
VOTERS="0@127.0.0.1:9092,1@127.0.0.1:9093,2@127.0.0.1:9094"

./build/install/koka-zero/bin/koka-zero --node-id=0 --port=9092 --log-dirs=/tmp/koka-cluster/node-0 --advertised-listeners=PLAINTEXT://127.0.0.1:9092 --controller-quorum-voters="$VOTERS"
./build/install/koka-zero/bin/koka-zero --node-id=1 --port=9093 --log-dirs=/tmp/koka-cluster/node-1 --advertised-listeners=PLAINTEXT://127.0.0.1:9093 --controller-quorum-voters="$VOTERS"
./build/install/koka-zero/bin/koka-zero --node-id=2 --port=9094 --log-dirs=/tmp/koka-cluster/node-2 --advertised-listeners=PLAINTEXT://127.0.0.1:9094 --controller-quorum-voters="$VOTERS"
```

---

## 8. Asynchronous Observability (RED & USE)

The `br.com.ocartaxo.kokazero.observability` package gathers contention-free in-memory telemetry backed by `LongAdder` and `AtomicLong`:

* **Per-`ApiKey` RED Metrics** (`ApiRedSnapshot`): `requests` (+ `unknownApiRequests`), `errors`, `avgLatencyMs`, and `maxLatencyMs`.
* **Resource USE Metrics** (`UseMetricsSnapshot`):
  * **Utilization & Saturation**: `activeConnections`, `peakConnections`, `totalConnectionsAccepted`, `bytesRead`, `bytesWritten`, `storageBytesAppended`, `storageBytesRead`, `storageFlushes`, `storageFlushedBatches`, `writeLaneOps`, `tailReadLaneOps`, `historicalReadLaneOps`, `historicalIoThrottledOps`, `historicalIoThrottleWaitMs`, `batchCacheHits`, `batchCacheMisses`, `batchCacheHitBytes`, `batchCacheEvictions`, `remoteSegmentsOffloaded`, `remoteSegmentsHydrated`, `remoteBytesOffloaded`, and `remoteBytesHydrated`.
  * **Errors, Hardening & Self-Healing**: `protocolErrors`, `slowlorisTimeouts`, `idleConnectionClosures`, `rejectedConnections`, `diskCircuitBreakerRejections`, `saslAuthSuccesses`, `saslAuthFailures`, `aclDenials`, and `truncatedTornBatches` (count of active-tail torn writes automatically truncated during startup recovery).

When `admin.port > 0`, `AdminHttpServer` additionally exposes `GET /healthz`, `GET /metrics` (Prometheus `0.0.4` format including `consumer_group_lag`, KRaft/ISR, `HotBatchCache`, and security metrics), and `GET /keda/groups/{groupId}` (returning HTTP `503` during coordinator unavailability or failover).

---

## 9. CI/CD, Releases, and Running with Docker

* **CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml))**: least-privilege (`contents: read`), SHA-pinned Actions running [`_gradle-build.yml`](.github/workflows/_gradle-build.yml) and [`_docker-pipeline.yml`](.github/workflows/_docker-pipeline.yml) ([`scripts/docker-smoke-test.sh`](scripts/docker-smoke-test.sh) + **Trivy** `HIGH/CRITICAL` scan).
* **CD / Release ([`.github/workflows/release.yml`](.github/workflows/release.yml))**: verifies strict SemVer 2.0.0 against [`gradle.properties`](gradle.properties) and `main` ancestry, builds universal JVM archives (`.tar.gz` / `.zip`) and standalone Linux `amd64`/`arm64` `jlink` bundles, keyless-signs (**Sigstore Cosign OIDC** + provenance/SBOM) the multi-arch GHCR image, and publishes the GitHub Release with unified `SHA256SUMS`.

```bash
# Cut a release once version=0.6.0 is committed on main
git tag v0.6.0
git push origin v0.6.0

# Verify keyless Cosign signature
cosign verify ghcr.io/ocartaxo/koka-zero:v0.6.0 \
  --certificate-identity-regexp '^https://github\.com/ocartaxo/koka-zero/\.github/workflows/_docker-pipeline\.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

---

## 10. Current Boundaries and Future Evolution

1. **New Consumer Group Protocol (KIP-848) & Dynamic KRaft Voter Reconfiguration (KIP-853)**: server-side `ConsumerGroupHeartbeat` (`68`) / `ConsumerGroupDescribe` (`69`) and dynamic voter membership changes over `__cluster_metadata-0` with paginated `FetchSnapshot`.
2. **Auxiliary Admin APIs & Cloud Tiered Storage Connectors (KIP-405)**: `ListOffsets` (`ApiKey 2`), `DeleteTopics`, `AlterConfigs`, and real object-storage backends (S3/GCS) implementing the existing `RemoteSegmentTierStore` and `.s3` marker contract.
3. **Latency Histograms (`p95`/`p99`) & OpenTelemetry/JMX Export**: extending `BrokerMetrics` beyond average/max latency with exact percentile histograms (e.g., `HdrHistogram`).

---

## 11. Architecture Decision Records (ADRs)

All design decisions, evaluated alternatives, and concrete implementation trade-offs are documented under [`docs/adr/`](docs/README.md):

* [**ADR Index**](docs/README.md)
* [**ADR-0001** — Modular Architecture and Idiomatic Kotlin](./docs/adr/0001-arquitetura-modular-e-kotlin-idiomatico.md)
* [**ADR-0002** — Structured Concurrency with Coroutines and `ktor-network`](./docs/adr/0002-concorrencia-estruturada-com-coroutines-e-ktor-network.md)
* [**ADR-0003** — Custom Binary Codec and Defensive Programming](./docs/adr/0003-codec-binario-e-programacao-defensiva.md)
* [**ADR-0004** — Append-Only Storage, Per-Partition `Mutex`, and Durability](./docs/adr/0004-armazenamento-append-only-mutex-por-particao-e-durabilidade.md)
* [**ADR-0005** — Durable Metadata Management and Immutable Snapshots](./docs/adr/0005-gestao-de-metadados-e-snapshots-imutaveis.md)
* [**ADR-0006** — Binary-Contract Testing Strategy and RED/USE Observability](./docs/adr/0006-estrategia-de-testes-e-observabilidade.md)
* [**ADR-0007** — CI/CD Pipeline (*Build Once*), `jlink` Bundles, and Signed Multi-Arch Containers](./docs/adr/0007-pipeline-ci-cd-e-empacotamento.md)
* [**ADR-0008** — Segment Rotation and Sparse Indexes (`.index` and `.timeindex`)](./docs/adr/0008-rotacao-de-segmentos-e-indices-esparsos.md)
* [**ADR-0009** — Time/Size Retention and Asynchronous *Log Compaction*](./docs/adr/0009-retencao-e-log-compaction-assincrono.md)
* [**ADR-0010** — Cooperative `Fetch` Long Polling with `SharedFlow`](./docs/adr/0010-fetch-long-polling-com-sharedflow.md)
* [**ADR-0011** — Consumer Group Coordination and Internal `__consumer_offsets` Topic](./docs/adr/0011-coordenacao-de-consumer-groups-e-consumer-offsets.md)
* [**ADR-0012** — Batch Compression (`gzip`, `snappy`, `lz4`, `zstd`), Idempotent Producers, and `READ_COMMITTED` Transactions](./docs/adr/0012-compressao-de-batches-e-transacoes-read-committed.md)
* [**ADR-0013** — Multi-Broker Replication, KRaft Consensus, and Compacted `__cluster_metadata` Snapshots](./docs/adr/0013-replicacao-multi-broker-kraft-e-snapshots-de-metadados.md)
* [**ADR-0014** — Immutable Segment Summaries (`.sum`), Torn-Write Resilient Recovery, and Grouped Multiplexed Replication](./docs/adr/0014-resumos-de-segmento-recuperacao-resiliente-e-replicacao-agrupada.md)
* [**ADR-0015** — Global FD LRU Cache (`.log`), In-Flight Group Commit, and Strict-FIFO Anti-Slowloris TCP Edge](./docs/adr/0015-cache-global-fds-group-commit-e-borda-tcp-resiliente.md)
* [**ADR-0016** — KRaft Resilience (KIP-996 Pre-Vote, CheckQuorum & Preferred Leader), Replicated Multi-Broker Coordination, EOS, and Chaos Testing](./docs/adr/0016-resiliencia-kraft-coordenacao-distribuida-eos-e-chaos-testing.md)
* [**ADR-0017** — I/O Lane Isolation (`IoLanes`), `HotBatchCache`, Disk Circuit Breaker, and Tiered Storage (`.s3`)](./docs/adr/0017-io-lanes-batch-cache-e-protecao-de-disco.md)
* [**ADR-0018** — Unified Security (`AuthorizedRouter`, TLS/mTLS, SASL `PLAIN`/`SCRAM-SHA-256`, ACLs), Admin HTTP (Prometheus/KEDA), and Additional Chaos](./docs/adr/0018-seguranca-observabilidade-keda-e-engenharia-de-caos.md)
