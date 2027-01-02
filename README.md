<div align="center">

<img src="/docs/assets/koka-zero-logo.jpeg" alt="KoKa Zero Logo" />

# KoKa Zero — Réplica Funcional e Distribuída do Apache Kafka em Kotlin (Coroutines-First)

[![CI](https://github.com/ocartaxo/koka-zero/actions/workflows/ci.yml/badge.svg)](https://github.com/ocartaxo/koka-zero/actions/workflows/ci.yml)
[![Tag](https://img.shields.io/github/v/tag/ocartaxo/koka-zero?sort=semver&label=tag)](https://github.com/ocartaxo/koka-zero/tags)

**Idioma:** Português (Brasil) | [English (US)](README.en.md)

</div>

**KoKa Zero** é um broker standalone e distribuído (multi-broker) compatível com o **Apache Kafka Wire Protocol**, projetado e implementado do zero em **Kotlin 2.2.0 (JVM 21)** com concorrência estruturada via **Kotlin Coroutines** e transporte TCP assíncrono sobre **`ktor-network`**.

O projeto reproduz de ponta a ponta a arquitetura de um cluster Kafka moderno (**Zero-ZooKeeper / KRaft**): consenso Raft nativo com *snapshots* compactados (`.checkpoint`) de `__cluster_metadata-0`, replicação pull-based entre múltiplos brokers com `ISR` dinâmico e `Produce(acks = -1)`, armazenamento multi-segmento no formato binário nativo **`RecordBatch` v2** com índices esparsos (`.index` e `.timeindex`), retenção temporal/espacial e *Log Compaction* assíncrono, *Long Polling* cooperativo via `SharedFlow`, compressão nativa (`gzip`, `snappy`, `lz4`, `zstd`), coordenação completa de **Consumer Groups** (`__consumer_offsets`), **Produtores Idempotentes e Transações ACID** (`__transaction_state`, `LSO` e isolamento `READ_COMMITTED`), segurança unificada (**TLS 1.2/1.3 & mTLS**, **SASL `PLAIN`/`SCRAM-SHA-256`** e **ACLs** centralizadas em `RequestRouter`) e observabilidade assíncrona (**RED** + **USE** + servidor HTTP Admin para **Prometheus** e **KEDA**).

---

## Sumário

1. [Diferenciais Arquiteturais](#1-diferenciais-arquiteturais)
2. [Arquitetura e Fluxo de Execução](#2-arquitetura-e-fluxo-de-execução)
3. [APIs do Kafka Wire Protocol Suportadas](#3-apis-do-kafka-wire-protocol-suportadas)
4. [Estrutura de Pacotes e Responsabilidades](#4-estrutura-de-pacotes-e-responsabilidades)
5. [Pré-requisitos, Build, Testes e Execução](#5-pré-requisitos-build-testes-e-execução)
6. [Configuração (`server.properties`, Ambiente e CLI)](#6-configuração-serverproperties-ambiente-e-cli)
7. [Exemplos Práticos Reproduzíveis Ponta a Ponta](#7-exemplos-práticos-reproduzíveis-ponta-a-ponta)
8. [Observabilidade Assíncrona (RED & USE)](#8-observabilidade-assíncrona-red--use)
9. [CI/CD, Releases e Execução via Docker](#9-cicd-releases-e-execução-via-docker)
10. [Fronteiras Atuais e Evoluções Futuras](#10-fronteiras-atuais-e-evoluções-futuras)
11. [Architecture Decision Records (ADRs)](#11-architecture-decision-records-adrs)

---

## 1. Diferenciais Arquiteturais

* **100% Coroutines-First & Concorrência Estruturada**: zero `GlobalScope`, zero `!!`, zero bloqueio desnecessário de threads. Conexões TCP, timers de rebalanceamento, expiração de transações, limpeza de segmentos, consenso KRaft e workers de replicação rodam sob hierarquia estrita de `SupervisorJob` com *graceful shutdown* determinístico.
* **Motor de Armazenamento Multi-Segmento, `SegmentChannelCache` Global LRU e Group Commit *In-Flight***:
  * Segmentos `.log` nativos `RecordBatch` v2 (`magic = 2`, `CRC32C` Castagnoli em hardware) rotacionados por `segment.bytes`, acompanhados de índices binários esparsos `.index` (`OffsetIndex`, 8 B) e `.timeindex` (`TimeIndex`, 12 B) com busca binária `O(log N)` *lock-free*, resumos imutáveis `<baseOffset>.sum` (`"KZSS"` + `CRC32C`) para **boot $O(1)$** sem releitura de `.log` fechados, auto-truncamento seletivo de *torn writes* exclusivamente na cauda ativa (`truncatedTornBatches`) e `truncateFromOffset` físico *in-place*.
  * **`SegmentChannelCache`**: cache LRU global limitado por `log.max.open.files` (default `256`) cobrindo apenas descritores `.log` (índices permanecem 100% em memória sem FDs persistentes), com *reference pinning*, fechamento diferido (`refCount == 0`) e invalidação segura no `LogCleaner` e truncamentos.
  * **Durabilidade Configurável e Group Commit *In-Flight* (`flush.mode = none | group | immediate`)**: coalescência orientada a fila *in-flight* (`flush.group.max.batches = 256`, `flush.group.linger.ms = 0`) com *gathering write* `FileChannel.write(Array<ByteBuffer>)` (`writev`) e único `force(false)` sob concorrência (até `31,3x` ops/s com 32 produtores e zero espera adicional em single-producer), garantindo que `LEO` e `SharedFlow` jamais avancem antes da conclusão do `force(false)`.
  * **`IoLanes`, `HotBatchCache`, `DiskSpaceMonitor` & `RemoteSegmentTierStore` (`.s3`)**: isolamento cooperativo de disco entre escritas (`Write Lane`), leituras na cauda (`Tail Read Lane`) e leituras históricas/compactação (`Historical Read Lane` com *token bucket* `historical.io.max.mbps` sem permissões aninhadas); cache LRU de cauda limitado estritamente por bytes (`log.batch.cache.bytes`, default `32 MiB`) invalidado instantaneamente por `structureGeneration` (*seqlock*) servindo consumidores e *followers* `ISR` sem `FileChannel.read`; *circuit breaker* preventivo de disco (`disk.circuit.breaker.pct`, default `90%`) rejeitando `Produce` em tópicos de usuário com `KAFKA_STORAGE_ERROR (56)` sem bloquear tópicos internos ou `LogCleaner`; e camada `RemoteSegmentTierStore` (`LocalRemoteSegmentTierStore` + marcador `<baseOffset>.s3` `"KZS3"` + `CRC32C`) para *offloading* sem recompressão e hidratação *single-flight* sob demanda.
  * `LogCleaner` assíncrono executando retenção por tempo (`retention.ms`), retenção por tamanho (`retention.bytes`), *Log Compaction* por chave (`cleanup.policy = compact` / `delete,compact`) e *offloading* automático opcional (`remote.storage.min.age.ms`) exclusivamente em segmentos fechados, persistindo pisos idempotentes em `producer-floors.bin` (`"KZPF"` + `CRC32C`) antes da remoção de segmentos e coordenado por geração *seqlock* sem bloquear leitores.
* **Borda TCP Resiliente Anti-Slowloris com Execução FIFO Estrita**: `KafkaServer` preserva execução FIFO estrita por conexão (compatível com `kafka-clients` oficial `enable.idempotence = true` e `max.in.flight.requests.per.connection = 5`) enquanto aplica admissão limitada (`max.connections`), orçamento global de bytes em voo (`queued.max.request.bytes`), `connections.max.idle.ms` e timeout não-reiniciável de frame completo (`request.frame.timeout.ms`) com encerramento imediato de socket.
* **Compressão `gzip` / `snappy` / `lz4` / `zstd` com *Zero Re-compression***: validação estrutural com descompressão streaming limitada contra *zip/decompression bombs* no `Produce` e preservação byte-a-byte dos payloads comprimidos em disco e na resposta de `Fetch`.
* **Long Polling Cooperativo Reativo (`SharedFlow`)**: requisições `Fetch` com `min_bytes` e `max_wait_ms` suspendem cooperativamente sem ocupar threads, acordando em sub-milissegundo ao detectar novos appends, avanços do `LastStableOffset` (`LSO`) ou avanços do `High Watermark` replicado.
* **Coordenação Nativa de Grupos e Transações *Exactly-Once* Multi-Broker**:
  * **`GroupCoordinator`**: criação lazy replicada de `__consumer_offsets` via `InternalTopicManager` (`offsets.topic.replication.factor`), roteamento real em `FindCoordinator` (single e batch), máquina de estados por grupo (`Mutex` granular por `GroupId` e barreiras `CompletableDeferred` para `JoinGroup`/`SyncGroup`), persistência de `GroupMetadata` (v2/v3), `acks = -1` via `ReplicaManager.awaitHighWatermark` e transição assíncrona (`COORDINATOR_LOAD_IN_PROGRESS` / `NOT_COORDINATOR`).
  * **`TransactionCoordinator`**: alocação durável de `(producer_id, producer_epoch)` (`InitProducerId`), deduplicação idempotente com janela deslizante de 5 batches por partição, `AddOffsetsToTxn` (`25`), `TxnOffsetCommit` (`28`), `WriteTxnMarkers` (`27, v1`) sobre `ChannelLane.CONTROL` com `coordinator_epoch` fencing e retry exponencial, *crash recovery* de `PREPARE_COMMIT`/`PREPARE_ABORT`, retenção de `LSO` e filtragem `READ_COMMITTED` (`aborted_transactions`) apoiada em `__transaction_state`.
* **Cluster Multi-Broker KRaft, Replicação ISR Dual-Lane & Chaos Testing**:
  * **`KRaftController`**: eleição por termo/voto com **KIP-996 `Pre-Vote`** (`Vote v1`), `CheckQuorum` com *step-down* automático em partição de quórum, balanceador periódico de líderes preferenciais (`leader.imbalance.check.interval.ms`) restrito a réplicas `unfenced` no `ISR`, replicação e heartbeats (`RaftAppend`), *snapshots* compactados atômicos `.checkpoint` de `__cluster_metadata-0` com truncamento de prefixo e envio `FetchSnapshot`, detecção de falha via `BrokerHeartbeat` e failover automático.
  * **`InterBrokerRpcClient` & `ReplicaManager`**: transporte TCP `ktor-network` dual-lane (`CONTROL` vs. `REPLICATION`) **multiplexado por `CorrelationId`** (`CompletableDeferred` + `Semaphore` de *in-flight*, *fail-fast* em queda de socket, TLS/mTLS + SASL opcional e suporte a `InterBrokerRpcInterceptor` para `FaultInjectingRpcTransport`) aliado a **1 worker follower agrupado por `leaderBrokerId`** (`Fetch v14` multi-partição *round-robin*), truncamento *in-place* por `leader_epoch`, `ISR` dinâmico (`AlterPartition`) e quórum `Produce(acks = -1)`.
* **Segurança Unificada (`AuthorizedRouter`, TLS/mTLS, SASL e ACLs)**: suporte opcional a `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` e `SASL_SSL` (`PLAIN` e `SCRAM-SHA-256` em `java.base` com cache LRU de digests keyed `SaslAuthCache` anti-DoS), `AclAuthorizer` centralizado em `RequestRouter` (`superUsers -> DENY -> ALLOW -> allowEveryoneIfNoAclFound`, mantendo `PLAINTEXT` aberto por padrão) e autenticação inter-broker automática.
* **Admin HTTP para Prometheus e KEDA (`admin.port`)**: servidor HTTP/1.1 leve opcional sobre `ktor-network` expondo `/healthz`, `/metrics` (formato Prometheus cobrindo RED, USE, KRaft, ISR, cache, segurança e `consumer_group_lag`) e `/keda/groups/{groupId}` protegido com HTTP `503` durante ausência/eleição/failover do coordenador para impedir *scale-down* falso.

---

## 2. Arquitetura e Fluxo de Execução

```mermaid
flowchart LR
    Clients["Clientes Kafka TCP\n(Producers / Consumers / Admin)"]
    Peers["Peers do Cluster KoKa Zero\n(KRaft Voters & Follower Replicas)"]

    subgraph BrokerRuntime["BrokerRuntime (CoroutineScope Raiz + SupervisorJob)"]
        TCP["KafkaServer (ktor-network)\nFIFO Estrito + Anti-Slowloris\n+ TLS/mTLS (SSLEngine)"]
        Router["RequestRouter / AuthorizedRouter\nHeader v1/v2 + SASL Gate + ACLs + RED"]

        subgraph ApiLayer["Handlers do Kafka Wire Protocol (26 APIs)"]
            AdminApis["Discovery & Admin\nApiVersions (18) | Metadata (3)\nCreateTopics (19) | DescribeTopicPartitions (75)"]
            SecApis["Autenticacao SASL\nSaslHandshake (17) | SaslAuthenticate (36)"]
            DataApis["Data Plane + Long Polling\nProduce (0) | Fetch (1)"]
            GroupApis["Consumer Groups\nFindCoordinator (10) | Join/Sync/Leave (11,14,13)\nHeartbeat (12) | OffsetCommit/Fetch (8,9)\nTxnOffsetCommit (28)"]
            TxnApis["Idempotencia & Transacoes EOS\nInitProducerId (22) | AddPartitionsToTxn (24)\nAddOffsetsToTxn (25) | EndTxn (26)\nWriteTxnMarkers (27)"]
            RaftApis["RPCs Inter-Broker KRaft\nVote PreVote (52) | RaftAppend (53) | FetchSnapshot (59)\nBrokerHeartbeat (63) | AlterPartition (56)"]
        end

        Meta["ClusterMetadata + InternalTopicManager\nStateFlow MetadataSnapshot\n+ MetadataSnapshotStore (.checkpoint)"]
        KRaft["KRaftController + RaftStorage\nPre-Vote (KIP-996), CheckQuorum,\nPreferred Leader & Failover"]
        RepMgr["ReplicaManager\n1 Follower Fetcher / Lider, ISR Dinamico\n& High Watermark SharedFlow"]
        Rpc["InterBrokerRpcClient\nDual-Lane Multiplexado por CorrelationId"]
        GrpCoord["GroupCoordinator\nMutex por GroupId + CompletableDeferred"]
        TxnCoord["TransactionCoordinator\nSequencias, producer-floors.bin & LSO"]
        Codec["RecordBatchCodec + BatchCompressor\n(none, gzip, snappy, lz4, zstd)"]
        Store["PartitionLogStore\nSegmentChannelCache LRU, Group Commit (writev),\nBoot O(1) (.sum), Torn-Write Healing & Seqlock"]
        Cleaner["LogCleaner (Corrotina Agendada)\nRetencao (ms/bytes) & Log Compaction"]
        Obs["BrokerMetrics & MetricsReporter\n(RED por ApiKey + USE TCP/Disco/Sec)"]
        AdminHttp["AdminHttpServer (ktor-network)\n/healthz | /metrics | /keda/groups/{id}"]
    end

    Disk[(" Armazenamento Nativo em Disco\n__cluster_metadata-0/ (.log + .checkpoint + quorum-state.bin)\n__consumer_offsets-N/ & __transaction_state-N/ (compact)\n<topic>-<partition>/<20-digit-offset>.{log,index,timeindex,sum,s3} + producer-floors.bin ")]

    Clients <==>|"Frames Big-Endian (Plain/TLS)"| TCP
    Peers <==>|"KRaft & Follower Fetch (Plain/TLS+SASL)"| TCP
    TCP --> Router
    TCP -.->|"USE"| Obs
    Router --> AdminApis & SecApis & DataApis & GroupApis & TxnApis & RaftApis
    Router -.->|"RED"| Obs
    Obs --> AdminHttp
    GrpCoord -->|"Lag"| AdminHttp

    AdminApis --> Meta & KRaft
    RaftApis --> KRaft
    KRaft <==>|"Propostas / Commits / Snapshots"| Meta
    KRaft <==>|"Lane CONTROL"| Rpc
    RepMgr <==>|"Lane REPLICATION (Fetch v14)"| Rpc
    Rpc <==>|"TCP Persistente"| Peers

    GroupApis --> GrpCoord
    GrpCoord -->|"__consumer_offsets"| Store

    TxnApis --> TxnCoord
    TxnCoord -->|"__transaction_state + Control Batches"| Store

    DataApis --> RepMgr & TxnCoord & Codec & Store
    RepMgr <==>|"HW / LEO / Truncate"| Store
    Codec --> Store
    Cleaner <==>|"Delete / Compact (Segmentos Fechados)"| Store
    Store -.->|"Disk I/O"| Obs
    Store <==>|"CRC32C + Sparse Indexes"| Disk
    Meta <==>|"CRC32C .checkpoint"| Disk
```

---

## 3. APIs do Kafka Wire Protocol Suportadas

O `RequestRouter` registra e anuncia via `ApiVersions` **26 chaves de API** compatíveis com o protocolo flexível pós-KIP-482:

| API Key | Nome da API | Versões | Req / Resp Header | Destaques de Implementação | Status |
| :---: | :--- | :---: | :---: | :--- | :---: |
| `0` | **`Produce`** | `v9 – v11` | `v2` / `v1` | Multi-tópico/partição, validação de liderança (`NOT_LEADER_OR_FOLLOWER`), quórum `acks = -1`, compressão `gzip`/`snappy`/`lz4`/`zstd`, deduplicação idempotente e validação transacional. | Completo |
| `1` | **`Fetch`** | `v13 – v16` | `v2` / `v1` | Lookup por `topic_id` (`UUID`, KIP-516), *Long Polling* cooperativo (`max_wait_ms` / `min_bytes`), travessia multi-segmento via `.index`, isolamento `READ_COMMITTED` (`LSO` + `aborted_transactions`) e replicação follower (`replica_id >= 0`, KIP-903). | Completo |
| `3` | **`Metadata`** | `v9 – v12` | `v2` / `v1` | Anúncio de todos os brokers vivos registrados no cluster, `controller_id` ativo do KRaft, `leader_id`, `leader_epoch`, `replicas`, `isr` e `offline_replicas`. | Completo |
| `8` | **`OffsetCommit`** | `v8 – v9` | `v2` / `v1` | Validação de geração/membro ativo e gravação durável de offsets e metadados em `__consumer_offsets`. | Completo |
| `9` | **`OffsetFetch`** | `v6 – v9` | `v2` / `v1` | Consulta *lock-free* de offsets comitados (formato single-group `v6–v7` e multi-group batch `v8–v9`). | Completo |
| `10` | **`FindCoordinator`** | `v3 – v6` | `v2` / `v1` | Descoberta single e batch (`coordinator_keys`) para `GROUP (0)` e `TRANSACTION (1)` com criação lazy replicada e roteamento multi-broker real. | Completo |
| `11` | **`JoinGroup`** | `v6 – v9` | `v2` / `v1` | Barreira cooperativa de rebalanceamento, eleição de líder e protocolo comum, handshake `MEMBER_ID_REQUIRED` e fencing de `group_instance_id` estático. | Completo |
| `12` | **`Heartbeat`** | `v4` | `v2` / `v1` | Renovação não-bloqueante de sessão e sinalização `REBALANCE_IN_PROGRESS (27)` / `ILLEGAL_GENERATION (22)`. | Completo |
| `13` | **`LeaveGroup`** | `v4 – v5` | `v2` / `v1` | Saída limpa em lote de membros dinâmicos/estáticos disparando rebalanceamento imediato. | Completo |
| `14` | **`SyncGroup`** | `v4 – v5` | `v2` / `v1` | Disseminação de atribuições de partições do líder eleito aos seguidores via `CompletableDeferred`. | Completo |
| `17` | **`SaslHandshake`** | `v0 – v1` | `v1` / `v0` | Negociação de mecanismos SASL habilitados (`PLAIN`, `SCRAM-SHA-256`) vinculada ao contexto da conexão. | Completo |
| `18` | **`ApiVersions`** | `v0 – v4` | `v1` (`v0–v2`) `v2` (`v3–v4`) / `v0` | Negociação KIP-511 com fallback `v0` (`UNSUPPORTED_VERSION = 35`) e anúncio dinâmico de todas as 26 APIs. | Completo |
| `19` | **`CreateTopics`** | `v5 – v7` | `v2` / `v1` | Criação replicada via consenso KRaft, encaminhamento transparente ao controller líder, alocação round-robin de réplicas (`replication_factor`) e `validate_only`. | Completo |
| `22` | **`InitProducerId`** | `v2 – v4` | `v2` / `v1` | Alocação durável de `producer_id` monotônico, *epoch bump* para fencing transacional e recuperação de transações pendentes em `__transaction_state`. | Completo |
| `24` | **`AddPartitionsToTxn`** | `v3 – v4` | `v2` / `v1` | Registro transacional de partições nos formatos single-transaction (`v3`) e multi-transaction (`v4`). | Completo |
| `25` | **`AddOffsetsToTxn`** | `v3 – v4` | `v2` / `v1` | Registro da partição de `__consumer_offsets` do grupo na transação ativa em `__transaction_state`. | Completo |
| `26` | **`EndTxn`** | `v3 – v4` | `v2` / `v1` | Commit/Abort atômico em duas fases (`PREPARE_*` -> *Control RecordBatch* local ou via `WriteTxnMarkers` -> atualização de `LSO` -> `COMPLETE_*`). | Completo |
| `27` | **`WriteTxnMarkers`** | `v1` | `v2` / `v1` | Gravação inter-broker de marcadores `COMMIT`/`ABORT` sobre `ChannelLane.CONTROL` com `coordinator_epoch` fencing, `acks = -1` e retry exponencial. | Completo |
| `28` | **`TxnOffsetCommit`** | `v3 – v4` | `v2` / `v1` | Persistência transacional de offsets em `__consumer_offsets` com `acks = -1` pendentes até `WriteTxnMarkers` (`consume-transform-produce`). | Completo |
| `36` | **`SaslAuthenticate`** | `v0 – v2` | `v1`/`v2` / `v0`/`v1` | Autenticação `PLAIN` (1 round-trip) e `SCRAM-SHA-256` (2 round-trips RFC 5802/7677) com `SaslAuthCache` LRU anti-DoS. | Completo |
| `52` | **`Vote`** | `v0 – v1` | `v2` / `v1` | Eleição de líder KRaft com KIP-996 `PreVote` (`v1`) e verificação de completude de log (`lastLogTerm`, `lastLogIndex`). | Completo |
| `53` | **`RaftAppend`** | `v0` | `v2` / `v1` | Replicação de entradas de `__cluster_metadata-0`, heartbeats do líder e avanço de `commitIndex`. | Completo |
| `56` | **`AlterPartition`** | `v0` | `v2` / `v1` | Encolhimento e expansão dinâmicos do `ISR` submetidos pelos líderes de partição ao controller KRaft. | Completo |
| `59` | **`FetchSnapshot`** | `v0` | `v2` / `v1` | Transferência e instalação atômica de snapshots compactados `.checkpoint` (`CRC32C`) para seguidores atrasados. | Completo |
| `63` | **`BrokerHeartbeat`** | `v0` | `v2` / `v1` | Registro dinâmico de endpoints de brokers, monitoramento de *liveness* e fencing com failover automático de partições. | Completo |
| `75` | **`DescribeTopicPartitions`** | `v0` | `v2` / `v1` | KIP-966: paginação/ordenação por nome de tópico expondo `leader_id`, `leader_epoch`, `replicas`, `isr` e `offline_replicas`. | Completo |

---

## 4. Estrutura de Pacotes e Responsabilidades

```text
.
├── .github/
│   ├── workflows/
│   │   ├── ci.yml                                # Orquestrador de CI (PR/main -> _gradle-build + _docker-pipeline)
│   │   ├── release.yml                           # Orquestrador de Release (verify SemVer/main -> CI -> GHCR Cosign + bundles jlink -> Release)
│   │   ├── _gradle-build.yml                     # Workflow reutilizável Gradle (check, Kover, installDist, distTar/distZip)
│   │   └── _docker-pipeline.yml                  # Workflow reutilizável Docker (smoke test, Trivy, multi-arch GHCR, Cosign e jlink)
│   └── dependabot.yml                            # Atualizações semanais (Gradle, GitHub Actions e Docker)
├── scripts/
│   └── docker-smoke-test.sh                      # Smoke test executável localmente e no CI/CD (container e bundle standalone jlink)
├── Dockerfile                                    # Multi-target BuildKit (runtime-prebuilt, standalone-bundle jlink e runtime local)
├── gradle.properties                             # Versão canônica do projeto (version=0.6.0) e flags de cache/paralelismo
├── build.gradle.kts                              # Build Gradle Kotlin DSL (JVM Toolchain 21, Application, Kover, benchmark)
├── settings.gradle.kts                           # Definição do projeto raiz (koka-zero)
├── gradle/libs.versions.toml                     # Version Catalog (Kotlin 2.2.0, Coroutines 1.10.2, Ktor 3.1.3, Snappy, LZ4, Zstd, kafka-clients test)
├── docs/
│   ├── README.md                                 # Índice geral dos Architecture Decision Records
│   └── adr/                                      # ADRs 0001 a 0018 (formato MADR / Michael Nygard)
└── src/
    ├── benchmark/                                # Harness de microbenchmark (./gradlew benchmark)
    ├── main/
    │   ├── kotlin/br/com/ocartaxo/kokazero/
    │   │   ├── App.kt                            # BrokerRuntime (composition root), joinQuorum e graceful shutdown
    │   │   ├── config/
    │   │   │   └── BrokerConfig.kt               # Configuração imutável (Defaults < server.properties < Env < CLI)
    │   │   ├── protocol/
    │   │   │   ├── ApiKey.kt                     # Enum tipado das 26 chaves do Kafka Wire Protocol
    │   │   │   ├── ErrorCode.kt                  # Códigos de erro oficiais do protocolo Kafka
    │   │   │   ├── ProtocolTypes.kt              # CorrelationId (value class), TaggedField e ProtocolDecodeException
    │   │   │   ├── BinaryReader.kt               # Leitor big-endian + varints/COMPACT_*/TAG_BUFFER anti-OOM
    │   │   │   ├── BinaryWriter.kt               # Escritor big-endian + framing exato writeSizePrefixed
    │   │   │   ├── Headers.kt                    # RequestHeader (v1/v2) e sealed interface ResponseHeader (V0/V1)
    │   │   │   └── Crc32c.kt                     # Checksum Castagnoli CRC32C nativo (JDK 21)
    │   │   ├── broker/
    │   │   │   ├── KafkaServer.kt                # Servidor TCP FIFO estrito anti-Slowloris + TLS/mTLS opcional
    │   │   │   └── RequestRouter.kt              # Fronteira única AuthorizedRouter (SASL gate + ACLs + RED)
    │   │   ├── security/
    │   │   │   ├── SecurityModels.kt             # SecurityProtocol, SaslMechanism, SslClientAuth, KafkaPrincipal, AclRule
    │   │   │   ├── ScramSha256.kt                # Implementação SCRAM-SHA-256 (RFC 5802/7677) pura sobre java.base
    │   │   │   ├── CredentialStore.kt            # Store sem senha em claro + SaslAuthCache LRU com digests keyed
    │   │   │   ├── AclAuthorizer.kt              # Avaliação centralizada de ACLs (superUsers > DENY > ALLOW)
    │   │   │   └── TlsSupport.kt                 # SSLContext e TlsChannelTransport (SSLEngine + writeMutex TLS 1.3)
    │   │   ├── admin/
    │   │   │   └── AdminHttpServer.kt            # Servidor HTTP/1.1 opcional (/healthz, /metrics Prometheus, /keda/groups)
    │   │   ├── api/
    │   │   │   ├── ApiHandler.kt                 # Contratos ApiHandler, ApiResponse e ApiVersionRange
    │   │   │   ├── ApiVersionsApi.kt             # ApiVersions (v0–v4)
    │   │   │   ├── CreateTopicsApi.kt            # CreateTopics (v5–v7) + forwarding ao líder KRaft
    │   │   │   ├── MetadataApi.kt                # Metadata (v9–v12) multi-broker
    │   │   │   ├── DescribeTopicPartitionsApi.kt # DescribeTopicPartitions (v0)
    │   │   │   ├── ProduceApi.kt                 # Produce (v9–v11) com acks=-1, idempotência e transações
    │   │   │   ├── FetchApi.kt                   # Fetch (v13–v16) com Long Polling, READ_COMMITTED e follower fetch
    │   │   │   ├── FindCoordinatorApi.kt         # FindCoordinator (v3–v6) com criação lazy e roteamento real
    │   │   │   ├── JoinGroupApi.kt               # JoinGroup (v6–v9)
    │   │   │   ├── SyncGroupApi.kt               # SyncGroup (v4–v5)
    │   │   │   ├── HeartbeatApi.kt               # Heartbeat (v4)
    │   │   │   ├── LeaveGroupApi.kt              # LeaveGroup (v4–v5)
    │   │   │   ├── OffsetCommitApi.kt            # OffsetCommit (v8–v9)
    │   │   │   ├── OffsetFetchApi.kt             # OffsetFetch (v6–v9)
    │   │   │   ├── InitProducerIdApi.kt          # InitProducerId (v2–v4)
    │   │   │   ├── AddPartitionsToTxnApi.kt      # AddPartitionsToTxn (v3–v4)
    │   │   │   ├── AddOffsetsToTxnApi.kt         # AddOffsetsToTxn (v3–v4)
    │   │   │   ├── EndTxnApi.kt                  # EndTxn (v3–v4)
    │   │   │   ├── WriteTxnMarkersApi.kt         # WriteTxnMarkers (v1)
    │   │   │   ├── TxnOffsetCommitApi.kt         # TxnOffsetCommit (v3–v4)
    │   │   │   ├── SaslHandshakeApi.kt           # SaslHandshake (v0–v1)
    │   │   │   ├── SaslAuthenticateApi.kt        # SaslAuthenticate (v0–v2)
    │   │   │   └── RaftApis.kt                   # Vote (v0–v1), RaftAppend, FetchSnapshot, BrokerHeartbeat e AlterPartition
    │   │   ├── metadata/
    │   │   │   ├── MetadataModels.kt             # TopicMetadata, PartitionMetadata, RegisteredBroker e MetadataSnapshot
    │   │   │   ├── MetadataRecordCodec.kt        # Codec binário KRaft (BrokerRegistration, TopicRecord, PartitionRecord)
    │   │   │   ├── MetadataSnapshotStore.kt      # Escrita/leitura atômica de snapshots .checkpoint com CRC32C
    │   │   │   ├── InternalTopicManager.kt       # Criação lazy replicada de __consumer_offsets e __transaction_state
    │   │   │   └── ClusterMetadata.kt            # Replay .checkpoint + sufixo __cluster_metadata-0 + StateFlow lock-free
    │   │   ├── storage/
    │   │   │   ├── StorageTypes.kt               # TopicName, PartitionId, LogOffset, TopicPartition e TopicValidator
    │   │   │   ├── IoLanes.kt                    # Isolamento Write/Tail/Historical e CooperativeBandwidthLimiter
    │   │   │   ├── HotBatchCache.kt              # Cache LRU limitado por bytes e invalidado por structureGeneration
    │   │   │   ├── DiskSpaceMonitor.kt           # Monitor periódico e circuit breaker de disco (KAFKA_STORAGE_ERROR)
    │   │   │   ├── RemoteSegmentTierStore.kt     # Contrato Tiered Storage, LocalRemoteSegmentTierStore e marcador .s3
    │   │   │   ├── SegmentChannelCache.kt        # Cache LRU global de FDs (.log) com reference pinning e fechamento diferido
    │   │   │   ├── SegmentIndex.kt               # SegmentFileNames, OffsetIndex (.index / lookupFloor) e TimeIndex (.timeindex)
    │   │   │   ├── SegmentSummary.kt             # Resumos imutáveis <baseOffset>.sum ("KZSS") e producer-floors.bin ("KZPF")
    │   │   │   ├── RecordBatchCodec.kt           # Codec nativo RecordBatch v2 + suporte a compressão e control batches
    │   │   │   ├── PartitionLogStore.kt          # Motor multi-segmento, Group Commit (writev), boot O(1), torn-write healing
    │   │   │   ├── LogCleaner.kt                 # Agendador assíncrono de retenção (tempo/tamanho) e Log Compaction
    │   │   │   └── compression/
    │   │   │       └── CompressionCodec.kt       # CompressionType e BatchCompressor (gzip, snappy, lz4, zstd + anti-bomb)
    │   │   ├── coordinator/
    │   │   │   ├── GroupModels.kt                # Estados, membros, protocolos e resultados de Consumer Groups
    │   │   │   ├── ConsumerOffsetsCodec.kt       # Codec binário de chaves/valores para __consumer_offsets
    │   │   │   └── GroupCoordinator.kt           # Máquina de estados de grupos e persistência de offsets
    │   │   ├── transaction/
    │   │   │   ├── TransactionModels.kt          # ProducerId/Epoch, estados transacionais, LSO e AbortedTransaction
    │   │   │   ├── TransactionStateCodec.kt      # Codec binário de __transaction_state e Control Markers
    │   │   │   └── TransactionCoordinator.kt     # Validação idempotente (5 batches + producer-floors.bin), 2PC e LSO
    │   │   ├── raft/
    │   │   │   ├── RaftModels.kt                 # Modelos e codecs wire das RPCs de consenso KRaft
    │   │   │   ├── RaftStorage.kt                # quorum-state.bin, log Raft em __cluster_metadata-0 e truncamento
    │   │   │   ├── InterBrokerRpcClient.kt       # Cliente TCP dual-lane multiplexado por CorrelationId + Semaphore
    │   │   │   └── KRaftController.kt            # Máquina de consenso Raft, snapshots e failover de brokers
    │   │   ├── replication/
    │   │   │   └── ReplicaManager.kt             # 1 worker follower Fetch v14 por líder, High Watermark e ISR dinâmico
    │   │   └── observability/
    │   │       ├── BrokerMetrics.kt              # Contadores lock-free RED (por ApiKey) e USE (TCP/rede/disco/tornWrites)
    │   │       └── MetricsReporter.kt            # Reporter periódico em corrotina estruturada
    │   └── resources/logback.xml                 # Configuração de logging estruturado SLF4J/Logback
    └── test/
        └── kotlin/br/com/ocartaxo/kokazero/      # 156 testes em 49 suítes (unitários, IoLanes/HotBatchCache/Tiering, TLS/SASL/ACLs, Admin HTTP KEDA, EOS 3 nós e Chaos Testing)
```

---

## 5. Pré-requisitos, Build, Testes e Execução

### Pré-requisitos
* **JDK 21** instalado (o Gradle Wrapper `8.14` incluído no repositório configura automaticamente a `jvmToolchain(21)`).
* Linux, macOS ou Windows (nenhum serviço externo como ZooKeeper ou Docker é necessário).

### Compilar, Verificar Cobertura e Executar Todos os Testes
```bash
# Compila o código, executa toda a suíte JUnit 5 (156 testes em 49 suítes) e valida cobertura Kover
./gradlew check --no-daemon

# Executar microbenchmark de armazenamento e Group Commit (none / immediate / group)
./gradlew benchmark --no-daemon

# Executar apenas os testes com saída detalhada no console
./gradlew test --console=plain

# Gerar distribuição executável (build/install/koka-zero/bin/koka-zero)
./gradlew installDist
```

### Executar o Broker Standalone
```bash
./gradlew run --args="--node-id=0 --host=0.0.0.0 --port=9092 --log-dirs=/tmp/koka-zero-logs --flush-on-produce=true"
```

Ou fornecendo um arquivo `server.properties`:
```properties
# server.properties
node.id=0
host.name=0.0.0.0
port=9092
log.dirs=/tmp/koka-zero-logs
segment.bytes=134217728
cleanup.policy=delete
flush.on.produce=true
metrics.report.interval.ms=30000
```

```bash
./gradlew run --args="--config /caminho/para/server.properties"
```

---

## 6. Configuração (`server.properties`, Ambiente e CLI)

`BrokerConfig` aplica estritamente a ordem de precedência:
**`Defaults < server.properties < Variáveis de Ambiente < Flags CLI`**.

| Propriedade (`server.properties`) | Variável de Ambiente | Flag CLI | Default | Descrição |
| :--- | :--- | :--- | :---: | :--- |
| `node.id` / `broker.id` | `KAFKA_NODE_ID` / `KAFKA_BROKER_ID` | `--node-id` / `--broker-id` | `0` | Identificador único não-negativo do nó no cluster KRaft. |
| `host.name` | `KAFKA_HOST` | `--host` | `0.0.0.0` | Endereço IP/interface de bind TCP. |
| `port` | `KAFKA_PORT` | `--port` | `9092` | Porta TCP (`0` seleciona porta efêmera automática). |
| `log.dirs` | `KAFKA_LOG_DIRS` | `--log-dirs` / `--log-dir` | `/tmp/koka-zero-logs` | Diretório base para segmentos `.log`, índices e snapshots. |
| `max.request.size` | `KAFKA_MAX_REQUEST_SIZE` | `--max-request-size` | `1048576` (1 MiB) | Tamanho máximo permitido de frame TCP (`16 B .. 100 MiB`). |
| `max.connections` | `KAFKA_MAX_CONNECTIONS` | `--max-connections` | `1024` | Limite global simultâneo de conexões TCP aceitas (`>= 1`). |
| `queued.max.request.bytes` | `KAFKA_QUEUED_MAX_REQUEST_BYTES` | `--queued-max-request-bytes` | `67108864` (64 MiB) | Orçamento global máximo de bytes de requisições em voo no `KafkaServer`. |
| `connections.max.idle.ms` | `KAFKA_CONNECTIONS_MAX_IDLE_MS` | `--connections-max-idle-ms` | `600000` (10 min) | Tempo máximo de inatividade entre frames completos antes de fechar o socket. |
| `request.frame.timeout.ms` | `KAFKA_REQUEST_FRAME_TIMEOUT_MS` | `--request-frame-timeout-ms` | `30000` (30 s) | Tempo máximo para completar um frame TCP (anti-Slowloris). |
| `flush.mode` | `KAFKA_FLUSH_MODE` | `--flush-mode` | `none` | Modo de durabilidade: `none`, `group` (coalescência *in-flight*) ou `immediate`. |
| `flush.group.max.batches` | `KAFKA_FLUSH_GROUP_MAX_BATCHES` | `--flush-group-max-batches` | `256` | Máximo de requisições coalescidas em um único `force(false)` no modo `group`. |
| `flush.group.linger.ms` | `KAFKA_FLUSH_GROUP_LINGER_MS` | `--flush-group-linger-ms` | `0` | Espera opcional (ms) de coalescência quando não há saturação (`0` = zero espera ociosa). |
| `flush.on.produce` | `KAFKA_FLUSH_ON_PRODUCE` | `--flush-on-produce` | `false` | Legado retrocompatível: `true` equivale a `flush.mode=immediate`. |
| `log.max.open.files` | `KAFKA_LOG_MAX_OPEN_FILES` | `--log-max-open-files` | `256` | Orçamento global LRU de descritores `.log` abertos em `SegmentChannelCache`. |
| `historical.io.max.mbps` | `KAFKA_HISTORICAL_IO_MAX_MBPS` | `--historical-io-max-mbps` | `0.0` | Limite cooperativo em MiB/s na *Historical Lane* (`0.0` desabilita throttling). |
| `log.batch.cache.bytes` | `KAFKA_LOG_BATCH_CACHE_BYTES` | `--log-batch-cache-bytes` | `33554432` (32 MiB) | Orçamento máximo em bytes do `HotBatchCache` (`0` desabilita). |
| `disk.circuit.breaker.pct` | `KAFKA_DISK_CIRCUIT_BREAKER_PCT` | `--disk-circuit-breaker-pct` | `90.0` | Percentual de uso de disco que ativa `KAFKA_STORAGE_ERROR` em tópicos de usuário (`0.0` desabilita). |
| `remote.storage.local.dir` | `KAFKA_REMOTE_STORAGE_LOCAL_DIR` | `--remote-storage-local-dir` | *(desabilitado)* | Diretório local opcional para `LocalRemoteSegmentTierStore` (`.s3`). |
| `remote.storage.min.age.ms` | `KAFKA_REMOTE_STORAGE_MIN_AGE_MS` | `--remote-storage-min-age-ms` | `-1` | Idade mínima (ms) para *offload* automático de segmentos fechados no `LogCleaner` (`-1` desabilita). |
| `metrics.report.interval.ms` | `KAFKA_METRICS_INTERVAL_MS` | `--metrics-interval-ms` | `60000` | Intervalo do log periódico de métricas RED/USE (`0` desabilita). |
| `segment.bytes` | `KAFKA_SEGMENT_BYTES` | `--segment-bytes` | `1073741824` (1 GiB) | Tamanho máximo de um segmento `.log` antes da rotação (`>= 64 B`). |
| `index.interval.bytes` | `KAFKA_INDEX_INTERVAL_BYTES` | `--index-interval-bytes` | `4096` (4 KiB) | Granularidade em bytes entre entradas esparsas em `.index` / `.timeindex`. |
| `retention.ms` | `KAFKA_RETENTION_MS` | `--retention-ms` | `604800000` (7 dias) | Tempo máximo de retenção de segmentos fechados (`-1` ilimitado). |
| `retention.bytes` | `KAFKA_RETENTION_BYTES` | `--retention-bytes` | `-1` | Limite espacial por partição em segmentos fechados (`-1` ilimitado). |
| `log.cleanup.interval.ms` | `KAFKA_LOG_CLEANUP_INTERVAL_MS` | `--log-cleanup-interval-ms` | `300000` (5 min) | Intervalo entre execuções automáticas do `LogCleaner` (`0` desabilita). |
| `cleanup.policy` | `KAFKA_CLEANUP_POLICY` | `--cleanup-policy` | `delete` | Política de limpeza: `delete`, `compact` ou `delete,compact`. |
| `offsets.topic.num.partitions` | `KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS` | `--offsets-topic-num-partitions` | `16` | Número de partições do tópico interno `__consumer_offsets` (`1..1024`). |
| `offsets.topic.replication.factor` | `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | `--offsets-topic-replication-factor` | `3` | Fator de replicação desejado para `__consumer_offsets` (`1..100`). |
| `group.min.session.timeout.ms` | `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS` | `--group-min-session-timeout-ms` | `1000` | Menor `session_timeout_ms` aceito em `JoinGroup`. |
| `group.max.session.timeout.ms` | `KAFKA_GROUP_MAX_SESSION_TIMEOUT_MS` | `--group-max-session-timeout-ms` | `1800000` (30 min) | Maior `session_timeout_ms` aceito em `JoinGroup`. |
| `group.initial.rebalance.delay.ms` | `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `--group-initial-rebalance-delay-ms` | `0` | Atraso inicial adicional ao formar um novo Consumer Group. |
| `transaction.state.log.num.partitions` | `KAFKA_TRANSACTION_STATE_LOG_NUM_PARTITIONS` | `--transaction-state-log-num-partitions` | `8` | Número de partições do tópico interno `__transaction_state` (`1..1024`). |
| `transaction.state.log.replication.factor` | `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR` | `--transaction-state-log-replication-factor` | `3` | Fator de replicação desejado para `__transaction_state` (`1..100`). |
| `transaction.max.timeout.ms` | `KAFKA_TRANSACTION_MAX_TIMEOUT_MS` | `--transaction-max-timeout-ms` | `900000` (15 min) | Teto máximo permitido para `transaction_timeout_ms`. |
| `controller.quorum.voters` | `KAFKA_CONTROLLER_QUORUM_VOTERS` | `--controller-quorum-voters` | *(vazio = single-node)* | Lista de votantes KRaft no formato `id@host:port,id2@host2:port2`. |
| `advertised.listeners` | `KAFKA_ADVERTISED_LISTENERS` | `--advertised-listeners` | *(inferido de host:port)* | Endpoints anunciados aos clientes/peers (`PLAINTEXT://host:port,...`). |
| `inter.broker.listener.name` | `KAFKA_INTER_BROKER_LISTENER_NAME` | `--inter-broker-listener-name` | `PLAINTEXT` | Nome do listener em `advertised.listeners` usado para tráfego inter-broker. |
| `metadata.max.records.between.snapshots` | `KAFKA_METADATA_MAX_RECORDS_BETWEEN_SNAPSHOTS` | `--metadata-max-records-between-snapshots` | `1000` | Limiar de registros aplicados em `__cluster_metadata-0` para gerar `.checkpoint`. |
| `leader.imbalance.check.interval.ms` | `KAFKA_LEADER_IMBALANCE_CHECK_INTERVAL_MS` | `--leader-imbalance-check-interval-ms` | `300000` (5 min) | Intervalo do balanceador periódico de líderes preferenciais (`0` desabilita). |
| `security.protocol` | `KAFKA_SECURITY_PROTOCOL` | `--security-protocol` | `PLAINTEXT` | Modo de transporte/autenticação do listener (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`). |
| `sasl.enabled.mechanisms` | `KAFKA_SASL_ENABLED_MECHANISMS` | `--sasl-enabled-mechanisms` | `PLAIN,SCRAM-SHA-256` | Lista separada por vírgula de mecanismos SASL habilitados. |
| `sasl.mechanism.inter.broker.protocol` | `KAFKA_SASL_INTER_BROKER_MECHANISM` | `--sasl-inter-broker-mechanism` | `PLAIN` | Mecanismo SASL utilizado pelos clientes RPC inter-broker. |
| `sasl.users` | `KAFKA_SASL_USERS` | `--sasl-users` | *(vazio)* | Mapa de credenciais no formato `user=pass,user2=pass2`. |
| `sasl.inter.broker.username` / `password` | `KAFKA_SASL_INTER_BROKER_USERNAME` / `PASSWORD` | `--sasl-inter-broker-username` / `password` | *(nulo)* | Credenciais opcionais para autenticar conexões inter-broker em modos SASL. |
| `sasl.auth.cache.max.entries` | `KAFKA_SASL_AUTH_CACHE_MAX_ENTRIES` | `--sasl-auth-cache-max-entries` | `1024` | Limite LRU do cache de digests SASL verificados (`0` desabilita). |
| `sasl.auth.cache.ttl.ms` | `KAFKA_SASL_AUTH_CACHE_TTL_MS` | `--sasl-auth-cache-ttl-ms` | `300000` (5 min) | TTL em ms das entradas do cache SASL (`0` desabilita). |
| `ssl.keystore.location` / `password` / `type` | `KAFKA_SSL_KEYSTORE_*` | `--ssl-keystore-*` | *(nulo / PKCS12)* | Keystore obrigatório para `SSL` e `SASL_SSL` (`ssl.key.password` opcional). |
| `ssl.truststore.location` / `password` / `type` | `KAFKA_SSL_TRUSTSTORE_*` | `--ssl-truststore-*` | *(nulo / PKCS12)* | Truststore opcional para clientes RPC inter-broker e validação mTLS. |
| `ssl.client.auth` | `KAFKA_SSL_CLIENT_AUTH` | `--ssl-client-auth` | `none` | Modo mTLS para clientes: `none`, `requested` ou `required`. |
| `acl.rules` | `KAFKA_ACL_RULES` | `--acl-rules` | *(vazio)* | Regras `<ALLOW\|DENY>:<principal>:<RESOURCE>:<name>:<OPERATION>`. |
| `acl.super.users` | `KAFKA_ACL_SUPER_USERS` | `--acl-super-users` | *(vazio)* | Lista de super-usuários (`User:admin,...`) que ignoram restrições ACL. |
| `acl.allow.everyone.if.no.acl.found` | `KAFKA_ACL_ALLOW_EVERYONE_IF_NO_ACL_FOUND` | `--acl-allow-everyone-if-no-acl-found` | `true` | Permite acesso quando nenhuma regra ACL casa (`true` preserva padrão aberto). |
| `admin.host` / `admin.port` | `KAFKA_ADMIN_HOST` / `KAFKA_ADMIN_PORT` | `--admin-host` / `--admin-port` | `0.0.0.0` / `0` | Bind do servidor HTTP Admin (`/healthz`, `/metrics`, `/keda/groups`); `0` desabilita. |
| *(Caminho do arquivo)* | `KAFKA_CONFIG_FILE` | `--config` *(ou posicional)* | — | Arquivo `.properties` opcional carregado na inicialização. |

Overrides pontuais também podem ser passados via `--override chave=valor` (ex.: `--override cleanup.policy=delete,compact`).

---

## 7. Exemplos Práticos Reproduzíveis Ponta a Ponta

### Opção 1 — Executar as Suítes E2E Automatizadas (Standalone, Consumer Groups, Transações e Cluster KRaft 3 Nós)
```bash
# Cluster KRaft real de 3 brokers TCP: eleição Raft, CreateTopics(RF=3), Produce(acks=-1), failover de líder, ISR dinâmico e snapshot .checkpoint
./gradlew test --tests "br.com.ocartaxo.kokazero.cluster.MultiBrokerClusterIntegrationTest" --info

# Resiliência KRaft (KIP-996 Pre-Vote, CheckQuorum step-down e balanceador de líder preferencial)
./gradlew test --tests "br.com.ocartaxo.kokazero.raft.KRaftResilienceTest" --info

# Coordenação Multi-Broker Real (FindCoordinator, __consumer_offsets acks=-1, kill imediato pós-commitSync)
./gradlew test --tests "br.com.ocartaxo.kokazero.cluster.MultiBrokerCoordinatorIntegrationTest" --info

# EOS Multi-Broker ponta a ponta (consume-transform-produce com WriteTxnMarkers, AddOffsetsToTxn e TxnOffsetCommit)
./gradlew test --tests "br.com.ocartaxo.kokazero.cluster.MultiBrokerEosIntegrationTest" --info

# Chaos Testing com FaultInjectingRpcTransport + ClusterInvariantChecker (5 cenários: partição assimétrica, crash 2PC, failover TxnOffsetCommit, torn writes aleatórios + restart e SASL SCRAM + DiskSpaceMonitor)
./gradlew test --tests "br.com.ocartaxo.kokazero.chaos.ChaosClusterFaultInjectionTest" --info

# Segurança TLS/mTLS, SASL PLAIN & SCRAM-SHA-256 e ACLs (single-node e cluster KRaft 3 nós sobre SASL_SSL)
./gradlew test --tests "br.com.ocartaxo.kokazero.security.*" --info

# Admin HTTP Server (/healthz, /metrics Prometheus e /keda/groups/{id} com HTTP 503 em failover)
./gradlew test --tests "br.com.ocartaxo.kokazero.admin.AdminHttpServerTest" --info

# Coordenação de Consumer Groups (JoinGroup/SyncGroup/Heartbeat/OffsetCommit + restart + OffsetFetch)
./gradlew test --tests "br.com.ocartaxo.kokazero.coordinator.ConsumerGroupIntegrationTest" --info

# Produtores Idempotentes e Transações ACID (InitProducerId, COMMIT/ABORT, retenção de LSO e READ_COMMITTED)
./gradlew test --tests "br.com.ocartaxo.kokazero.transaction.IdempotentAndTransactionIntegrationTest" --info

# Compressão nativa (gzip, snappy, lz4, zstd) + defesas anti-decompression-bomb
./gradlew test --tests "br.com.ocartaxo.kokazero.storage.compression.BatchCompressionTest" --info
```

### Opção 2 — Broker Standalone, Compressão e Consumer Groups com CLI Oficial Apache Kafka
1. **Inicie o KoKa Zero** no Terminal 1:
   ```bash
   ./gradlew run --args="--node-id=0 --port=9092 --log-dirs=/tmp/koka-demo --flush-on-produce=true"
   ```
2. **Crie um tópico, produza lotes comprimidos e consuma com um Consumer Group** no Terminal 2 (usando as ferramentas CLI do Apache Kafka 3.7+):
   ```bash
   # Criar tópico "pedidos" com 3 partições
   kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic pedidos --partitions 3 --replication-factor 1

   # Produzir mensagens comprimidas com LZ4 e idempotência habilitada
   printf "p-1:criado\np-2:pago\np-3:enviado\n" | \
     kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic pedidos \
       --compression-codec lz4 \
       --property parse.key=true --property key.separator=:

   # Consumir através de um Consumer Group (persiste commits em __consumer_offsets) em isolamento READ_COMMITTED
   kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic pedidos \
     --group processadores-pedidos \
     --isolation-level read_committed \
     --from-beginning --property print.key=true --max-messages 3

   # Inspecionar os offsets comitados pelo grupo
   kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe --group processadores-pedidos
   ```

### Opção 3 — Subindo um Cluster Local Multi-Broker KRaft de 3 Nós
Gere o binário uma vez (`./gradlew installDist`) e inicie 3 brokers locais em terminais separados formando um quórum Raft:

```bash
VOTERS="0@127.0.0.1:9092,1@127.0.0.1:9093,2@127.0.0.1:9094"

# Terminal 1 — Nó 0
./build/install/koka-zero/bin/koka-zero \
  --node-id=0 --port=9092 --log-dirs=/tmp/koka-cluster/node-0 \
  --advertised-listeners=PLAINTEXT://127.0.0.1:9092 \
  --controller-quorum-voters="$VOTERS"

# Terminal 2 — Nó 1
./build/install/koka-zero/bin/koka-zero \
  --node-id=1 --port=9093 --log-dirs=/tmp/koka-cluster/node-1 \
  --advertised-listeners=PLAINTEXT://127.0.0.1:9093 \
  --controller-quorum-voters="$VOTERS"

# Terminal 3 — Nó 2
./build/install/koka-zero/bin/koka-zero \
  --node-id=2 --port=9094 --log-dirs=/tmp/koka-cluster/node-2 \
  --advertised-listeners=PLAINTEXT://127.0.0.1:9094 \
  --controller-quorum-voters="$VOTERS"
```

Agora crie um tópico replicado (`--replication-factor 3`) conectando-se a **qualquer** nó do cluster (seguidores encaminham `CreateTopics` automaticamente ao controller líder eleito) e produza com `acks=all`:

```bash
kafka-topics.sh --bootstrap-server 127.0.0.1:9093 \
  --create --topic pagamentos-criticos --partitions 3 --replication-factor 3

kafka-topics.sh --bootstrap-server 127.0.0.1:9092 \
  --describe --topic pagamentos-criticos

printf "tx-100:aprovado\ntx-101:liquidado\n" | \
  kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094 \
    --topic pagamentos-criticos --request-required-acks all \
    --property parse.key=true --property key.separator=:
```

Se você encerrar o líder atual (`Ctrl+C`), o quórum sobrevivente detecta a expiração de `BrokerHeartbeat`, encolhe o `ISR`, promove automaticamente uma réplica sincronizada a novo líder (`leader_epoch + 1`) e mantém leituras e escritas disponíveis sem perda de mensagens confirmadas.

---

## 8. Observabilidade Assíncrona (RED & USE)

O pacote `br.com.ocartaxo.kokazero.observability` coleta telemetria em memória sem contenção usando `LongAdder` e `AtomicLong`:

* **Métricas RED por `ApiKey`** (`ApiRedSnapshot`):
  * **Rate / Volume**: `requests` totais despachados por chave de API (incluindo APIs de dados, grupos, transações e consenso KRaft) + `unknownApiRequests`.
  * **Errors**: `errors` contabilizados tanto em falhas de versão/protocolo quanto quando o handler retorna códigos de erro Kafka (`error_code != 0`).
  * **Duration**: `avgLatencyMs` e `maxLatencyMs` calculados com `System.nanoTime()` monotônico.
* **Métricas USE de Recursos** (`UseMetricsSnapshot`):
  * **Utilization & Saturation**: `activeConnections`, `peakConnections`, `totalConnectionsAccepted`, `bytesRead`, `bytesWritten`, `storageBytesAppended`, `storageBytesRead`, `storageFlushes`, `storageFlushedBatches`, `writeLaneOps`, `tailReadLaneOps`, `historicalReadLaneOps`, `historicalIoThrottledOps`, `historicalIoThrottleWaitMs`, `batchCacheHits`, `batchCacheMisses`, `batchCacheHitBytes`, `batchCacheEvictions`, `remoteSegmentsOffloaded`, `remoteSegmentsHydrated`, `remoteBytesOffloaded` e `remoteBytesHydrated`.
  * **Errors, Hardening & Self-Healing**: `protocolErrors` (frames fora dos limites `10..maxRequestBytes` ou payloads binários corrompidos), `slowlorisTimeouts` (frames incompletos/drip-feed encerrados), `idleConnectionClosures` (conexões ociosas encerradas), `rejectedConnections` (excesso acima de `max.connections`), `diskCircuitBreakerRejections` (rejeições `KAFKA_STORAGE_ERROR` acima de `disk.circuit.breaker.pct`), `saslAuthSuccesses`, `saslAuthFailures`, `aclDenials` e `truncatedTornBatches` (contagem de *torn writes* auto-truncados na cauda de segmentos ativos durante *crash recovery*).

`MetricsReporter` roda como corrotina filha dentro do `serverScope` de `KafkaServer`, emitindo periodicamente e no *graceful shutdown* resumos estruturados de telemetria. Quando `admin.port > 0`, o `AdminHttpServer` expõe adicionalmente `GET /healthz`, `GET /metrics` (formato Prometheus `0.0.4` incluindo `consumer_group_lag`, métricas KRaft/ISR, `HotBatchCache` e segurança) e `GET /keda/groups/{groupId}` (retornando HTTP `503` em indisponibilidade ou failover do coordenador).

---

## 9. CI/CD, Releases e Execução via Docker

### Pipeline de CI/CD (GitHub Actions — *Build Once, Verify Everywhere*)
* **CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml))**: acionado em `push` para `main`, `pull_request` e `workflow_dispatch` com permissões mínimas (`contents: read`) e todas as actions pinadas por commit SHA. Reutiliza [`_gradle-build.yml`](.github/workflows/_gradle-build.yml) (compilação única, testes + cobertura Kover + `installDist`) e [`_docker-pipeline.yml`](.github/workflows/_docker-pipeline.yml) (*smoke test* via [`scripts/docker-smoke-test.sh`](scripts/docker-smoke-test.sh) e scan de vulnerabilidades `HIGH/CRITICAL` com **Trivy**).
* **CD / Release ([`.github/workflows/release.yml`](.github/workflows/release.yml))**: acionado por push de tags `vX.Y.Z` / `vX.Y.Z-rc.N` (ou `workflow_dispatch` na `main`). Executa validação *fail-fast* de SemVer 2.0.0 estrito contra [`gradle.properties`](gradle.properties) e ancestralidade em `main`, roda o CI completo, empacota tanto as **distribuições JVM universais** (`.tar.gz` e `.zip`) quanto **bundles Linux standalone (`linux-amd64` e `linux-arm64`) com JRE 21 mínima via `jlink`** (sem exigir Java no host), publica e assina (*keyless* via **Sigstore Cosign OIDC** + `provenance`/`sbom`) a imagem multi-arch (`linux/amd64,linux/arm64`) no **GHCR** e cria a **GitHub Release** com `SHA256SUMS` unificado.
* **Dependabot ([`.github/dependabot.yml`](.github/dependabot.yml))**: verifica semanalmente atualizações de dependências Gradle, GitHub Actions e imagens base Docker.

### Cortando uma Release e Verificando a Assinatura Cosign
```bash
# 1. Garanta que `version=X.Y.Z` em gradle.properties esteja commitado na main
git tag v0.6.0
git push origin v0.6.0

# 2. Verificar a assinatura keyless (Sigstore OIDC) da imagem publicada no GHCR
cosign verify ghcr.io/ocartaxo/koka-zero:v0.6.0 \
  --certificate-identity-regexp '^https://github\.com/ocartaxo/koka-zero/\.github/workflows/_docker-pipeline\.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

### Executando o Broker via Docker
```bash
# Build local da imagem multi-stage (JRE 21 Alpine + libc6-compat, usuário não-root)
docker build -t koka-zero:local .
./scripts/docker-smoke-test.sh koka-zero:local

# Executar com persistência em volume nomeado e porta 9092 exposta
docker run --rm -it \
  --name koka-zero \
  -p 9092:9092 \
  -v koka-zero-data:/var/lib/kafka/data \
  -e KAFKA_FLUSH_ON_PRODUCE=true \
  ghcr.io/ocartaxo/koka-zero:latest
```

---

## 10. Fronteiras Atuais e Evoluções Futuras

Com rotação de segmentos e índices esparsos, retenção e *Log Compaction*, *Long Polling* cooperativo, Consumer Groups, compressão de batches (`gzip`/`snappy`/`lz4`/`zstd`), produtores idempotentes/transações `READ_COMMITTED`, replicação multi-broker KRaft com snapshots `.checkpoint`, segurança unificada (TLS/mTLS, SASL `PLAIN`/`SCRAM-SHA-256` e ACLs) e observabilidade Prometheus/KEDA integralmente implementados, as fronteiras deliberadas do projeto frente a uma implantação corporativa completa do Apache Kafka são:

1. **Novo Protocolo Server-Side de Consumer Groups (KIP-848)**: o `GroupCoordinator` implementa integralmente o protocolo clássico universal (`JoinGroup`/`SyncGroup`/`Heartbeat`/`LeaveGroup`); as novas APIs declarativas `ConsumerGroupHeartbeat` (`68`) e `ConsumerGroupDescribe` (`69`) podem ser adicionadas sobre a mesma infraestrutura de `__consumer_offsets`.
2. **Reconfiguração Dinâmica de Votantes KRaft (KIP-853) e `FetchSnapshot` Paginado**: a lista de votantes do quórum é definida na inicialização (`controller.quorum.voters` / `joinQuorum`) e os snapshots `.checkpoint` são transferidos atomicamente em uma única mensagem; clusters com catálogos de dezenas de milhares de partições beneficiam-se de streaming paginado por chunks e adição/remoção dinâmica de votantes.
3. **APIs Administrativas Auxiliares (`ListOffsets`, `DeleteTopics`, `AlterConfigs`) e Conectores Cloud de *Tiered Storage* (KIP-405)**: exposição do índice `.timeindex` via `ListOffsets` (`ApiKey 2`) para busca remota de offsets por timestamp pelos clientes e implementação de conectores remotos reais (S3/GCS) sobre o contrato `RemoteSegmentTierStore` e marcadores `.s3` já existentes.
4. **Histogramas de Latência (`p95`/`p99`) e Exportação OpenTelemetry/JMX**: evolução de `BrokerMetrics` além de média/máxima com percentis exatos (ex.: `HdrHistogram`).

---

## 11. Architecture Decision Records (ADRs)

Todas as decisões de design, alternativas avaliadas e *trade-offs* reais do código estão documentados em [`docs/adr/`](docs/README.md):

* [**Índice Geral de ADRs**](docs/README.md)
* [**ADR-0001** — Arquitetura Modular e Kotlin Idiomático](./docs/adr/0001-arquitetura-modular-e-kotlin-idiomatico.md)
* [**ADR-0002** — Concorrência Estruturada com Coroutines e `ktor-network`](./docs/adr/0002-concorrencia-estruturada-com-coroutines-e-ktor-network.md)
* [**ADR-0003** — Codec Binário Próprio e Programação Defensiva](./docs/adr/0003-codec-binario-e-programacao-defensiva.md)
* [**ADR-0004** — Armazenamento Append-Only, `Mutex` por Partição e Durabilidade](./docs/adr/0004-armazenamento-append-only-mutex-por-particao-e-durabilidade.md)
* [**ADR-0005** — Gestão de Metadados Duráveis e Snapshots Imutáveis](./docs/adr/0005-gestao-de-metadados-e-snapshots-imutaveis.md)
* [**ADR-0006** — Estratégia de Testes Orientada ao Contrato Binário e Observabilidade RED/USE](./docs/adr/0006-estrategia-de-testes-e-observabilidade.md)
* [**ADR-0007** — Pipeline de CI/CD, Empacotamento Distribuível e Containerização Segura](./docs/adr/0007-pipeline-ci-cd-e-empacotamento.md)
* [**ADR-0008** — Rotação de Segmentos e Índices Esparsos (`.index` e `.timeindex`)](./docs/adr/0008-rotacao-de-segmentos-e-indices-esparsos.md)
* [**ADR-0009** — Retenção Temporal/Espacial e *Log Compaction* Assíncrono](./docs/adr/0009-retencao-e-log-compaction-assincrono.md)
* [**ADR-0010** — Long Polling Cooperativo em `Fetch` com `SharedFlow` (`max_wait_ms` e `min_bytes`)](./docs/adr/0010-fetch-long-polling-com-sharedflow.md)
* [**ADR-0011** — Coordenação de Consumer Groups e Tópico Interno `__consumer_offsets`](./docs/adr/0011-coordenacao-de-consumer-groups-e-consumer-offsets.md)
* [**ADR-0012** — Compressão de Batches (`gzip`, `snappy`, `lz4`, `zstd`), Produtores Idempotentes e Transações (`READ_COMMITTED`)](./docs/adr/0012-compressao-de-batches-e-transacoes-read-committed.md)
* [**ADR-0013** — Replicação Multi-Broker, Consenso Raft (KRaft) e Snapshots Compactados de `__cluster_metadata`](./docs/adr/0013-replicacao-multi-broker-kraft-e-snapshots-de-metadados.md)
* [**ADR-0014** — Resumos Imutáveis de Segmento (`.sum`), Recuperação Resiliente a *Torn Writes* e Replicação Multiplexada Agrupada por Líder](./docs/adr/0014-resumos-de-segmento-recuperacao-resiliente-e-replicacao-agrupada.md)
* [**ADR-0015** — Cache Global LRU de Descritores (`.log`), Group Commit *In-Flight* e Borda TCP Anti-Slowloris com FIFO Estrito](./docs/adr/0015-cache-global-fds-group-commit-e-borda-tcp-resiliente.md)
* [**ADR-0016** — Resiliência KRaft (KIP-996 Pre-Vote, CheckQuorum e Preferred Leader), Coordenação Multi-Broker Replicada, EOS e Chaos Testing](./docs/adr/0016-resiliencia-kraft-coordenacao-distribuida-eos-e-chaos-testing.md)
* [**ADR-0017** — Isolamento de I/O em Lanes (`IoLanes`), Cache de Cauda (`HotBatchCache`), Circuit Breaker de Disco e Tiered Storage (`.s3`)](./docs/adr/0017-io-lanes-batch-cache-e-protecao-de-disco.md)
* [**ADR-0018** — Segurança Unificada (`AuthorizedRouter`, TLS/mTLS, SASL `PLAIN`/`SCRAM-SHA-256`, ACLs), Admin HTTP (Prometheus/KEDA) e Caos Adicional](./docs/adr/0018-seguranca-observabilidade-keda-e-engenharia-de-caos.md)
