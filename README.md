# KoKa Zero — Réplica Funcional do Apache Kafka em Kotlin (Coroutines-First)

[![CI](https://github.com/ocartaxo/koka-zero/actions/workflows/ci.yml/badge.svg)](https://github.com/ocartaxo/koka-zero/actions/workflows/ci.yml)

**Idioma:** Português (Brasil) | [English (US)](README.en.md)

**KoKa Zero** é um broker standalone, autônomo e compatível com o **Apache Kafka Wire Protocol**, projetado e implementado do zero em **Kotlin 2.2.0 (JVM 21)** com concorrência estruturada via **Kotlin Coroutines** e transporte TCP assíncrono sobre **`ktor-network`**.

O projeto reproduz de ponta a ponta o fluxo real de um broker Kafka moderno (pós-KIP-482 / KRaft): negociação de versões, criação dinâmica e descoberta de tópicos com persistência de metadados em `__cluster_metadata-0`, escrita append-only concorrente no formato binário nativo **`RecordBatch` v2** (com verificação `CRC32C` em hardware), consumo sequencial por `UUID` de tópico e observabilidade assíncrona leve (**RED** + **USE**).

---

## Sumário

1. [Diferenciais Arquiteturais](#1-diferenciais-arquiteturais)
2. [Arquitetura e Fluxo de Execução](#2-arquitetura-e-fluxo-de-execução)
3. [APIs do Kafka Wire Protocol Suportadas](#3-apis-do-kafka-wire-protocol-suportadas)
4. [Estrutura de Pacotes e Responsabilidades](#4-estrutura-de-pacotes-e-responsabilidades)
5. [Pré-requisitos, Build, Testes e Execução](#5-pré-requisitos-build-testes-e-execução)
6. [Configuração (`server.properties`, Ambiente e CLI)](#6-configuração-serverproperties-ambiente-e-cli)
7. [Exemplo Prático Reproduzível Ponta a Ponta](#7-exemplo-prático-reproduzível-ponta-a-ponto)
8. [Observabilidade Assíncrona (RED & USE)](#8-observabilidade-assíncrona-red--use)
9. [CI/CD, Releases e Execução via Docker](#9-cicd-releases-e-execução-via-docker)
10. [Limitações Conhecidas e Próximos Passos Evolutivos](#10-limitações-conhecidas-e-próximos-passos-evolutivos)
11. [Architecture Decision Records (ADRs)](#11-architecture-decision-records-adrs)

---

## 1. Diferenciais Arquiteturais

* **100% Coroutines-First & Concorrência Estruturada**: zero `GlobalScope`, zero `!!`, zero bloqueio desnecessário de threads. Cada conexão TCP roda em uma corrotina isolada sob `SupervisorJob`, garantindo que falhas ou frames malformados de um cliente jamais afetem conexões vizinhas ou o loop de aceitação.
* **Transporte Assíncrono Nativo (`ktor-network`)**: leitura e escrita suspensas sobre `ByteReadChannel` / `ByteWriteChannel` com enquadramento exato (`message_size` de 4 bytes), *pipelining* sequencial por socket e *graceful shutdown* determinístico sob `NonCancellable`.
* **Persistência Nativa `RecordBatch` v2 & Zero Re-serialização no `Fetch`**: segmentos `.log` gravados exatamente no layout binário do Kafka (`magic = 2`, cabeçalho de 61 bytes, registros em varint/varlong e checksum Castagnoli `CRC32C` via `java.util.zip.CRC32C`). No `Fetch`, os batches em disco são transmitidos byte-a-byte sem recodificação.
* **Paralelismo Real sem Contenção Global**:
  * **Leituras de metadados *lock-free*** via snapshots imutáveis publicados em `StateFlow<MetadataSnapshot>`.
  * **Escritas granulares por partição** protegidas por `kotlinx.coroutines.sync.Mutex` individual por `(TopicName, PartitionId)` e I/O confinado em `Dispatchers.IO`.
* **Programação Defensiva de Sistemas**: teto configurável `max.request.size` validado antes de alocar buffers de frame, validação pré-alocação de comprimentos em `COMPACT_ARRAY`/`COMPACT_BYTES` contra ataques de exaustão de memória (OOM/DoS) e normalização estrita de caminhos contra *path traversal*.

---

## 2. Arquitetura e Fluxo de Execução

```mermaid
flowchart LR
    Client["Clientes Kafka TCP<br/>(Producers / Consumers / Admin)"]
    subgraph BrokerRuntime["BrokerRuntime (CoroutineScope Raiz + SupervisorJob)"]
        TCP["KafkaServer<br/>ktor-network + ActorSelectorManager<br/>(1 Coroutine por Conexão)"]
        Router["RequestRouter (suspend)<br/>Header v1/v2 + Métricas RED"]
        subgraph Handlers["API Handlers (suspend)"]
            AV["ApiVersions (18)<br/>v0–v4"]
            CT["CreateTopics (19)<br/>v5–v7"]
            MD["Metadata (3)<br/>v9–v12"]
            DTP["DescribeTopicPartitions (75)<br/>v0"]
            PR["Produce (0)<br/>v9–v11"]
            FE["Fetch (1)<br/>v13–v16"]
        end
        Meta["ClusterMetadata<br/>StateFlow#lt;MetadataSnapshot#gt;<br/>(Leitura Lock-Free)"]
        Store["PartitionLogStore<br/>Mutex por (Topic, Partition)<br/>+ withContext(Dispatchers.IO)"]
        Obs["BrokerMetrics & MetricsReporter<br/>(RED por ApiKey + USE TCP/Disco)"]
    end
    Disk[("Segmentos Append-Only (.log)<br/>__cluster_metadata-0/<br/>#lt;topic#gt;-#lt;partition#gt;/00000000000000000000.log")]

    Client <==>|"Frames Big-Endian<br/>[message_size + payload]"| TCP
    TCP --> Router
    TCP -.->|"USE Metrics"| Obs
    Router --> AV & CT & MD & DTP & PR & FE
    Router -.->|"RED Metrics"| Obs
    CT -->|"Registra Tópico + UUID"| Meta
    MD & DTP & PR & FE -->|"Snapshot O(1)"| Meta
    Meta <==>|"TOPIC_RECORD &<br/>PARTITION_RECORD"| Store
    PR -->|"Append RecordBatch v2"| Store
    FE -->|"Positional FileChannel Read"| Store
    Store -.->|"Disk I/O Metrics"| Obs
    Store <==>|"CRC32C + fsync opcional"| Disk
```

---

## 3. APIs do Kafka Wire Protocol Suportadas

| API Key | Nome da API | Versões Suportadas | Request Header | Response Header | Destaques de Implementação | Status |
| :---: | :--- | :---: | :---: | :---: | :--- | :---: |
| `0` | **`Produce`** | `v9 – v11` | `v2` (flexível) | `v1` (flexível) | Multi-tópico/multi-partição, validação em 2 estágios, proteção de `__cluster_metadata`, atribuição sequencial de `base_offset` e validação `CRC32C`. | Completo |
| `1` | **`Fetch`** | `v13 – v16` | `v2` (flexível) | `v1` (flexível) | Resolução por `topic_id` (`UUID`, KIP-516), compatível com KIP-903 (`v15+`), orçamento `partition_max_bytes`/`max_bytes`, `UNKNOWN_TOPIC_ID (100)` e leitura byte-a-byte do `.log`. | Completo |
| `3` | **`Metadata`** | `v9 – v12` | `v2` (flexível) | `v1` (flexível) | Topologia do broker/controller, descoberta completa (`topics = null`) ou filtrada por nome/`UUID`. | Completo |
| `18` | **`ApiVersions`** | `v0 – v4` | `v1` (`v0–v2`) / `v2` (`v3–v4`) | `v0` (sempre) | Negociação KIP-511 com fallback `v0` (`UNSUPPORTED_VERSION = 35`) e registro automático das capacidades do `RequestRouter`. | Completo |
| `19` | **`CreateTopics`** | `v5 – v7` | `v2` (flexível) | `v1` (flexível) | Validação de nomes/partições, suporte a `validate_only` e atribuições manuais, geração de `UUID` e gravação atômica em `__cluster_metadata-0`. | Completo |
| `75` | **`DescribeTopicPartitions`** | `v0` | `v2` (flexível) | `v1` (flexível) | KIP-966: ordenação alfabética por `topic_name`, partições detalhadas e `UNKNOWN_TOPIC_OR_PARTITION (3)` com `UUID` zerado para tópicos ausentes. | Completo |

---

## 4. Estrutura de Pacotes e Responsabilidades

```text
.
├── .github/
│   ├── workflows/
│   │   ├── ci.yml                              # Pipeline de CI (Gradle check + Kover + Docker smoke test)
│   │   └── release.yml                         # Pipeline de CD (tags vX.Y.Z -> distTar/distZip + SHA256SUMS + GHCR + Release)
│   └── dependabot.yml                          # Atualizações semanais (Gradle, GitHub Actions e Docker)
├── Dockerfile                                  # Build multi-stage JDK 21 -> JRE 21 Alpine não-root (UID 10001)
├── build.gradle.kts                            # Build Gradle Kotlin DSL (JVM Toolchain 21, Application, Kover)
├── settings.gradle.kts                         # Definição do projeto raiz (koka-zero)
├── gradle/libs.versions.toml                   # Version Catalog centralizado (Kotlin 2.2.0, Coroutines 1.10.2, Ktor 3.1.3)
├── docs/adr/                                   # Architecture Decision Records (ADR-0001 a ADR-0007)
└── src/
    ├── main/
    │   ├── kotlin/br/com/ocartaxo/kokazero/
    │   │   ├── App.kt                          # BrokerRuntime (composition root), CLI/env bootstrap e graceful shutdown
    │   │   ├── config/
    │   │   │   └── BrokerConfig.kt             # Configuração imutável (Defaults < server.properties < Env < CLI)
    │   │   ├── protocol/
    │   │   │   ├── ApiKey.kt                   # Enum tipado das chaves do Kafka Wire Protocol
    │   │   │   ├── ErrorCode.kt                # Códigos de erro oficiais (NONE, CORRUPT_MESSAGE, UNKNOWN_TOPIC_ID, etc.)
    │   │   │   ├── ProtocolTypes.kt            # CorrelationId (value class), TaggedField e ProtocolDecodeException
    │   │   │   ├── BinaryReader.kt             # Leitor big-endian + varints/COMPACT_*/TAG_BUFFER com defesas anti-OOM
    │   │   │   ├── BinaryWriter.kt             # Escritor big-endian + framing exato writeSizePrefixed
    │   │   │   ├── Headers.kt                  # RequestHeader (v1/v2) e sealed interface ResponseHeader (V0/V1)
    │   │   │   └── Crc32c.kt                   # Checksum Castagnoli CRC32C nativo (JDK 21)
    │   │   ├── broker/
    │   │   │   ├── KafkaServer.kt              # Servidor TCP assíncrono (ktor-network + SupervisorJob)
    │   │   │   └── RequestRouter.kt            # Despachante suspend por ApiKey + instrumentação RED
    │   │   ├── api/
    │   │   │   ├── ApiHandler.kt               # Contratos ApiHandler, ApiResponse e ApiVersionRange
    │   │   │   ├── ApiVersionsApi.kt           # Handler ApiVersions (v0–v4)
    │   │   │   ├── CreateTopicsApi.kt          # Handler CreateTopics (v5–v7)
    │   │   │   ├── MetadataApi.kt              # Handler Metadata (v9–v12)
    │   │   │   ├── DescribeTopicPartitionsApi.kt # Handler DescribeTopicPartitions (v0)
    │   │   │   ├── ProduceApi.kt               # Handler Produce (v9–v11)
    │   │   │   └── FetchApi.kt                 # Handler Fetch (v13–v16)
    │   │   ├── metadata/
    │   │   │   ├── MetadataModels.kt           # TopicMetadata, PartitionMetadata, MetadataSnapshot e MetadataRecord
    │   │   │   ├── MetadataRecordCodec.kt      # Codec binário KRaft (TOPIC_RECORD = 2, PARTITION_RECORD = 3)
    │   │   │   └── ClusterMetadata.kt          # Replay/persistência em __cluster_metadata-0 + StateFlow lock-free
    │   │   ├── storage/
    │   │   │   ├── StorageTypes.kt             # TopicName, PartitionId, LogOffset, LogReadResult e TopicValidator
    │   │   │   ├── RecordBatchCodec.kt         # Codec nativo RecordBatch v2 (header de 61 bytes + records v2)
    │   │   │   └── PartitionLogStore.kt        # Motor append-only assíncrono com Mutex por partição e auditoria CRC32C
    │   │   └── observability/
    │   │       ├── BrokerMetrics.kt            # Contadores lock-free RED (por ApiKey) e USE (TCP/rede/disco)
    │   │       └── MetricsReporter.kt          # Reporter periódico em corrotina estruturada
    │   └── resources/logback.xml               # Configuração de logging estruturado SLF4J/Logback
    └── test/
        └── kotlin/br/com/ocartaxo/kokazero/    # 64 testes unitários, fixtures binárias e suítes TCP E2E com restart
```

---

## 5. Pré-requisitos, Build, Testes e Execução

### Pré-requisitos
* **JDK 21** instalado (o Gradle Wrapper `8.14` incluído no repositório configura automaticamente a `jvmToolchain(21)`).
* Linux, macOS ou Windows (nenhum serviço externo como ZooKeeper ou Docker é necessário).

### Compilar e Executar Todos os Testes
```bash
# Compila o código de produção/teste e executa toda a suíte JUnit 5 (64 testes)
./gradlew check

# Executar apenas os testes com saída detalhada no console
./gradlew test --console=plain

# Gerar distribuição executável (build/install/koka-zero/bin/koka-zero)
./gradlew installDist
```

### Executar o Broker Standalone
Com argumentos de linha de comando:
```bash
./gradlew run --args="--broker-id=0 --host=0.0.0.0 --port=9092 --log-dirs=/tmp/koka-zero-logs --flush-on-produce=true"
```

Ou fornecendo um arquivo `server.properties`:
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
./gradlew run --args="--config /caminho/para/server.properties"
```

---

## 6. Configuração (`server.properties`, Ambiente e CLI)

`BrokerConfig` aplica estritamente a ordem de precedência:
**`Defaults < server.properties < Variáveis de Ambiente < Flags CLI`**.

| Propriedade (`server.properties`) | Variável de Ambiente | Flag CLI | Default | Descrição |
| :--- | :--- | :--- | :---: | :--- |
| `broker.id` | `KAFKA_BROKER_ID` | `--broker-id` | `0` | Identificador inteiro não-negativo do broker. |
| `host.name` | `KAFKA_HOST` | `--host` | `0.0.0.0` | Endereço IP/interface de bind TCP. |
| `port` | `KAFKA_PORT` | `--port` | `9092` | Porta TCP (`0` seleciona porta efêmera automática). |
| `log.dirs` | `KAFKA_LOG_DIRS` | `--log-dirs` / `--log-dir` | `/tmp/koka-zero-logs` | Diretório base para segmentos `.log` e `__cluster_metadata-0`. |
| `max.request.size` | `KAFKA_MAX_REQUEST_SIZE` | `--max-request-size` | `1048576` (1 MiB) | Tamanho máximo permitido de frame TCP (`16 B .. 100 MiB`). |
| `flush.on.produce` | `KAFKA_FLUSH_ON_PRODUCE` | `--flush-on-produce` | `false` | Se `true`, executa `FileChannel.force(false)` (`fsync`) a cada `Produce`. |
| `metrics.report.interval.ms` | `KAFKA_METRICS_INTERVAL_MS` | `--metrics-interval-ms` | `60000` | Intervalo do log periódico de métricas RED/USE (`0` desabilita). |
| *(Caminho do arquivo)* | `KAFKA_CONFIG_FILE` | `--config` *(ou posicional)* | — | Arquivo `.properties` opcional carregado na inicialização. |

Overrides pontuais também podem ser passados via `--override chave=valor` (ex.: `--override max.request.size=2097152`).

---

## 7. Exemplo Prático Reproduzível Ponta a Ponta

### Opção 1 — Executar a Suíte Automatizada E2E Completa (com Restart do Broker)
O teste `BrokerEndToEndIntegrationTest` executa sobre sockets TCP reais todo o ciclo `ApiVersions (v4)` -> `CreateTopics (v7)` -> `Metadata (v12)` -> `DescribeTopicPartitions (v0)` -> `Produce (v11)` concorrente em 8 conexões -> `Fetch (v16)` -> **Shutdown & Restart do Broker** -> recuperação de `__cluster_metadata-0` e continuidade de offsets:

```bash
./gradlew test --tests "br.com.ocartaxo.kokazero.BrokerEndToEndIntegrationTest" --info
```

### Opção 2 — Interagir com Clientes Kafka Padrão (`kcat` / CLI Oficial Apache Kafka)
1. **Suba o KoKa Zero** no Terminal 1:
   ```bash
   ./gradlew run --args="--port=9092 --log-dirs=/tmp/koka-demo --flush-on-produce=true --metrics-interval-ms=15000"
   ```
2. **Crie um tópico, produza e consuma mensagens** no Terminal 2 (usando as ferramentas CLI do Apache Kafka 3.7+ ou equivalentes compatíveis com `Produce v9–v11` e `Fetch v13–v16`):
   ```bash
   # Criar tópico "eventos" com 2 partições (CreateTopics API)
   kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic eventos --partitions 2 --replication-factor 1

   # Inspecionar metadados e partições (Metadata / DescribeTopicPartitions API)
   kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --describe --topic eventos

   # Produzir eventos (Produce API)
   printf "pedido-1:criado\npedido-2:pago\npedido-3:enviado\n" | \
     kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic eventos \
       --property parse.key=true --property key.separator=:

   # Consumir desde o início (Fetch API)
   kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic eventos \
     --from-beginning --property print.key=true --max-messages 3
   ```
3. **Verifique os segmentos nativos persistidos em disco**:
   ```bash
   ls -lh /tmp/koka-demo/
   # __cluster_metadata-0/00000000000000000000.log
   # eventos-0/00000000000000000000.log
   # eventos-1/00000000000000000000.log
   ```
   Ao encerrar (`Ctrl+C`) e iniciar novamente o broker apontando para `--log-dirs=/tmp/koka-demo`, o tópico `eventos`, seu `UUID` e todas as mensagens permanecem íntegros e imediatamente disponíveis.

---

## 8. Observabilidade Assíncrona (RED & USE)

O pacote `br.com.ocartaxo.kokazero.observability` coleta telemetria em memória sem contenção usando `LongAdder` e `AtomicLong`:

* **Métricas RED por `ApiKey`** (`ApiRedSnapshot`):
  * **Rate / Volume**: `requests` totais despachados por chave de API (`PRODUCE`, `FETCH`, `METADATA`, `API_VERSIONS`, `CREATE_TOPICS`, `DESCRIBE_TOPIC_PARTITIONS`) + `unknownApiRequests`.
  * **Errors**: `errors` contabilizados tanto em falhas de versão/protocolo quanto quando o handler retorna códigos de erro Kafka (`error_code != 0`).
  * **Duration**: `avgLatencyMs` e `maxLatencyMs` calculados com `System.nanoTime()` monotônico.
* **Métricas USE de Recursos** (`UseMetricsSnapshot`):
  * **Utilization & Saturation**: `activeConnections`, `peakConnections`, `totalConnectionsAccepted`, `bytesRead`, `bytesWritten`, `storageBytesAppended` e `storageBytesRead`.
  * **Errors**: `protocolErrors` (frames fora dos limites `10..maxRequestBytes` ou payloads binários corrompidos).

`MetricsReporter` roda como corrotina filha dentro do `serverScope` de `KafkaServer`, emitindo periodicamente e no *graceful shutdown* linhas estruturadas como:

```text
BrokerMetrics[brokerId=0 | USE: activeConn=0, peakConn=8, accepted=10, netIn=2148B, netOut=1892B, diskWrite=1124B, diskRead=1460B, protoErr=0 | RED: PRODUCE(req=8,err=0,avgMs=0.42,maxMs=1.15), FETCH(req=1,err=0,avgMs=0.31,maxMs=0.31), METADATA(req=1,err=0,avgMs=0.18,maxMs=0.18), CREATE_TOPICS(req=1,err=0,avgMs=1.04,maxMs=1.04), unknownApiReq=0]
```

---

## 9. CI/CD, Releases e Execução via Docker

### Pipeline de CI/CD (GitHub Actions)
* **CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml))**: acionado em `push` para `main`, `pull_request` e `workflow_dispatch` com permissões mínimas (`contents: read`). Executa `./gradlew check koverXmlReport koverHtmlReport --no-daemon --stacktrace`, publica relatórios JUnit e Kover como artefatos e roda um *smoke test* real da imagem Docker (usuário não-root `10001:10001`, sonda TCP `ApiVersions v4` e *graceful shutdown* via `SIGTERM`).
* **CD / Release ([`.github/workflows/release.yml`](.github/workflows/release.yml))**: acionado por tags semânticas `v*.*.*` ou `workflow_dispatch`. Valida 100% da suíte com `./gradlew check`, empacota as distribuições `.tar.gz` e `.zip` + `SHA256SUMS`, publica a imagem multi-stage no **GHCR** (`vX.Y.Z`, `vX.Y` e `latest`) e cria automaticamente a **GitHub Release** com release notes geradas.
* **Dependabot ([`.github/dependabot.yml`](.github/dependabot.yml))**: verifica semanalmente atualizações de dependências Gradle, GitHub Actions e imagens base Docker.

### Gerando uma Nova Release
```bash
git tag v0.1.0
git push origin v0.1.0
# ou para enviar todas as tags locais:
# git push --tags
```

### Executando o Broker via Docker
Construindo localmente ou usando a imagem publicada no GHCR (`ghcr.io/ocartaxo/koka-zero`):

```bash
# Build local da imagem multi-stage (JRE 21 Alpine, usuário não-root)
docker build -t koka-zero:local .

# Executar com persistência em volume nomeado e porta 9092 exposta
docker run --rm -it \
  --name koka-zero \
  -p 9092:9092 \
  -v koka-zero-data:/var/lib/kafka/data \
  -e KAFKA_FLUSH_ON_PRODUCE=true \
  ghcr.io/ocartaxo/koka-zero:latest
```

Para iniciar passando um arquivo `server.properties` customizado ou flags de CLI (o `ENTRYPOINT` em forma *exec* repassa argumentos diretamente à JVM e preserva `SIGTERM`):

```bash
docker run --rm -it \
  -p 9092:9092 \
  -v koka-zero-data:/var/lib/kafka/data \
  -v "$(pwd)/server.properties:/etc/koka-zero/server.properties:ro" \
  ghcr.io/ocartaxo/koka-zero:latest \
  --config /etc/koka-zero/server.properties
```

---

## 10. Limitações Conhecidas e Próximos Passos Evolutivos

Por ser uma réplica standalone focada na essência arquitetural do broker, as seguintes capacidades foram deliberadamente deixadas fora do escopo atual e constituem os próximos passos naturais de evolução:

1. **Rotação de Segmentos e Índices Esparsos (`.index` / `.timeindex`)**: atualmente cada partição utiliza um segmento ativo único (`00000000000000000000.log`) com varredura sequencial de cabeçalhos de 61 bytes; adicionar rotação por tamanho (`segment.bytes`) e índice binário `offset -> posição física` reduzirá buscas em logs extensos para $O(\log N)$.
2. **Retenção Temporal/Espacial e *Log Compaction***: limpeza assíncrona de segmentos expirados (`retention.ms`) e compactação por chave mais recente.
3. **Long Polling Real em `Fetch` (`max_wait_ms` / `min_bytes`)**: atualmente `FetchApi` retorna imediatamente os batches disponíveis (ou vazio quando em dia com o `high_watermark`); notificar consumidores suspensos via `SharedFlow` quando novos batches chegarem reduzirá polling em tópicos ociosos.
4. **Coordenação de Consumer Groups (`FindCoordinator`, `JoinGroup`, `SyncGroup`, `OffsetCommit`, `OffsetFetch` / KIP-848)**: persistência de offsets de consumidores no tópico interno `__consumer_offsets`.
5. **Compressão de Batches (`gzip`, `snappy`, `lz4`, `zstd`) e Transações (`InitProducerId`, LSO, controle de isolamento `READ_COMMITTED`)**.
6. **Replicação Multi-Broker e Consenso Raft Completo (KRaft)**: eleição de líder, replicação ISR entre múltiplos nós e *snapshots* compactados de `__cluster_metadata`.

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
