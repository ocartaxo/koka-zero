# ADR-0015: Cache Global LRU de Descritores (`.log`), Group Commit *In-Flight* e Borda TCP Anti-Slowloris com FIFO Estrito

* **Status**: Aceito
* **Data**: 2026-12-27

## Contexto

Com a consolidação da recuperação $O(1)$ via `.sum`, auto-cura de *torn writes* e replicação multiplexada por líder na release `v0.2.0` ([ADR-0014](0014-resumos-de-segmento-recuperacao-resiliente-e-replicacao-agrupada.md)), três gargalos estruturais limitavam a escalabilidade vertical, o throughput sob durabilidade estrita e a resiliência da borda TCP de rede para a Etapa 2 (`v0.3.0`):

1. **Custo de `open`/`close` por Operação e Risco de Exaustão de Descritores (`EMFILE`)**:
   * `PartitionLogStore` abria e fechava um novo `FileChannel` a cada `append`, `readBatchesFromSegment`, `scanSegmentForTimestamp` e `LogCleaner`. Além de multiplicar syscalls `openat`/`close` no caminho quente, um pool ingênuo que mantivesse canais abertos por segmento/partição esgotaria rapidamente o limite de descritores do processo (`ulimit -n`) ao escalar para centenas de partições ou segmentos fechados.
2. **Serialização de `fsync` 1:1 sob Concorrência (`flush.on.produce = true`)**:
   * Com durabilidade síncrona habilitada, cada produtor concorrente na mesma partição executava sequencialmente `write` + `FileChannel.force(false)` sob `PartitionState.mutex`, limitando o throughput da partição à latência de um único `fdatasync` (~430–480 ops/s no host de referência) e elevando a latência p50 linearmente com o número de produtores (de `1,7 ms` em 1 produtor para `72,1 ms` com 32 produtores).
3. **Borda TCP Sem Orçamento de Conexões, Bytes em Voo ou Timeouts Anti-Slowloris**:
   * `KafkaServer` aceitava conexões ilimitadas, alocava `ByteArray(messageSize)` sem orçamento global compartilhado e aguardava indefinidamente por bytes parciais de cabeçalho ou payload, permitindo ataques Slowloris (prefixo parcial ou *drip-feed* de 1 byte por vez) e exaustão de memória/sockets sem telemetria dedicada.

> **Nota de Baseline**: Como o repositório iniciou a Etapa 2 na tag/commit `v0.2.0` (`54c3c6a`, sem tag ou artefato prévio de `v0.2.1` nem task `./gradlew benchmark` anterior), o baseline comparativo pré-Etapa 2 foi medido diretamente neste mesmo host contra o motor de armazenamento de `v0.2.0` (`flush.mode = immediate` / `none`) utilizando a suíte `./gradlew benchmark`, `strace -f -c` e **JDK 21 Flight Recorder (JFR)**.

## Decisão

Implementamos três evoluções coordenadas em `storage`, `config`, `observability` e `broker` para a release `v0.3.0`:

### 1. `SegmentChannelCache`: Cache LRU Global de FDs (`.log`) com *Reference Pinning* e Fechamento Diferido (T2.1)
* Criamos [`SegmentChannelCache`](../../src/main/kotlin/br/com/ocartaxo/kokazero/storage/SegmentChannelCache.kt) com orçamento global único configurado por `log.max.open.files` (default `256`, CLI `--log-max-open-files`, env `KAFKA_LOG_MAX_OPEN_FILES`).
* **Escopo estrito de descritores**: gerencia exclusivamente arquivos `.log` (segmentos fechados e segmentos ativos ociosos). Os índices esparsos `.index` e `.timeindex` já residem integralmente em memória (`OffsetIndex`/`TimeIndex`) e não mantêm FDs persistentes abertos no cache.
* **Invariante `openCount + openingCount <= maxOpenFiles`**:
  * Todo acesso retorna um `ChannelLease` com contagem de referências (`refCount`) e fechamento idempotente (`use { ... }`).
  * Todas as chamadas bloqueantes `FileChannel.open` e `FileChannel.close` ocorrem **fora** de `synchronized(lock)`. Canais graváveis são abertos com `CREATE, READ, WRITE` (sem `APPEND`) e escritos posicionalmente.
  * Evicções LRU e chamadas `invalidate(path)` (acionadas por `LogCleaner`, `compactClosedSegments`, `truncateFromOffset` e auto-cura de *torn writes*) removem a entrada do mapa LRU e marcam `retired = true`; se `refCount > 0`, o `FileChannel.close()` é **diferido** até o último leitor/escritor liberar seu `ChannelLease` (`refCount == 0`), eliminando `ClosedChannelException` sob concorrência.
  * `PartitionLogStore` implementa `AutoCloseable`, expondo `close()` ligado ao `BrokerRuntime.shutdown()`.

### 2. Group Commit *In-Flight* com *Gathering Write* (`writev`) e Invariante Estrito de `LEO`/`SharedFlow` (T2.2)
* Introduzimos `flush.mode = none | group | immediate` (default `none`, CLI `--flush-mode`, env `KAFKA_FLUSH_MODE`) preservando **retrocompatibilidade bidirecional** com `flush.on.produce` segundo a precedência `Defaults < server.properties < Env < CLI`, além de `flush.group.max.batches` (default `256`) e `flush.group.linger.ms` (default `0`).
* Em `PartitionLogStore.appendGuarded` (cobrindo tanto `append` local quanto `appendReplicatedBatches` e `TransactionCoordinator`):
  * Quando ocioso (`!leaderRunning`) e `flush.group.linger.ms == 0`, a primeira corrotina assume a liderança imediatamente sem `delay` ou `yield`, preservando a latência single-producer.
  * Enquanto o líder atual executa I/O + `force(false)`, produtores concorrentes enfileiram `PendingAppendRequest` em `PartitionState.pendingAppends` e suspendem em `CompletableDeferred`; ao término do grupo, o líder passa o bastão (`handOffOrReleaseLeaderLocked`) sob `NonCancellable` para o próximo lote de até `flush.group.max.batches` requisições.
  * Requisições aceitas (isolando rejeições individuais e respeitando ordenação sequencial para um mesmo `producerId >= 0` em subgrupos consecutivos) têm seus `ByteBuffer`s gravados via **gathering write** `FileChannel.write(Array<ByteBuffer>)` (`writev` no Linux) seguido de **um único `FileChannel.force(false)`** por segmento do grupo, contabilizado em `BrokerMetrics.storageFlushes` / `storageFlushedBatches`.
  * **Invariante de Visibilidade Pós-Durabilidade**: `LogSegment.sizeBytes`, `OffsetIndex`/`TimeIndex` em memória, `state.segments`, `afterWrite` (sequências idempotentes), `recoveredNextOffset` (`LEO`) e `appendNotifications` (`SharedFlow`) **só avançam após `force(false)` retornar com sucesso**.

### 3. Borda TCP Anti-Slowloris Preservando FIFO Estrito por Conexão (T2.3)
* Endurecemos [`KafkaServer`](../../src/main/kotlin/br/com/ocartaxo/kokazero/broker/KafkaServer.kt) mantendo o loop sequencial estrito por conexão (`read frame -> router.route -> write -> flush`), requisito essencial para produtores Kafka com `enable.idempotence = true` e `max.in.flight.requests.per.connection = 5` não receberem `OUT_OF_ORDER_SEQUENCE_NUMBER`.
* Adicionamos quatro controles e métricas lock-free dedicadas em [`BrokerMetrics`](../../src/main/kotlin/br/com/ocartaxo/kokazero/observability/BrokerMetrics.kt):
  * `max.connections` (default `1024`): `Semaphore` no accept loop com rejeição imediata de socket excedente e contador `rejectedConnections`.
  * `queued.max.request.bytes` (default `67108864` / 64 MiB): `RequestByteBudget` FIFO justo e *cancellation-safe* adquirido após validação do tamanho do frame e liberado em `finally` imediatamente após escrita/erro/timeout.
  * `connections.max.idle.ms` (default `600000` / 10 min): timeout entre frames completos via `withTimeoutOrNull`, contabilizado em `idleConnectionClosures`.
  * `request.frame.timeout.ms` (default `30000` / 30 s): orçamento de tempo **não-reiniciável por byte** cobrindo leitura de cabeçalho + payload completo contra ataques Slowloris parciais ou *drip-feed*, encerrando o socket imediatamente (`input.cancel`, `output.cancel`, `clientSocket.close()`) e incrementando `slowlorisTimeouts`.

## Evidências Quantitativas Reais (Host Linux, JDK 21.0.6)

### T2.1 — Teste de Stress com 400 Partições Concorrentes (`log.max.open.files = 64`)
Executado via `PartitionLogStoreFdStressTest` com rotação forçada (`segmentBytes = 256`), escritas, leituras concorrentes e `LogCleaner.runOnce()`:

| Métrica Observada | Valor Medido | Limite / Esperado |
| :--- | :---: | :---: |
| Partições concorrentes / Orçamento `log.max.open.files` | `400` / `64` | `<= 64` no cache |
| `SegmentChannelCache.peakOpenChannelCount()` / `openChannelCount()` pós-stress | `64` / `36` | `<= 64` |
| Hits / Misses / Evictions LRU | `2.864` / `3.536` / `3.472` | Evicção ativa |
| FDs abertos sob `logDir` (`/proc/self/fd`): pico / pós-stress / pós-`close()` | `96` / `36` / `0` | `0` após `close()` |
| `/proc/self/fd` total do processo: baseline → pico → pós-stress → pós-`close()` | `78 → 184 → 114 → 78` | Retorno ao baseline |
| `UnixOperatingSystemMXBean.openFileDescriptorCount`: baseline → pico → pós-`close()` | `76 → 180 → 76` | Retorno ao baseline |
| FDs `.index`/`.timeindex` abertos / `ClosedChannelException` | `0` / `0` | `0` / `0` |

### T2.2 — Benchmark `./gradlew benchmark`, `strace -f -c` e JFR (`v0.2.0 immediate` vs `v0.3.0 group`, `linger = 0`)

#### Latência e Throughput (`payloadBytes = 1024`, `singleOps = 300`, `concurrentOps = 640`)
| Cenário | Modo | `ops/s` | `p50 (µs)` | `p95 (µs)` | `p99 (µs)` | `flushes` | `fsync/op` | Delta vs `immediate` |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `single-producer` | `none` | `4.114,1` | `224,8` | `402,5` | `510,8` | `0` | `0,000` | — |
| `single-producer` | `immediate` (`v0.2.0`) | `432,1` | `1.711,7` | `4.630,2` | `5.215,5` | `300` | `1,000` | Baseline |
| `single-producer` | `group` (`linger=0`) | `610,7` | `1.573,3` | `2.267,9` | `2.479,0` | `300` | `1,000` | **p50 `-8,1%`** (meta `<= +5%`) |
| `concurrent-p16` | `immediate` (`v0.2.0`) | `476,6` | `33.380,4` | `36.243,6` | `36.902,6` | `640` | `1,000` | Baseline |
| `concurrent-p16` | `group` (`linger=0`) | `6.910,2` | `1.748,8` | `3.446,8` | `4.467,4` | `52` | `0,081` | **`14,5x` ops/s**, **`12,3x` menos fsync** |
| `concurrent-p32` | `immediate` (`v0.2.0`) | `439,2` | `72.149,0` | `78.557,9` | `79.446,0` | `640` | `1,000` | Baseline |
| `concurrent-p32` | `group` (`linger=0`) | `13.758,9` | `1.951,9` | `3.709,5` | `4.066,9` | `24` | `0,038` | **`31,3x` ops/s**, **`26,7x` menos fsync** |

#### Syscalls (`strace -f -c -e trace=fdatasync,fsync,writev,pwrite64,write`, `concurrent-p32`, 640 ops + 64 warmup)
| Métrica de Syscall | Baseline `immediate` (`v0.2.0`) | `group` (`v0.3.0`, `linger=0`) | Variação |
| :--- | :---: | :---: | :---: |
| `fdatasync` | `1.057` | `90` (`23` nos 640 ops concorrentes) | **-91,5% (`11,7x` menos)** |
| `writev` (gathering write) | `0` | `87` | Ativo em `group` |
| `pwrite64` / `write` | `704` / `362` | `0` / `88` | Coalescência em `writev` |
| Total de syscalls rastreadas | `2.123` | `265` | **-87,5% (`8,0x` menos)** |
| Throughput sob `strace` | `399,9 ops/s` (`p50=78,2 ms`) | `4.580,1 ops/s` (`p50=5,6 ms`) | **`11,5x` ops/s** |

#### JFR (`-XX:StartFlightRecording=...,settings=profile`, `mode=all`, `single=300`, `p16=640`, `p32=640`)
| Métrica JFR | Baseline `immediate` (`v0.2.0`) | `group` (`v0.3.0`, `linger=0`) |
| :--- | :---: | :---: |
| Duração total da gravação | `6 s` | `2 s` |
| `jdk.ObjectAllocationSample` | `84` | `52` (**-38,1%**) |
| `jdk.ExecuteVMOperation` / `jdk.SafepointBegin` | `14` / `10` | `6` / `5` |
| `jdk.GarbageCollection` (pausas GC) | `0` | `0` |

### T2.3 — Cliente Oficial `kafka-clients:3.9.0` (10k Idempotente) e Ataques Slowloris
* **`OfficialKafkaProducerIntegrationTest`**: `KafkaProducer` oficial (`enable.idempotence = true`, `max.in.flight.requests.per.connection = 5`, `acks = all`, `batch.size = 1024`, `linger.ms = 0`) enviou **10.000 mensagens** para partição única em **`695 ms`** (`261` requisições `Produce`, `266` flushes em `flush.mode=group`, `LEO = 10000`, **`0` erros `OUT_OF_ORDER_SEQUENCE_NUMBER`**).
* **`KafkaServerHardeningTest`**: prefixo parcial + ataque *drip-feed* Slowloris encerrados imediatamente em `~150 ms` (`slowlorisTimeouts = 2`, `idleClosures = 0`, `inFlightBytes = 0`); conexão ociosa encerrada em `~150 ms` (`idleClosures = 1`, `slowlorisTimeouts = 0`); `max.connections = 2` rejeitou conexões excedentes e recuperou slots após desconexão; `queued.max.request.bytes = 2048` enfileirou cliente saudável e o atendeu imediatamente após expiração do atacante Slowloris.

## Alternativas Consideradas

* **Manter `FileChannel` aberto por partição sem limite global**: descartado porque 400+ partições ou múltiplos segmentos fechados por partição esgotariam `RLIMIT_NOFILE` em contêineres.
* **Linger fixo (`delay(lingerMs > 0)`) mesmo com 1 produtor ativo**: descartado porque degradaria a latência `p50` de single-producer além da tolerância de `+5%`. A coalescência orientada a *in-flight* (`linger = 0` por padrão) acoplada ao throughput do disco só agrupa quando há fila ativa.
* **Despachar múltiplos frames pipelined em corrotinas paralelas por conexão TCP**: descartado porque violaria a ordem FIFO de execução de `Produce`, causando `OUT_OF_ORDER_SEQUENCE_NUMBER` em produtores idempotentes com `max.in.flight.requests.per.connection = 5`.

## Consequências

### Positivas
* Uso previsível e estritamente limitado de descritores de arquivo independentemente da quantidade de partições ou segmentos históricos.
* Ganho de `14,5x` (16 produtores) a `31,3x` (32 produtores) em throughput durável com redução de até `97,3%` na latência `p50` concorrente e sem penalidade no caminho single-producer (`-8,1%` p50).
* Proteção determinística contra ataques Slowloris, conexões ociosas e sobrecarga de memória TCP mantendo compatibilidade integral com `kafka-clients` oficial em modo idempotente pipelined.

### Negativas / Trade-offs
* **Contenção sob orçamento saturado (`log.max.open.files` menor que concorrência ativa de corrotinas)**: quando todas as `maxOpenFiles` entradas estão simultaneamente pinadas (`refCount > 0`), novas aberturas suspendem cooperativamente até um `ChannelLease` ser liberado; o default `256` acomoda confortavelmente cargas típicas enquanto protege contra `EMFILE`.
* **Dependência de `kafka-clients:3.9.0` restrita a `testImplementation`**: `org.apache.kafka:kafka-clients` (com exclusão de `org.lz4:lz4-java` legado para preservar `at.yawk.lz4:lz4-java:1.16.0`) existe apenas em testes caixa-preta e não integra os artefatos distribuídos (`installDist`, `distTar`, `distZip`, Docker ou bundle `jlink`).
