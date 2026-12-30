# ADR-0017: Isolamento de I/O em Lanes (`IoLanes`), Cache de Cauda (`HotBatchCache`), Circuit Breaker de Disco e Tiered Storage (`.s3`)

* **Status**: Aceito
* **Data**: 2026-12-30

## Contexto

Com o `SegmentChannelCache` global LRU, o *Group Commit* *in-flight* e a borda TCP anti-Slowloris consolidados na `v0.3.0` ([ADR-0015](0015-cache-global-fds-group-commit-e-borda-tcp-resiliente.md)), e a resiliência KRaft + EOS multi-broker entregue na `v0.4.0` ([ADR-0016](0016-resiliencia-kraft-coordenacao-distribuida-eos-e-chaos-testing.md)), o motor de armazenamento ainda apresentava quatro vulnerabilidades operacionais sob carga mista ou pressão de disco (Etapa 4 / `v0.5.0`):

1. **Contenção de Disco e Poluição de Dispatcher por Leituras Históricas e Compactação**:
   * Todas as operações bloqueantes de disco (`append`, `read` na cauda, `read` de segmentos antigos, `findOffsetByTimestamp` e `LogCleaner`) competiam pelo mesmo `Dispatchers.IO` sem limites separados. Um surto de consumidores fazendo *replay* histórico ou uma passada pesada de compactação podia saturar descritores e degradar a latência $p99$ de `Produce` e `Fetch` na cauda.
2. **Leituras Repetidas na Cauda Indo ao `FileChannel.read`**:
   * Consumidores *real-time* e *followers* `ISR` lendo logo após o `append` ainda percorriam `SegmentChannelCache` e `FileChannel.read`, mesmo para batches recém-gravados e ainda quentes em memória.
3. **Ausência de Proteção Preventiva Contra Disco Cheio**:
   * Sem monitoramento contínuo de capacidade (`Files.getFileStore`), um volume em `>= 90%` continuava aceitando `Produce` de tópicos de usuário até falhar com `IOException` não tratada ou impedir gravações críticas de `__cluster_metadata-0`, `__consumer_offsets`, `__transaction_state` e `LogCleaner`.
4. **Retenção Exclusivamente Local de Segmentos Fechados**:
   * Segmentos fechados e imutáveis permaneciam indefinidamente no disco local até serem descartados por `retention.ms`/`retention.bytes`, sem mecanismo de *offloading* sem recompressão e hidratação sob demanda (*Tiered Storage* estilo KIP-405).

## Decisão

Implementamos três entregas incrementais (T4.1, T4.2 e T4.3) preservando 100% *Coroutines-First*, compatibilidade com `jlink` (`java.base` apenas, zero novas dependências externas), fidelidade binária `RecordBatch` v2 e hierarquia acíclica sem permissões aninhadas:

### 1. Isolamento Cooperativo de Disco via [`IoLanes`](../../src/main/kotlin/br/com/ocartaxo/kokazero/storage/IoLanes.kt) (T4.1)
* **Três Lanes Isoladas**:
  * **Write Lane** (`writeDispatcher = baseIoDispatcher.limitedParallelism(writeParallelism)`, default `max(2, cpus)`): gravações `append`, truncamentos, snapshots de `quorum-state.bin` em [`RaftStorage`](../../src/main/kotlin/br/com/ocartaxo/kokazero/raft/RaftStorage.kt) e fase atômica de troca `.cleaned` do `LogCleaner`.
  * **Tail Read Lane** (`tailReadDispatcher` + `tailReadSemaphore`, default `max(4, cpus * 2)`): leituras no segmento ativo local (`startSegmentIdx == segments.lastIndex && remoteMarker == null`) e leitura de `quorum-state.bin`.
  * **Historical Read Lane** (`historicalReadDispatcher` + `historicalReadSemaphore`, default `max(1, cpus / 4)`): leituras em segmentos fechados ou hidratados, `findOffsetByTimestamp`, Fase 2 (`stageCompactionPlansOnDisk`) do `LogCleaner` e upload/hidratação de `RemoteSegmentTierStore`.
* **Invariante de Zero Permissões Aninhadas**: cada `with*Lane` adquire no máximo um único `Semaphore`. No `LogCleaner.compactClosedSegments`, a Fase 2 libera sua permissão da *Historical Lane* antes da Fase 3 entrar na *Write Lane*.
* **Throttling Cooperativo (`historical.io.max.mbps`)**: [`CooperativeBandwidthLimiter`](../../src/main/kotlin/br/com/ocartaxo/kokazero/storage/IoLanes.kt) implementa um *token bucket* com janela de *burst* limitada (`16 KiB .. 1 MiB`), calculando `waitMs` sob `synchronized(lock)` e suspendendo via `delay(waitMs)` **fora** do lock, compartilhado entre leituras históricas, `LogCleaner` e *tiering*.

### 2. [`HotBatchCache`](../../src/main/kotlin/br/com/ocartaxo/kokazero/storage/HotBatchCache.kt) Limitado por Bytes e Invalidado via Seqlock (T4.2)
* **Orçamento Estrito em Bytes (`log.batch.cache.bytes`, default `32 MiB`)**:
  * Cache LRU (`LinkedHashMap(..., accessOrder = true)`) indexado por `(TopicPartition, structureGeneration, baseOffset)` com índice secundário `TreeMap<Long, CacheKey>` para busca sequencial rápida.
  * Batches maiores que `maxBytes` são ignorados sem evictar entradas válidas; inserções evictam entradas mais antigas até `usedBytes + copySize <= maxBytes` (e `log.batch.cache.bytes = 0` desabilita o cache).
* **População Pós-`force(false)` e Leitura Zero-`FileChannel`**:
  * Tanto `appendGuarded` quanto o *Group Commit* (`executeCoalescedGroupLocked`) em [`PartitionLogStore`](../../src/main/kotlin/br/com/ocartaxo/kokazero/storage/PartitionLogStore.kt) só inserem batches no `HotBatchCache` após a persistência e `force(false)`.
  * Leituras sequenciais (`readSequential`) verificam cobertura contígua até `maxOffsetExclusive` ou `maxBytes` (qualquer lacuna cai de forma transparente para o disco) e validam o `structureGeneration` (*seqlock*) antes e depois da consulta, servindo consumidores na cauda e *followers* `ISR` sem recompressão e com `diskBatchReadsCount() == 0`.
* **Invalidação Instantânea**: qualquer mutação estrutural (`truncateFromOffset`, `replacePartitionBatchesLocked`, `deleteTimeExpiredClosedSegments`, `deleteSizeExceededClosedSegments`, `compactClosedSegments` e `offloadClosedSegment`) invoca `hotBatchCache.invalidatePartition(tp)` além de incrementar `structureGeneration`.

### 3. [`DiskSpaceMonitor`](../../src/main/kotlin/br/com/ocartaxo/kokazero/storage/DiskSpaceMonitor.kt) e [`RemoteSegmentTierStore`](../../src/main/kotlin/br/com/ocartaxo/kokazero/storage/RemoteSegmentTierStore.kt) (`.s3`) (T4.3)
* **Circuit Breaker Preventivo de Disco (`disk.circuit.breaker.pct`, default `90.0`)**:
  * `DiskSpaceMonitor` consulta `Files.getFileStore` (ou `DiskUsageProvider` injetável em testes) em corrotina periódica e publica `StateFlow<DiskSpaceStatus>` *lock-free*.
  * [`ProduceApi`](../../src/main/kotlin/br/com/ocartaxo/kokazero/api/ProduceApi.kt) rejeita apenas tópicos de usuário com [`ErrorCode.KAFKA_STORAGE_ERROR (56)`](../../src/main/kotlin/br/com/ocartaxo/kokazero/protocol/ErrorCode.kt) quando `tripped == true`, preservando tópicos internos (`__cluster_metadata`, `__consumer_offsets`, `__transaction_state`), `GroupCoordinator`, `TransactionCoordinator`, `ReplicaManager`, `FetchApi` e `LogCleaner`.
* **Tiered Storage (`RemoteSegmentTierStore`, `LocalRemoteSegmentTierStore` e Marcador `.s3`)**:
  * [`RemoteSegmentMarkerStore`](../../src/main/kotlin/br/com/ocartaxo/kokazero/storage/RemoteSegmentTierStore.kt) grava atomicamente `<20-digit-baseOffset>.s3` (`magic = "KZS3"`, `CRC32C` do cabeçalho e `payloadCrc32c` do `.log` completo) após `uploadSegment` sem recompressão.
  * No boot frio (`recoverPartitionSegments`), segmentos com `.s3` sem `.log` são recuperados a partir de `.s3` + `.sum`/`.index`/`.timeindex` com **zero downloads remotos**.
  * Leituras históricas, `findOffsetByTimestamp` e compactação acionam `ensureSegmentHydratedInHistoricalLane` dentro da *Historical Lane* com *single-flight* (`ConcurrentHashMap<Path, CompletableDeferred<Unit>>`), validação estrita de tamanho e `CRC32C` (`CorruptRemoteSegmentException` / `RemoteSegmentUnavailableException`) e *throttling* cooperativo.
  * [`LogCleaner`](../../src/main/kotlin/br/com/ocartaxo/kokazero/storage/LogCleaner.kt) suporta *offloading* automático por idade (`remote.storage.min.age.ms`) ou imediato quando o *circuit breaker* de disco está acionado, além de remover `.s3` e objetos remotos ao expirar por retenção.

## Evidências Verificadas

Executado com `./gradlew check installDist distTar distZip --no-daemon` (**141 testes em 44 suítes**, `0` falhas, `0` skips):

* [`IoLanesTest`](../../src/test/kotlin/br/com/ocartaxo/kokazero/storage/IoLanesTest.kt) (3 testes): saturação da *Historical Lane* sem bloquear *Write/Tail Read Lanes*, *throttling* cooperativo determinístico com cancelamento limpo, e roteamento de `PartitionLogStore` + `LogCleaner`.
* [`HotBatchCacheTest`](../../src/test/kotlin/br/com/ocartaxo/kokazero/storage/HotBatchCacheTest.kt) (3 testes): limite estrito por bytes, ordem LRU com promoção em hit, skip de batches maiores que o orçamento, leitura na cauda (incluindo `LZ4`) com `diskBatchReadsCount() == 0`, fallback em lacunas e invalidação instantânea via `truncateFromOffset`.
* [`DiskCircuitBreakerAndTieringTest`](../../src/test/kotlin/br/com/ocartaxo/kokazero/storage/DiskCircuitBreakerAndTieringTest.kt) (3 testes): disparo/recuperação do `DiskSpaceMonitor` retornando `KAFKA_STORAGE_ERROR (56)` apenas para tópicos de usuário enquanto `Fetch` e `GroupCoordinator` (`__consumer_offsets`) continuam operando; ciclo completo de offload `.s3`, boot frio com `downloadCount() == 0`, hidratação *single-flight* com `GZIP` sem recompressão, rejeição por `CRC32C` em `.s3` ou objeto remoto adulterado, limpeza em retenção e auto-offload no `LogCleaner`.
* [`BrokerConfigTest`](../../src/test/kotlin/br/com/ocartaxo/kokazero/config/BrokerConfigTest.kt) e [`BrokerMetricsTest`](../../src/test/kotlin/br/com/ocartaxo/kokazero/observability/BrokerMetricsTest.kt): cobertura completa das 5 novas propriedades (`Defaults < properties < Env < CLI`) e dos 14 novos contadores USE em `UseMetricsSnapshot`.

## Alternativas Consideradas

* **Usar `Dispatchers.IO` único sem `IoLanes` nem `Semaphore` dedicado**: descartado porque leituras históricas em rajada ou compactação pesada competiriam pelos mesmos descritores e threads de I/O que `append` e *tail reads*.
* **Armazenar batches descomprimidos no `HotBatchCache`**: descartado por multiplicar o uso de memória e quebrar a invariante de *zero re-compression* nos retornos de `Fetch`.
* **Usar SDKs pesados de nuvem (AWS SDK S3) nesta etapa**: descartado para manter a imagem `jlink` enxuta (`java.base` apenas) e zero dependências externas; o contrato `RemoteSegmentTierStore` já isola a fronteira para conectores S3/GCS futuros.

## Consequências

### Positivas
* Latência de escrita e consumo na cauda protegida contra rajadas de leitura histórica e compactação.
* Redução de syscalls `FileChannel.read` para consumidores acompanhando a cauda e *followers* `ISR`, com limite rígido de RAM.
* Proteção preventiva contra exaustão de disco sem comprometer o plano de controle KRaft/coordenadores e base pronta para *Tiered Storage*.

### Negativas / Trade-offs
* **Memória adicional dedicada ao `HotBatchCache`**: consome até `32 MiB` por padrão quando aquecido, configurável via `log.batch.cache.bytes=0` em ambientes com pouca RAM.
* **Latência na primeira leitura de segmento offloaded**: leituras históricas em segmentos com `.s3` pagam o custo da hidratação inicial (limitada por `historical.io.max.mbps`) antes de ficarem disponíveis localmente.
