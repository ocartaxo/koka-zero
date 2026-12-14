# ADR-0012: Compressão de Batches (`gzip`, `snappy`, `lz4`, `zstd`), Produtores Idempotentes e Transações (`READ_COMMITTED`)

* **Status**: Aceito
* **Data**: 2026-12-14

## Contexto

Em pipelines de dados críticos, dois pilares adicionais do protocolo Apache Kafka tornam-se indispensáveis:

1. **Compressão nativa de `RecordBatch` v2**: produtores comprimem o array de registros de cada batch usando `gzip`, `snappy`, `lz4` ou `zstd` (`attributes & 0x07`). O broker precisa validar a integridade estrutural dos registros comprimidos no `Produce` e conseguir inspecionar chaves durante o *Log Compaction*, **sem** incorrer em recompressão no caminho quente nem ficar vulnerável a ataques de exaustão de memória (*zip / decompression bombs*).
2. **Semântica *Exactly-Once* (Idempotência e Transações ACID multi-partição)**:
   * Produtores idempotentes exigem alocação monotônica de `(producer_id, producer_epoch)` (`InitProducerId`), rejeição de épocas obsoletas (`INVALID_PRODUCER_EPOCH = 47`), deduplicação de retransmissões (`base_sequence`) e detecção de lacunas (`OUT_OF_ORDER_SEQUENCE_NUMBER = 45`).
   * Produtores transacionais agrupam escritas em múltiplas partições (`AddPartitionsToTxn`) e concluem atomicamente via `EndTxn` (`COMMIT` ou `ABORT`), exigindo gravação de *control batches* (`attributes & 0x20`), retenção do **`LastStableOffset` (`LSO`)** enquanto houver transações abertas e exposição de `aborted_transactions` para consumidores em isolamento **`READ_COMMITTED` (`isolation_level = 1`)**.

## Decisão

Dividimos a solução em dois módulos coesos e ortogonais: `br.com.ocartaxo.kokazero.storage.compression` e `br.com.ocartaxo.kokazero.transaction`:

1. **Abstração encapsulada `BatchCompressor` com descompressão limitada (*anti-bomb*) e *Zero Re-compression***:
   * `CompressionType` (`NONE = 0`, `GZIP = 1`, `SNAPPY = 2`, `LZ4 = 3`, `ZSTD = 4`) e `sealed interface BatchCompressor` encapsulam `java.util.zip.GZIP*`, `snappy-java` (suportando tanto *Xerial framing* usado pelo cliente Java oficial quanto *raw Snappy*), `lz4-java` (`LZ4Frame*`) e `zstd-jni`.
   * `decompressBounded(..., maxUncompressedBytes)` descomprime em streaming por blocos de `8 KiB` e aborta imediatamente com `DecompressionLimitExceededException` (`CORRUPT_MESSAGE = 2`) no instante em que o volume descomprimido ultrapassa o teto seguro (`max(16 MiB, max.request.size * 8)` até `100 MiB`), impedindo *OOM* antes da alocação completa.
   * No `Produce`, `RecordBatchCodec.prepareBatchesForAppend` verifica o `CRC32C` sobre os bytes comprimidos originais, valida a contagem e estrutura dos registros via `decompressBounded`, atualiza apenas `baseOffset` nos bytes `[0..7]` (fora da região coberta pelo `CRC32C`) e **grava os bytes comprimidos originais intactos no `.log`**. No `Fetch`, os consumidores recebem o batch comprimido diretamente do disco com **zero recompressão e zero resserialização**.
2. **Coordenação Transacional e Idempotente Durável (`TransactionCoordinator` + `__transaction_state`)**:
   * Implementamos os handlers `InitProducerId` (`ApiKey 22`, `v2–v4`), `AddPartitionsToTxn` (`ApiKey 24`, `v3–v4`, formatos single-txn `v3` e batched `v4`) e `EndTxn` (`ApiKey 26`, `v3–v4`), além de roteamento `CoordinatorType.TRANSACTION (1)` em `FindCoordinator`.
   * Todo estado transacional (`Empty`, `Ongoing`, `PrepareCommit`, `PrepareAbort`, `CompleteCommit`, `CompleteAbort`, `Dead`) e blocos pré-alocados de `ProducerId` são persistidos no tópico interno compactado `__transaction_state` (`transaction.state.log.num.partitions`, default `8`) via `TransactionStateCodec`, garantindo monotonicidade estrita de `producer_id` e `producer_epoch` após reinícios (incluindo *epoch bump* para fencing de instâncias zumbis do mesmo `transactional_id`).
3. **Janela deslizante de 5 batches por `(ProducerId, Partição)` sob o `Mutex` da partição**:
   * `PartitionLogStore.appendGuarded` executa os ganchos `beforeWrite` e `afterWrite` atomicamente sob o `PartitionState.mutex`.
   * Para cada `(ProducerId, TopicPartition)`, o broker mantém os últimos `5` batches confirmados: retransmissões idênticas retornam o `baseOffset` original sem duplicar dados no `.log` (`PreAppendDecision.Deduplicated`), enquanto sequências fora de ordem ou épocas antigas são rejeitadas antes de tocar o disco.
4. **Cálculo *lock-free* de `LSO` e índice `aborted_transactions` para `Fetch` (`READ_COMMITTED`)**:
   * Cada partição rastreia as transações abertas ordenadas pelo seu `firstOffset` na partição; o **`LSO`** é publicado como snapshot volátil igual ao menor `firstOffset` aberto (ou `highWatermark` quando não há transações em andamento).
   * Ao processar `EndTxn`, o coordenador grava `PREPARE_COMMIT`/`PREPARE_ABORT` em `__transaction_state`, anexa um **Control RecordBatch** (`isTransactional = true`, `isControlBatch = true`, chave de 4 bytes `[version=0, type=0(ABORT)|1(COMMIT)]`) em cada partição participante, atualiza o índice imutável de intervalos abortados `(producerId, firstOffset, lastOffset)` caso `ABORT`, recalcula o `LSO` (notificando consumidores suspensos via `SharedFlow`) e grava `COMPLETE_COMMIT`/`COMPLETE_ABORT`.
   * Em `FetchApi`, leitores `READ_UNCOMMITTED (0)` leem até o `highWatermark`, enquanto leitores `READ_COMMITTED (1)` têm o teto de leitura limitado ao `min(highWatermark, LSO)` e recebem a lista exata `aborted_transactions` intersectando a janela retornada.

## Alternativas Consideradas

* **Descomprimir no `Produce` e armazenar registros sempre descomprimidos em disco**: descartado porque multiplicaria o consumo de disco/I/O, invalidaria o `CRC32C` original calculado pelo produtor e obrigaria o broker a recomprimir no `Fetch`.
* **Filtrar e remover batches abortados fisicamente dentro do `FetchApi` (`READ_COMMITTED`)**: descartado porque violaria o contrato oficial do Kafka Wire Protocol — no Kafka, batches abortados e *control batches* permanecem no fluxo até o `LSO`, cabendo ao broker informar `aborted_transactions` `(producer_id, first_offset)` para que o cliente descarte os registros abortados mantendo a continuidade de offsets.

## Consequências

### Positivas
* **Fidelidade binária e máxima eficiência de CPU/rede**: payloads `gzip`, `snappy`, `lz4` e `zstd` trafegam do produtor ao disco e do disco ao consumidor sem recodificação.
* **Garantia *Exactly-Once* e recuperação de transações pendentes**: se o broker reiniciar após `PREPARE_COMMIT` ou `PREPARE_ABORT`, `TransactionCoordinator.initialize()` completa automaticamente a escrita dos *control markers* pendentes; transações `Ongoing` abandonadas além de `transaction.timeout.ms` são abortadas proativamente pelo *timeout reaper* estruturado.

### Negativas / Trade-offs
* **Três bibliotecas JNI/nativas bem conhecidas no runtime (`snappy-java`, `lz4-java`, `zstd-jni`)**: aumentam o tamanho da distribuição em alguns megabytes em troca de velocidade nativa e compatibilidade total com clientes Kafka padrão; todas ficam estritamente isoladas atrás de `BatchCompressor`.
* **Estado dos últimos 5 números de sequência reconstruído a partir dos segmentos presentes**: após reinício frio, a janela de deduplicação idempotente é reconstruída varrendo os segmentos locais; caso segmentos muito antigos tenham sido expurgados por retenção e o produtor recomece do zero sem novo `InitProducerId`, o primeiro batch da época conhecida restabelece a linha de base.
