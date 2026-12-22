# ADR-0014: Resumos Imutáveis de Segmento (`.sum`), Recuperação Resiliente a *Torn Writes* e Replicação Multiplexada Agrupada por Líder

* **Status**: Aceito
* **Data**: 2026-12-21

## Contexto

Com o motor multi-segmento, transações `READ_COMMITTED` e replicação multi-broker KRaft introduzidos até a versão `v0.1.0` ([ADR-0008](0008-rotacao-de-segmentos-e-indices-esparsos.md), [ADR-0012](0012-compressao-de-batches-e-transacoes-read-committed.md) e [ADR-0013](0013-replicacao-multi-broker-kraft-e-snapshots-de-metadados.md)), três gargalos operacionais e de escalabilidade permaneciam no caminho crítico de recuperação e replicação:

1. **Fragilidade a *Torn Writes* na Cauda Ativa e Custo $O(N)$ em `truncateFromOffset`**:
   * Em quedas abruptas de energia ou `SIGKILL` sem `flush.on.produce = true`, o último `RecordBatch` gravado na cauda do segmento ativo pode ficar truncado (header `< 61` bytes ou payload parcial) ou com `CRC32C` inválido. Lançar `CorruptRecordBatchException` indiscriminadamente na cauda ativa impedia o reinício automático do nó, ao passo que mascarar corrupção em segmentos fechados ou no meio do arquivo violaria a integridade de dados já confirmados.
   * Adicionalmente, `PartitionLogStore.truncateFromOffset` (acionado em mudanças de `leader_epoch` nos seguidores) lia todos os bytes sobreviventes da partição para um `ByteArray` em memória e reescrevia os segmentos do zero.
2. **Tempo de Boot $O(\text{bytes totais})$ e Perda de Pisos Idempotentes Pós-Retenção**:
   * Na inicialização, tanto `PartitionLogStore.initialize()` quanto `TransactionCoordinator.initialize()` precisavam varrer todos os arquivos `.log` fechados para validar `CRC32C`, reconstruir janelas deslizantes de 5 batches `(producerId, producerEpoch, lastSequence)` e recompor intervalos transacionais abortados (`READ_COMMITTED`).
   * Quando o `LogCleaner` removia segmentos antigos expirados por `retention.ms` ou `retention.bytes`, o histórico de `producerEpoch` e `lastSequence` contido exclusivamente naqueles segmentos desaparecia em um eventual *cold restart*, abrindo brecha para escritas zumbis de épocas antigas ou reaceitação de sequências duplicadas.
3. **Serialização por `Mutex` no RPC Inter-Broker e *Head-of-Line Blocking* de `120 ms` entre Partições Seguidoras**:
   * `InterBrokerRpcClient` retinha um `Mutex` por faixa `(host, port, lane)` durante todo o ciclo de escrita + espera de rede + leitura da resposta.
   * `ReplicaManager` instanciava 1 corrotina follower por `TopicPartition`; em um nó seguindo dezenas de partições do mesmo líder, partições ociosas em *long polling* (`max_wait_ms = 120 ms`) atrasavam a replicação das partições ativas que compartilhavam a mesma conexão TCP `REPLICATION`.

## Decisão

Evoluímos os subsistemas `storage`, `transaction`, `observability`, `raft` e `replication` em três frentes complementares para a release `v0.2.0`:

1. **Recuperação Seletiva de *Torn Writes* na Cauda Ativa e `truncateFromOffset` Físico *In-Place***:
   * `PartitionLogStore.recoverSingleSegment` diferencia rigorosamente **segmentos fechados / interior do arquivo** da **cauda do último segmento ativo**:
     * Qualquer corrupção em segmentos fechados ou em batches intermediários (seguidos por outros bytes no segmento ativo) continua lançando `CorruptRecordBatchException` (*fail-fast* contra *bit rot*).
     * Exclusivamente na cauda do último segmento ativo (`isActiveSegment == true`), headers parciais (`remaining < 61 B`), payloads truncados (`totalBatchBytes > remaining`) ou falha de `CRC32C` no último batch (`position + totalBatchBytes == fileSize`) são truncados automaticamente in-place via `FileChannel.truncate(position)`, forçando a reconstrução atômica de `.index` e `.timeindex`, emitindo `logger.warn` e incrementando o contador *lock-free* `truncatedTornBatches` em `BrokerMetrics`.
   * `PartitionLogStore.truncateFromOffset` passa a operar 100% *in-place* sob `PartitionState.mutex` e geração *seqlock* (`structureGeneration`): remove de imediato arquivos de segmentos com `baseOffset >= targetNextOffset`, localiza a posição física inferior no único segmento de fronteira via `OffsetIndex.lookupFloor` ($O(\log N)$), varre apenas cabeçalhos de 61 bytes na janela final do índice esparso e aplica `FileChannel.truncate` sobre `.log`, `.index` e `.timeindex` sem copiar o prefixo íntegro para memória.
2. **Resumos Imutáveis `<20-digit-baseOffset>.sum` (`"KZSS"`) para Boot $O(1)$ e `producer-floors.bin` (`"KZPF"`)**:
   * Criamos `SegmentSummary.kt` (`SegmentSummaryStore`, `SegmentSummaryBuilder` e `ProducerFloorStore`):
     * Ao fechar um segmento na rotação por `segment.bytes` ou ao reescrevê-lo no *Log Compaction*, `PartitionLogStore` grava atomicamente (`<baseOffset>.sum.tmp` + `FileChannel.force(true)` + `ATOMIC_MOVE`) um arquivo `<20-digit-baseOffset>.sum` protegido por magic `"KZSS"` (`0x4B5A5353`) e `CRC32C` Castagnoli.
     * O `.sum` armazena metadados físicos (`baseOffset`, `nextOffset`, `logSizeBytes`, `bytesSinceLastIndexEntry`, `maxTimestamp`, contagem e `CRC32C` de `.index` e `.timeindex`), além do snapshot das últimas 5 sequências por produtor `(producerId, producerEpoch, lastSequence, recentBatches)` e fronteiras transacionais (`leadingControlMarkers`, `abortedTransactions`, `openTransactions`) extraídos diretamente dos headers `RecordBatch` v2 sem descomprimir batches de dados.
     * **Boot $O(1)$ *Self-Healing***: na inicialização, se `<baseOffset>.sum` for válido, `Files.size(.log) == logSizeBytes` e os `CRC32C` de `.index`/`.timeindex` coincidirem, `PartitionLogStore` e `TransactionCoordinator` pulam integralmente a leitura e descompressão do `.log` fechado (lendo apenas o segmento ativo final). Caso `.sum` falte ou falhe na verificação `CRC32C`, o motor varre `.log` e regenera `.sum` automaticamente.
     * **Pisos Duráveis de Produtores (`producer-floors.bin`)**: antes de remover segmentos fechados por retenção (`deleteTimeExpiredClosedSegments`, `deleteSizeExceededClosedSegments`) ou descarte vazio na compactação (`EmptyDrop`), `PartitionLogStore` dobra (`fold`) seus `SegmentSummary` em `<partitionDir>/producer-floors.bin` (magic `"KZPF"`, `CRC32C`, `.tmp` + `fsync` + `ATOMIC_MOVE`). No restart, `TransactionCoordinator` aplica `producer-floors.bin` antes dos `.sum`, preservando *fencing* de `producerEpoch` (`INVALID_PRODUCER_EPOCH`) e deduplicação da janela de 5 batches mesmo após a exclusão física dos segmentos antigos.
3. **Multiplexação RPC por `CorrelationId` e *Follower Fetcher* Agrupado por Broker Líder**:
   * `InterBrokerRpcClient` substitui o `Mutex` global de request-response por conexão multiplexada (`MultiplexedPeerConnection`): um `writeMutex` curto protege apenas o registro em `ConcurrentHashMap<Int, CompletableDeferred<BinaryReader>>` + `writeFully`/`flush`, enquanto uma corrotina leitora dedicada no `SupervisorJob` do cliente despacha cada `ResponseHeader.V1` pelo `correlationId`, limitada por `Semaphore(maxInFlightPerConnection)` e com falha imediata (*fail-fast*) de todos os `CompletableDeferred` pendentes em queda de socket.
   * `ReplicaManager` substitui 1 worker por partição por **1 worker estruturado por `leaderBrokerId`** (`koka-follower-leader<id>-node<local>`), agrupando todas as partições seguidas daquele líder em um único `Fetch v14` multi-partição com ordenação *round-robin* justa (anti-inanição) e *backoff* isolado por partição em erros transitórios. Como `FetchApi` acorda no `SharedFlow` assim que **qualquer** partição do grupo recebe novos bytes (`min_bytes = 1`), o *head-of-line blocking* de `120 ms` entre partições ociosas e ativas desaparece completamente.

## Alternativas Consideradas

* **Confiar apenas no `mtime` do sistema de arquivos para validar resumos `.sum` no boot**: descartado porque `mtime` pode permanecer inalterado em cópias de backup ou truncamentos sub-segundo; cruzar `CRC32C` do `.sum`, tamanho exato em bytes do `.log` e `CRC32C` integral dos arquivos `.index` e `.timeindex` oferece verificação criptograficamente determinística em poucos microsegundos.
* **Abrir 1 conexão TCP dedicada por partição seguidora para evitar *Head-of-Line Blocking***: descartado porque multiplicaria descritores de arquivo e buffers de socket em $O(P)$ por par de brokers; agrupar o `Fetch v14` por `leaderBrokerId` segue o design canônico do `ReplicaFetcherThread` do Apache Kafka mantendo 1 socket `REPLICATION` por peer.

## Consequências

### Positivas
* **Partida fria quase instantânea**: o tempo de inicialização do broker e do `TransactionCoordinator` passa a escalar com $O(S)$ pequenos resumos `.sum` em vez do volume bruto em gigabytes dos segmentos `.log` fechados e comprimidos.
* **Auto-cura segura após quedas abruptas**: *torn writes* na cauda ativa são reparados automaticamente com telemetria explícita (`truncatedTornBatches`), sem comprometer a detecção estrita de corrupção em dados históricos fechados.
* **Garantias *Exactly-Once* imunes à retenção de disco**: `producer-floors.bin` impede regressão de `producerEpoch` e colisões de sequência após limpeza agressiva pelo `LogCleaner`.
* **Latência `Produce(acks = -1)` estável com dezenas de partições**: 1 worker por líder + `InterBrokerRpcClient` multiplexado eliminam contenção entre partições ociosas e quentes.

### Negativas / Trade-offs
* **Confiança na integridade pós-fechamento dos blocos `.log` sob fast-path `.sum`**: como o boot $O(1)$ não relê os bytes de `.log` dos segmentos fechados cujo tamanho e índices batem com o `.sum`, *bit rot* silencioso no meio de um `.log` fechado só será detectado quando o segmento for efetivamente lido por um consumidor/`LogCleaner` (ou se o `.sum` for removido para forçar revalidação completa).
