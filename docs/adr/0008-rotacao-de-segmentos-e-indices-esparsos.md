# ADR-0008: Rotação de Segmentos e Índices Esparsos (`.index` e `.timeindex`)

* **Status**: Aceito
* **Data**: 2026-12-14

## Contexto

Na versão inicial do **KoKa Zero** ([ADR-0004](0004-armazenamento-append-only-mutex-por-particao-e-durabilidade.md)), cada partição utilizava um único arquivo de segmento ativo (`00000000000000000000.log`) e localizava um `fetchOffset` varrendo sequencialmente os cabeçalhos de 61 bytes dos `RecordBatch`es desde o início do arquivo.

Embora simples e suficiente para logs curtos, esse modelo impunha duas barreiras operacionais para cargas contínuas:
1. **Degradação linear de leitura ($O(B)$)**: consumidores posicionados em offsets altos precisavam percorrer cabeçalhos antigos a cada `Fetch`.
2. **Impossibilidade de retenção ou compactação física**: sem dividir o log em múltiplos segmentos fechados imutáveis e um segmento ativo de escrita, o broker não poderia expirar nem compactar dados antigos sem bloquear ou reescrever o arquivo ativo inteiro.

Precisávamos introduzir rotação automática de segmentos e indexação esparsa por offset e timestamp mantendo **leituras posicionais *lock-free*** no `Fetch`, compatibilidade com o padrão de nomenclatura de 20 dígitos do Apache Kafka e reconstrução determinística caso índices em disco estivessem ausentes ou corrompidos.

## Decisão

Evoluímos o pacote `br.com.ocartaxo.kokazero.storage` com `SegmentFileNames`, `OffsetIndex`, `TimeIndex` (`SegmentIndex.kt`) e gerenciamento multi-segmento em `PartitionLogStore`:

1. **Nomenclatura canônica de 20 dígitos e tripla de arquivos por segmento**:
   * Cada segmento é identificado pelo seu `baseOffset` formatado com zero-padding de 20 dígitos (`<20-digit-baseOffset>.{log,index,timeindex}`, ex.: `00000000000000001024.log`).
   * `BrokerConfig` expõe `segment.bytes` (`--segment-bytes` / `KAFKA_SEGMENT_BYTES`, default `1 GiB`, mínimo `64 B`) e `index.interval.bytes` (`--index-interval-bytes` / `KAFKA_INDEX_INTERVAL_BYTES`, default `4 KiB`).
2. **Rotação determinística por tamanho (`segment.bytes`)**:
   * Sob o `PartitionState.mutex` da partição, `PartitionLogStore` verifica antes de gravar cada `PreparedBatchSlice` se o segmento ativo já contém dados (`sizeBytes > 0`) e se `activeSegment.sizeBytes + sliceBytes > segmentBytes`.
   * Quando o limite é ultrapassado, o segmento atual é selado e um novo segmento ativo é aberto nomeado com o `baseOffset` exato do próximo batch — permitindo que um único batch maior que `segment.bytes` ainda seja aceito em um segmento recém-aberto vazio, tal como no Kafka oficial.
3. **Índices binários esparsos `.index` (8 bytes) e `.timeindex` (12 bytes)**:
   * **`.index` (`OffsetIndex`)**: armazena pares big-endian `[relativeOffset: INT32, physicalPosition: INT32]` sempre que pelo menos `index.interval.bytes` tiverem sido acumulados desde a última entrada indexada.
   * **`.timeindex` (`TimeIndex`)**: armazena pares big-endian `[maxTimestampSoFar: INT64, relativeOffset: INT32]` garantindo monotonicidade não-decrescente de timestamps para busca binária temporal segura.
   * Em memória, `OffsetIndex` e `TimeIndex` publicam snapshots imutáveis `@Volatile` (`List<OffsetIndexEntry>` / `List<TimeIndexEntry>`), permitindo busca binária $O(\log N)$ (`lookupFloor` / `lookupCeiling`) por leitores concorrentes sem adquirir nenhum lock.
4. **Caminho de leitura `Fetch` em dois níveis ($O(\log S + \log I)$) e travessia multi-segmento**:
   * `PartitionLogStore.read` captura a lista imutável `@Volatile` de segmentos da partição, localiza por busca binária o segmento cujo `baseOffset <= fetchOffset`, consulta `segment.offsetIndex.lookupFloor(fetchOffset)` para saltar diretamente à posição física mais próxima no `.log` e varre apenas a fração final de `index.interval.bytes` via `FileChannel.read(ByteBuffer, position)`.
   * Se o orçamento `maxBytes` permitir e o `highWatermark` se estender aos segmentos seguintes, a leitura continua transparentemente pelos próximos segmentos até atingir `maxBytes` ou `highWatermark`.
   * Solicitações com `fetchOffset < logStartOffset` ou `fetchOffset > logEndOffset` retornam `OFFSET_OUT_OF_RANGE (1)` em `FetchApi`.
5. **Auditoria e reconstrução automática (*self-healing*) no boot**:
   * Na recuperação da partição, `PartitionLogStore` valida se os arquivos `.index` e `.timeindex` existem, possuem tamanho múltiplo exato de `8` e `12` bytes e entradas estritamente monotônicas compatíveis com o `.log`.
   * Caso qualquer índice esteja ausente, truncado ou desalinhado após falha abrupta, o broker reconstrói atomicamente ambos os índices (`.tmp` + `fsync` + `ATOMIC_MOVE`) a partir da varredura validada por `CRC32C` dos batches do `.log`.

## Alternativas Consideradas

* **Mapeamento de índices via `MappedByteBuffer` (`mmap`)**: utilizado pelo Apache Kafka tradicional, mas descartado no KoKa Zero porque a JVM não oferece liberação determinística portátil sem APIs internas (`Unsafe.invokeCleaner`), dificultando deleção/substituição atômica de arquivos em testes e no `LogCleaner` multiplataforma. Como índices esparsos ocupam apenas ~2–3 bytes por KiB de `.log`, manter o snapshot imutável em heap com escrita posicional via `FileChannel` entrega busca $O(\log N)$ sem riscos de `SIGBUS` ou descritores presos.
* **Indexação densa (1 entrada por `RecordBatch`)**: descartada porque aumentaria desnecessariamente o consumo de memória e I/O de escrita em workloads com batches pequenos, enquanto `index.interval.bytes = 4096` limita a varredura residual a uma única página de 4 KiB do sistema operacional.

## Consequências

### Positivas
* **Busca rápida em logs longos**: a localização de qualquer offset cai de $O(B)$ para $O(\log S + \log I)$ seguida de varredura máxima de `index.interval.bytes`.
* **Resiliência a crashes**: corrupção ou perda de `.index`/`.timeindex` é reparada automaticamente na partida sem perda de mensagens do `.log`.
* **Habilitação direta de limpeza física**: segmentos selados imutáveis servem de unidade atômica para retenção e *Log Compaction* ([ADR-0009](0009-retencao-e-log-compaction-assincrono.md)).

### Negativas / Trade-offs
* **Deslocamentos relativos em `INT32`**: seguindo o formato binário clássico do Kafka, `physicalPosition` e `relativeOffset` por segmento usam inteiros assinados de 32 bits (`<= 2 GiB` por segmento), limite amplamente respeitado pelo teto `max.request.size <= 100 MiB` e `segment.bytes` padrão de `1 GiB`.
