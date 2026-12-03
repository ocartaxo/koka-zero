# ADR-0004: Armazenamento Append-Only, `Mutex` por Partição e Durabilidade

* **Status**: Aceito
* **Data**: 2026-12-03

## Contexto

O coração do Apache Kafka é seu log particionado append-only em disco. No **KoKa Zero**, o motor de armazenamento precisa:
1. Persistir e recuperar bytes exatamente no formato binário nativo **`RecordBatch` v2** (`magic = 2`, cabeçalho fixo de 61 bytes + registros codificados em varint/varlong), permitindo que o payload lido do arquivo `.log` seja transmitido diretamente na resposta de `Fetch` (*zero-reencoding*).
2. Atribuir `baseOffset` monotônico e contíguo por partição sob múltiplos produtores concorrentes, recalculando o checksum `CRC32C` apenas quando necessário e validando a integridade física na recuperação após reinício.
3. Impedir tanto contenção global entre tópicos/partições independentes quanto bloqueio das *carrier threads* do pool computacional das corrotinas durante chamadas de sistema (`write`, `read`, `fsync`).
4. Proteger o sistema de arquivos contra ataques de *path traversal* caso nomes maliciosos cheguem à camada de armazenamento.

## Decisão

Projetamos `PartitionLogStore` e `RecordBatchCodec` no pacote `br.com.ocartaxo.kokazero.storage` com os seguintes mecanismos:

1. **Layout nativo `RecordBatch` v2 em `<log-dir>/<topic>-<partition>/00000000000000000000.log`**:
   * `RecordBatchCodec.prepareBatchesForAppend` valida o cabeçalho de 61 bytes (`magic == 2`, `batchLength`, `lastOffsetDelta`, contagem de registros e `CRC32C` de entrada sobre `[attributes .. fimDoBatch)`), grava o `baseOffset` real atribuído pelo broker nos primeiros 8 bytes (`offset 0..7`) e garante `CRC32C` íntegro. Como `baseOffset` e `batchLength` situam-se *antes* do campo `crc` (`offset 17..20`), o `CRC32C` permanece válido para consumidores que verificam o batch recebido em `Fetch`.
2. **Exclusão mútua granular não-bloqueante via `kotlinx.coroutines.sync.Mutex`**:
   * `PartitionLogStore` mantém um `ConcurrentHashMap<TopicPartition, PartitionState>`, onde cada `(TopicName, PartitionId)` possui seu próprio `Mutex` de corrotina e `recoveredNextOffset` volátil.
   * Produtores escrevendo em `orders-0`, `orders-1` e `metrics-0` executam em paralelo real sem disputar lock global; produtores concorrentes na mesma partição suspendem cooperativamente sem bloquear threads da JVM.
3. **Isolamento de I/O em `Dispatchers.IO` e leituras posicionais concorrentes**:
   * Todas as chamadas de sistema (`Files.createDirectories`, `FileChannel.open`, `channel.write`, `channel.read(buf, position)` e `channel.force(false)`) executam dentro de `withContext(ioDispatcher)` (`Dispatchers.IO`).
   * Leituras (`read`) capturam o `highWatermark` atual (`nextOffset`) e percorrem o `FileChannel` com leituras posicionais *thread-safe* (`channel.read(target, filePosition)`) **sem adquirir o `Mutex` de escrita**, permitindo consumidores e produtores simultâneos na mesma partição sem leituras parciais além do `highWatermark`.
4. **Recuperação pós-restart com auditoria `CRC32C` completa**:
   * Na primeira operação sobre uma partição existente (`recoverLogEndOffset`), `PartitionLogStore` varre todos os batches em disco validando `magic == 2`, enquadramento de bytes e `Crc32c.verify(...)` antes de restaurar `logEndOffset = baseOffset + lastOffsetDelta + 1`.
5. **Defesa em profundidade contra *path traversal* e política explícita de `fsync`**:
   * `TopicValidator` restringe nomes a `[a-zA-Z0-9._-]` (máximo 249 caracteres, rejeitando `.` e `..`) e `resolvePartitionPaths` verifica `partitionDir.parent == baseLogDir && partitionDir.startsWith(baseLogDir)`.
   * `BrokerConfig.flushOnProduce` (`flush.on.produce`) permite escolher explicitamente entre throughput máximo via *OS page cache* (`false`, default) ou durabilidade síncrona por batch via `FileChannel.force(false)` (`true`).

## Alternativas Consideradas

* **`synchronized` ou `ReentrantLock` por partição**: descartados porque bloqueiam a thread portadora enquanto outra corrotina realiza I/O de disco (especialmente com `flushOnProduce = true`), podendo degradar o paralelismo de corrotinas.
* **Formato próprio de persistência (JSON/Protobuf customizado)**: descartado porque exigiria desserializar na entrada (`Produce`) e resserializar em `RecordBatch` v2 a cada `Fetch`, destruindo performance e fidelidade byte-a-byte.
* **Múltiplos arquivos `.index` / `.timeindex` mapeados via `MappedByteBuffer` logo na versão inicial**: descartados seguindo *Design Simples* — varredura sequencial de cabeçalhos de 61 bytes em segmento único atende perfeitamente cargas moderadas sem a complexidade de `munmap` não-determinístico na JVM.

## Consequências

### Positivas
* **Zero re-serialização no `Fetch`**: os bytes persistidos em `00000000000000000000.log` são copiados diretamente para o payload `records` da resposta `FetchResponse`, garantindo paridade byte-a-byte validada em `FetchApiTest` e `FetchIntegrationTest`.
* **Escalabilidade horizontal por partição**: validada sob carga de 16 corrotinas TCP concorrentes em `ProduceIntegrationTest`.

### Negativas / Trade-offs
* **Custo de busca $O(B)$ em leituras com offset alto**: sem arquivo `.index` esparso nem rotação de segmentos, localizar um `fetchOffset` distante percorre os cabeçalhos de 61 bytes dos batches anteriores (registrado como evolução natural no roadmap do projeto).
