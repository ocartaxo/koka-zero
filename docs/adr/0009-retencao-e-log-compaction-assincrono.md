# ADR-0009: Retenção Temporal/Espacial e *Log Compaction* Assíncrono

* **Status**: Aceito
* **Data**: 2026-12-14

## Contexto

Com a rotação de segmentos implementada ([ADR-0008](0008-rotacao-de-segmentos-e-indices-esparsos.md)), o armazenamento em disco continuaria crescendo indefinidamente caso segmentos antigos nunca fossem reciclados. Em um broker compatível com Apache Kafka, existem duas semânticas complementares de limpeza de disco:

1. **Retenção (`cleanup.policy = delete`)**: descarte de segmentos fechados cuja idade (`retention.ms`) ou volume acumulado da partição (`retention.bytes`) exceda os limites operacionais, avançando o `log_start_offset` reportado aos clientes.
2. **Compactação por chave (`cleanup.policy = compact`)**: essencial tanto para tópicos de changelog de domínio quanto para os tópicos internos de estado do próprio broker (`__consumer_offsets` e `__transaction_state`), preservando apenas o valor mais recente de cada chave não-nula nos segmentos fechados sem bloquear leituras e escritas concorrentes no segmento ativo.

O desafio central sob concorrência é garantir que leitores posicionais *lock-free* (`Fetch`) nunca observem `NoSuchFileException` ou bytes parcialmente reescritos enquanto um segmento fechado é removido ou substituído pela versão compactada.

## Decisão

Implementamos o agendador estruturado `LogCleaner` (`LogCleaner.kt`) integrado às operações de mutação segura de segmentos em `PartitionLogStore`:

1. **Políticas configuráveis e overrides para tópicos internos**:
   * `CleanupPolicy` (`DELETE`, `COMPACT`, `DELETE_AND_COMPACT`) é configurável via `cleanup.policy`, acompanhada por `retention.ms` (default `7 dias`, `-1` ilimitado), `retention.bytes` (default `-1` ilimitado) e `log.cleanup.interval.ms` (default `5 min`, `0` desabilita agendamento periódico).
   * `BrokerRuntime` injeta `topicPolicyOverride` forçando `CleanupPolicy.COMPACT` para `__consumer_offsets` e `__transaction_state`, enquanto `LogCleaner.runOnce()` ignora explicitamente `__cluster_metadata` (cuja poda de prefixo é governada exclusivamente pelos snapshots `.checkpoint` do consenso KRaft em [ADR-0013](0013-replicacao-multi-broker-kraft-e-snapshots-de-metadados.md)).
2. **Invariante do segmento ativo intocável**:
   * Tanto a retenção (`deleteExpiredSegments`, `deleteExcessSizeSegments`) quanto a compactação (`compactClosedSegments`) atuam **exclusivamente sobre segmentos fechados** (`segments.dropLast(1)`). O segmento ativo (cauda de escrita) jamais é removido ou reescrito pelo `LogCleaner`, eliminando interferência direta na latência de `Produce`.
3. **Coordenação *lock-free* para leitores via protocolo Seqlock / geração monotônica**:
   * Cada `PartitionState` mantém um contador `segmentMutationEpoch: AtomicLong` (protocolo tipo *seqlock*: ímpar durante substituição/remoção de arquivos, par em estado estável).
   * Leitores (`PartitionLogStore.read`) amostram a época antes e depois de ler os arquivos de segmento e repetem a leitura de forma transparente caso detectem uma mutação concorrente ou remoção de arquivo durante a travessia, preservando **zero locks** no caminho rápido de `Fetch`.
4. ***Log Compaction* preservando offsets originais e semântica de *tombstones***:
   * Na fase de compactação, `PartitionLogStore` constrói o mapa `key -> maior offset` sobre todos os segmentos fechados elegíveis (ignorando *control batches* transacionais na indexação de chaves de usuário, mas preservando integridade estrutural).
   * Registros obsoletos de uma mesma chave são descartados; registros com `key == null` são preservados; *tombstones* (`key != null && value == null`) mantêm sua última ocorrência para sinalizar deleção a consumidores downstream.
   * Os registros sobreviventes são regravados com seus **offsets lógicos originais intactos** em arquivos temporários `.clean` + índices `.index`/`.timeindex` reconstruídos, submetidos a `fsync` e promovidos atomicamente (`ATOMIC_MOVE`) sob o `PartitionState.mutex` apenas na troca final de referências.

## Alternativas Consideradas

* **`ReadWriteLock` bloqueando todos os `Fetch`es durante toda a compactação**: descartado porque a leitura e regravação de centenas de megabytes em disco bloquearia consumidores em tempo real; construir os arquivos `.clean` fora do caminho de leitura e usar validação por geração (`segmentMutationEpoch`) reduz a seção crítica a microssegundos.
* **Reatribuir offsets sequenciais novos durante a compactação**: descartado porque violaria uma invariante fundamental do protocolo Kafka — offsets de registros já confirmados são imutáveis, e consumidores dependem disso para retomar leituras sem duplicação ou salto indevido.

## Consequências

### Positivas
* **Controle previsível de disco**: `log_start_offset` avança atomicamente após expurgo por tempo ou tamanho, refletindo-se imediatamente nas respostas de `Produce` e `Fetch`.
* **Base sólida para estado interno durável**: `__consumer_offsets` e `__transaction_state` reutilizam exatamente o mesmo motor de compactação para evitar crescimento ilimitado de commits de offset e metadados transacionais.
* **Testabilidade determinística**: `LogCleaner` recebe `java.time.Clock` injetável e expõe `runOnce(): LogCleanupSummary`, permitindo testes instantâneos sem `Thread.sleep`.

### Negativas / Trade-offs
* **Mapa de últimas chaves em memória durante a passagem de compactação**: o mapa de deduplicação dos segmentos fechados de uma partição reside em heap durante `compactClosedSegments`; adequado para partições dimensionadas conforme boas práticas Kafka, mas sem particionamento de buffer hash off-heap como o `SkimpyOffsetMap` do Kafka em Scala/Java.
