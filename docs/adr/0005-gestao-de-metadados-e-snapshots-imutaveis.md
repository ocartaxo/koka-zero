# ADR-0005: Gestão de Metadados Duráveis e Snapshots Imutáveis

* **Status**: Aceito
* **Data**: 2026-12-03

## Contexto

Todas as APIs do caminho crítico do broker (`Metadata`, `DescribeTopicPartitions`, `Produce` e `Fetch`) precisam consultar continuamente o catálogo de tópicos e partições — tanto por nome (`TopicName` em `Produce` e `DescribeTopicPartitions`) quanto por identificador único (`UUID` em `Fetch v13–v16` conforme KIP-516). Ao mesmo tempo, `CreateTopics` modifica esse catálogo dinamicamente e exige que os tópicos criados sobrevivam ao reinício do processo sem depender de um coordenador externo como Apache ZooKeeper.

Se a leitura de metadados dependesse de locks compartilhados ou de releitura de disco a cada requisição, o catálogo se tornaria um gargalo global no caminho quente (*hot path*) de `Produce` e `Fetch`.

## Decisão

Implementamos uma arquitetura inspirada no **KRaft** em `br.com.ocartaxo.kokazero.metadata`:

1. **Persistência event-sourced reutilizando o próprio `PartitionLogStore`**:
   * `ClusterMetadata` armazena o catálogo no segmento interno `<log-dir>/__cluster_metadata-0/00000000000000000000.log`.
   * `MetadataRecordCodec` codifica e decodifica registros binários compatíveis com o envelope de metadados do KRaft (`frame_version = 1`, `TOPIC_RECORD = 2` e `PARTITION_RECORD = 3` nas versões `v0` e `v1` com suporte a `directories`).
   * Na criação de um tópico (`registerTopic`), o `TOPIC_RECORD` e todos os seus `PARTITION_RECORD`s são empacotados em um único `RecordBatch` v2 atômico e anexados ao `__cluster_metadata-0` antes de publicar o novo estado em memória.
   * No boot (`ClusterMetadata.initialize()`), o broker reproduz todos os batches do `__cluster_metadata-0` (ignorando *control batches* com máscara `0x20`) para reconstruir integralmente o estado antes de abrir o socket TCP.
2. **Leitura 100% *lock-free* via `StateFlow<MetadataSnapshot>`**:
   * `MetadataSnapshot` é uma estrutura totalmente imutável contendo dois índices pré-computados: `topicsByName: Map<TopicName, TopicMetadata>` e `topicsById: Map<UUID, TopicMetadata>`, além de `TopicMetadata.findPartition(PartitionId)` indexado em $O(1)$.
   * `ClusterMetadata` publica o snapshot atual em `MutableStateFlow<MetadataSnapshot>` (exposto como `StateFlow` somente-leitura e via `currentSnapshot()`).
   * `ProduceApi`, `FetchApi`, `MetadataApi` e `DescribeTopicPartitionsApi` leem `clusterMetadata.currentSnapshot()` com custo $O(1)$ e **zero locks**, garantindo visibilidade consistente *point-in-time* durante toda a execução da requisição.
3. **Serialização restrita ao caminho raro de escrita**:
   * Apenas `initialize()` e `registerTopic(...)` adquirem `writeMutex: Mutex` (não-bloqueante), verificando duplicidade (`TopicAlreadyExistsException` -> `TOPIC_ALREADY_EXISTS = 36`), persistindo no log e publicando `current.withTopic(created)` atomicamente.
   * O tópico interno `__cluster_metadata` é protegido contra criação/escrita externa em `CreateTopicsApi` e `ProduceApi` (`INVALID_TOPIC_EXCEPTION = 17`) e omitido de listagens públicas em `MetadataApi`.

## Alternativas Consideradas

* **Mapa mutável concorrente (`ConcurrentHashMap` compartilhado sem snapshot)**: descartado porque consultas multi-tópico ou atualizações compostas (inserir em `topicsByName` e `topicsById` simultaneamente) podem observar estados intermediários inconsistentes sem um lock externo.
* **`ReadWriteLock` / `ReentrantReadWriteLock`**: descartado porque bloqueia threads na escrita e introduz contenção de linha de cache entre leitores em múltiplos núcleos sob alta taxa de `Produce`/`Fetch`.
* **Arquivo JSON/Properties separado para metadados**: descartado porque exigiria reescrever o arquivo inteiro a cada `CreateTopics` com risco de corrupção parcial em falhas de energia, ao passo que o log append-only `RecordBatch` v2 já oferece atomicidade de batch e verificação `CRC32C`.

## Consequências

### Positivas
* **Zero contenção no caminho crítico**: milhares de chamadas concorrentes de `Produce` e `Fetch` consultam `topicsByName` e `topicsById` sem adquirir nenhum lock.
* **Reuso arquitetural**: a durabilidade e verificação `CRC32C` de `__cluster_metadata-0` herdam exatamente a mesma infraestrutura testada do `PartitionLogStore`.

### Negativas / Trade-offs
* **Cópia superficial (*copy-on-write*) do mapa a cada `CreateTopics`**: `MetadataSnapshot.withTopic` cria novos mapas imutáveis ao registrar um tópico. Como a criação de tópicos é uma operação administrativa rara comparada ao tráfego de dados, esse trade-off favorece amplamente a leitura *lock-free*.
* **Sem compactação de snapshots KRaft (`SnapshotId`)**: em clusters com dezenas de milhares de mutações históricas de metadados, o replay completo na partida cresceria linearmente (aceitável para escopo single-node).
