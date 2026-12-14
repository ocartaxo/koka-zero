# ADR-0013: Replicação Multi-Broker, Consenso Raft (KRaft) e Snapshots Compactados de `__cluster_metadata`

* **Status**: Aceito
* **Data**: 2026-12-14

## Contexto

Até a etapa anterior, o **KoKa Zero** já persistia metadados no formato de registros KRaft em `__cluster_metadata-0` ([ADR-0005](0005-gestao-de-metadados-e-snapshots-imutaveis.md)), porém operava como um único nó isolado (`replicationFactor = 1`) e reproduzia `__cluster_metadata-0` desde o offset `0` em toda inicialização.

Para evoluir o broker a um **cluster distribuído tolerante a falhas** sem depender de coordenadores externos (Zero-ZooKeeper), precisávamos resolver três problemas clássicos de sistemas distribuídos mantendo a filosofia **100% Coroutines-First** sobre **`ktor-network`**:
1. **Plano de Controle (Consenso KRaft)**: eleger um líder de quórum determinístico por termo/voto, replicar mutações do catálogo (`TopicRecord`, `PartitionRecord`, `BrokerRegistrationRecord`) para a maioria dos votantes antes de confirmá-las, detectar queda de brokers por *heartbeat* promovendo novos líderes de partição automaticamente e podar o histórico de `__cluster_metadata-0` via **snapshots compactados `.checkpoint`**.
2. **Plano de Dados (Replicação Pull-Based e `ISR` Dinâmico)**: fazer réplicas follower puxarem continuamente `RecordBatch`es do líder de cada partição, truncar sufixos não-comitados divergentes após mudanças de `leader_epoch`, avançar o `high_watermark` somente quando todo o *In-Sync Replicas* (`ISR`) confirmar e suspender `Produce(acks = -1)` cooperativamente até o commit do quórum de réplicas.
3. **Prevenção de *Head-of-Line Blocking* e Deadlocks Distribuídos**: impedir que requisições `Fetch` com *long polling* no plano de dados atrasem *heartbeats* de consenso Raft na mesma conexão TCP entre dois brokers, e evitar ciclos de locks locais durante propostas de consenso em rede.

## Decisão

Introduzimos os pacotes `br.com.ocartaxo.kokazero.raft` (`KRaftController`, `RaftStorage`, `InterBrokerRpcClient`, `RaftModels`), `br.com.ocartaxo.kokazero.replication` (`ReplicaManager`), `MetadataSnapshotStore` em `metadata/` e cinco handlers RPC inter-broker em `RaftApis.kt`:

1. **Transporte RPC Inter-Broker Dual-Lane (`CONTROL` vs. `REPLICATION`)**:
   * `InterBrokerRpcClient` mantém **duas faixas independentes de sockets TCP persistentes** por peer `(host, port)`, cada uma protegida pelo seu próprio `Mutex` granular:
     * `ChannelLane.CONTROL`: exclusiva para RPCs rápidos de consenso e coordenação (`Vote = 52`, `RaftAppend = 53`, `FetchSnapshot = 59`, `BrokerHeartbeat = 63`, `AlterPartition = 56` e encaminhamento transparente de `CreateTopics` de seguidores para o controller líder).
     * `ChannelLane.REPLICATION`: dedicada ao `Fetch v14` (`replica_id >= 0`) das réplicas follower com *long polling* (`max_wait_ms = 120 ms`).
   * Essa separação física elimina completamente *head-of-line blocking* entre tráfego pesado de replicação de dados e *heartbeats* de sub-50 ms do KRaft.
2. **Máquina de Consenso `KRaftController` e Persistência `RaftStorage`**:
   * Suporta tanto **modo fast-path single-node** (quando `controller.quorum.voters` está vazio ou contém apenas o `node.id` local, mantendo 100% de compatibilidade com execuções standalone) quanto **quórum multi-nó** (`FOLLOWER`, `CANDIDATE`, `LEADER`).
   * `RaftStorage` persiste o estado rígido (`currentTerm`, `votedFor`, `snapshotLastIndex`, `snapshotLastTerm`) em `quorum-state.bin` com magic `"KZQS"`, checksum `CRC32C`, `fsync` e `ATOMIC_MOVE`, e codifica entradas Raft em `__cluster_metadata-0` armazenando `[raftIndex: INT64, raftTerm: INT64]` nos 16 bytes da chave de cada `RecordEntry`.
   * Eleições disparam após timeout aleatório sem contato do líder, enviando `Vote` em paralelo aos peers via `Channel` sem reter locks durante I/O de rede. Uma vez eleito, o líder replica entradas e heartbeats via `RaftAppend`, avança `commitIndex` assim que `matchIndex` atinge maioria ($\lfloor N/2 \rfloor + 1$), aplica os registros comitados em `ClusterMetadata` e conclui os `CompletableDeferred` das propostas pendentes.
   * Hierarquia estrita e acíclica de locks (`ClusterMetadata.registrationMutex -> KRaftController.stateMutex -> ClusterMetadata.writeMutex`) garante linearização exata de `CreateTopics` concorrentes sem risco de deadlock.
3. **Snapshots Compactados `.checkpoint` e Transferência `FetchSnapshot`**:
   * Ao acumular `metadata.max.records.between.snapshots` registros aplicados desde o último snapshot (ou sob demanda explícita), o nó exporta a representação mínima `MetadataSnapshot.toCompactedRecords()` para `<log-dir>/__cluster_metadata-0/<20-digit-index>-<10-digit-term>.checkpoint` (formato `"KZS1"` + `CRC32C` Castagnoli via `MetadataSnapshotStore`), poda arquivos `.checkpoint` anteriores e trunca o prefixo já incluído de `__cluster_metadata-0` via `PartitionLogStore.replacePartitionBatches`.
   * Se um follower atrasado solicitar um `nextIndex <= snapshotLastIndex` do líder, o líder envia automaticamente o `.checkpoint` íntegro via `FetchSnapshot` (`ApiKey 59`), permitindo *catch-up* instantâneo do follower.
4. **Liveness de Brokers, Failover Automático de Líder e `ReplicaManager`**:
   * Todos os brokers enviam `BrokerHeartbeat` periódico ao controller líder; quando um broker ultrapassa `brokerSessionTimeoutMs`, o líder marca-o como `fenced`, remove-o do `ISR` de todas as partições afetadas, elege um novo líder dentro do `ISR` sobrevivente incrementando `leader_epoch` e `partition_epoch`, e replica os novos `PartitionRecord`s via KRaft.
   * `ReplicaManager` observa reativamente `clusterMetadata.snapshot`:
     * Para partições onde o nó local é **follower**, inicia uma corrotina estruturada por partição que trunca qualquer cauda não-comitada acima do `highWatermark` conhecido em transições de época e puxa batches do líder via `Fetch v14` (`replica_id = localNodeId`), gravando-os com `PartitionLogStore.appendReplicated` (`preserveBatchBaseOffsets = true`) para preservar paridade exata de offsets com o líder.
     * Para partições onde o nó local é **leader**, rastreia o `LEO` reportado por cada follower nos `Fetch`es recebidos, recalcula monotonicamente `highWatermark = min(LEO dos membros do ISR)`, acorda produtores aguardando `Produce(acks = -1)` (`awaitHighWatermark`) e consumidores em `Fetch` *long polling* (`watchHighWatermarkAdvances`), além de encolher ou expandir dinamicamente o `ISR` via `AlterPartition` conforme `replicaLagTimeMaxMs`.

## Alternativas Consideradas

* **Integrar uma biblioteca Raft externa pesada (ex.: Apache Ratis / Copycat / JRaft)**: descartado porque traria Netty/gRPC e modelos de threads próprios incompatíveis com a arquitetura enxuta em `ktor-network` + Coroutines, além de impedir o reuso direto de `__cluster_metadata-0` no formato nativo `RecordBatch` v2.
* **Multiplexar todas as requisições inter-broker sobre um único socket TCP com leitura/escrita concorrente fora de ordem**: exigiria um despachante assíncrono de correlação de respostas com buffers pendentes ilimitados por conexão; manter duas faixas dedicadas (`CONTROL` e `REPLICATION`) preserva o modelo simples e determinístico de pipeline request-response do protocolo Kafka com isolamento total de latência.

## Consequências

### Positivas
* **Alta disponibilidade real sem dependências externas**: o cluster sobrevive à perda de nós minoritários elegendo novo controller KRaft e novos líderes de partição automaticamente com **zero perda de dados** para escritas confirmadas com `acks = -1`.
* **Partida rápida e disco controlado para metadados**: `ClusterMetadata.initialize()` carrega o `.checkpoint` mais recente validado por `CRC32C` e reproduz apenas o sufixo residual de `__cluster_metadata-0`.
* **Testabilidade multi-nó in-process ultrarrápida**: graças a `--port=0` e `BrokerRuntime.joinQuorum(voters)`, um cluster completo de 3 brokers TCP reais sobe, elege líder, replica dados, executa failover e valida snapshots em poucos segundos dentro da suíte JUnit 5 (`MultiBrokerClusterIntegrationTest`).

### Negativas / Trade-offs
* **Conjunto de votantes do controller estático por configuração (`controller.quorum.voters` / `joinQuorum`)**: reconfiguração dinâmica de membros votantes via consenso conjunto (*joint consensus* / KIP-853) e transferência paginada em múltiplos chunks para snapshots de metadados de várias dezenas de megabytes ficam como extensões futuras caso clusters de grande escala sejam almejados.
