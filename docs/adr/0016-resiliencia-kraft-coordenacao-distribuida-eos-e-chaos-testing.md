# ADR-0016: Resiliência KRaft (KIP-996 Pre-Vote, CheckQuorum e Preferred Leader), Coordenação Multi-Broker Replicada, EOS e Chaos Testing

* **Status**: Aceito
* **Data**: 2026-12-27

## Contexto

Com o motor de armazenamento (`SegmentChannelCache`, Group Commit com `writev`, boot $O(1)$ via `.sum`, auto-cura de *torn writes*) e a borda TCP anti-Slowloris consolidados na `v0.3.0` ([ADR-0015](0015-cache-global-fds-group-commit-e-borda-tcp-resiliente.md)), o cluster multi-broker ainda apresentava quatro lacunas críticas para operação tolerante a falhas em produção (Etapa 3 / `v0.4.0`):

1. **Tempestades de Eleição e Líderes Particionados em KRaft**:
   * Um seguidor isolado por partição assimétrica incrementava `currentTerm` indefinidamente a cada timeout eleitoral e, ao ser reconectado, forçava o líder saudável a renunciar.
   * Um líder isolado da maioria permanecia respondendo temporariamente no papel `LEADER` até que outro nó vencesse uma eleição e o alcançasse, sem mecanismo proativo de *step-down* (`CheckQuorum`).
   * Após recuperações de nós ou reinícios, a liderança das partições permanecia concentrada no segundo réplica do ISR sem retornar automaticamente à réplica preferencial (`replicas.first()`).
2. **Coordenação de Grupos e Transações Sem Roteamento Multi-Broker Real**:
   * `FindCoordinatorApi` retornava o próprio broker conectado e `GroupCoordinator`/`TransactionCoordinator` assumiam topologia estática ou criavam tópicos internos prematuramente durante o boot antes da convergência do quórum.
   * Faltava propagação explícita de `acks = -1` via `ReplicaManager.awaitHighWatermark` nas escritas internas e sinalização diferenciada durante transições de liderança (`COORDINATOR_LOAD_IN_PROGRESS` vs. `NOT_COORDINATOR`).
3. **Ausência de EOS Multi-Broker Ponta a Ponta**:
   * `EndTxn` e `TransactionCoordinator` precisavam enviar marcadores `COMMIT`/`ABORT` remotamente via `WriteTxnMarkers (ApiKey 27, v1)` quando o líder da partição de dados ou de `__consumer_offsets` residia em outro broker, além de suportar `AddOffsetsToTxn (25)` e `TxnOffsetCommit (28)` para fluxos completos `consume-transform-produce` (`sendOffsetsToTransaction`) com `crash recovery`.
4. **Verificação Empírica de Invariantes sob Falhas Injetadas**:
   * Testes funcionais em condições nominais não comprovam a ausência de *split-brain*, regressão de `HW`/`LSO`, perda de registros `acks = -1` ou vazamento `READ_COMMITTED` durante partições assimétricas e quedas no meio de protocolos 2PC.

## Decisão

Implementamos quatro entregas incrementais (T3.1 a T3.4) preservando concorrência estruturada, zero bloqueio de threads e compatibilidade wire com `kafka-clients`:

### 1. Resiliência KRaft: `Pre-Vote` (KIP-996), `CheckQuorum` e Balanceador de Líder Preferencial (T3.1)
* **KIP-996 `Pre-Vote` (`Vote`, `ApiKey 52`, `v0..v1`)**:
  * Estendemos `VoteRequestData` em [`RaftModels.kt`](../../src/main/kotlin/br/com/ocartaxo/kokazero/raft/RaftModels.kt) e [`VoteApi`](../../src/main/kotlin/br/com/ocartaxo/kokazero/api/RaftApis.kt) com `preVote: Boolean` (`v1`), mantendo retrocompatibilidade com `v0`.
  * Em [`KRaftController.executePreVoteRound`](../../src/main/kotlin/br/com/ocartaxo/kokazero/raft/KRaftController.kt), ao expirar o timeout eleitoral, o seguidor entra em `RaftRole.PROSPECTIVE` e consulta a maioria com `preVote = true` e termo hipotético `currentTerm + 1` **sem** incrementar `currentTerm` persistido em `RaftStorage`. Somente após obter quórum de pré-votos e respeitando a janela de *lease* do líder (`now - lastLeaderContactMs >= electionTimeoutRangeMs.first`) o nó avança para `CANDIDATE` e persiste o novo termo.
* **`CheckQuorum` com *Step-Down* Automático**:
  * `KRaftController.checkLeaderQuorumLiveness` verifica continuamente `peerLastAckMs` contra `checkQuorumTimeoutMs` (calculado como `maxOf(electionTimeoutRangeMs.last * 2L, heartbeatIntervalMs * 8L)`), com timeout de RPC `appendRpcTimeoutMs` limitado a `(checkQuorumTimeoutMs / 3L).coerceAtLeast(50L)`. Se `activeVoters < majority`, o líder renuncia imediatamente (`stepDownLocked`) para `FOLLOWER`.
* **Balanceador de Líder Preferencial (`leader.imbalance.check.interval.ms`)**:
  * Configurável via [`BrokerConfig`](../../src/main/kotlin/br/com/ocartaxo/kokazero/config/BrokerConfig.kt) (default `300_000 ms`, env `KAFKA_LEADER_IMBALANCE_CHECK_INTERVAL_MS`, CLI `--leader-imbalance-check-interval-ms`).
  * `KRaftController.runPreferredLeaderBalanceLoop` / `rebalancePreferredLeadersOnce` transfere liderança de volta para `replicas.first()` somente quando a réplica preferencial está `unfenced`, presente em `isr` e ausente de `offlineReplicas`.

### 2. Coordenação Multi-Broker Real e Failover de Coordenadores (T3.2)
* **Criação Lazy Replicada via [`InternalTopicManager`](../../src/main/kotlin/br/com/ocartaxo/kokazero/metadata/InternalTopicManager.kt)**:
  * `__consumer_offsets` (`offsets.topic.replication.factor`, default `3`) e `__transaction_state` (`transaction.state.log.replication.factor`, default `3`) são criados sob demanda na primeira consulta ou operação de coordenação, nunca prematuramente antes do quórum convergir.
  * `resolveEffectiveReplicationFactor` exige pelo menos a maioria do quórum KRaft (`minOf(desiredRf, (voterCount / 2) + 1)`) de brokers vivos, preservando `RF=3` em clusters saudáveis de 3 nós e permitindo operação degradada `RF=2` quando 2 de 3 brokers estão ativos.
* **Roteamento Real em [`FindCoordinatorApi`](../../src/main/kotlin/br/com/ocartaxo/kokazero/api/FindCoordinatorApi.kt)**:
  * Suporta `v3` (single-key) e `v4..v6` (batch `coordinator_keys`), resolvendo a partição por hash do `groupId` / `transactionalId` e retornando o endpoint do líder ativo no `MetadataSnapshot` (ou `COORDINATOR_NOT_AVAILABLE` quando indisponível/fenced).
* **Durabilidade `acks = -1`, Transição Assíncrona e Replay Completo de Grupos**:
  * Escritas internas em [`GroupCoordinator`](../../src/main/kotlin/br/com/ocartaxo/kokazero/coordinator/GroupCoordinator.kt) e [`TransactionCoordinator`](../../src/main/kotlin/br/com/ocartaxo/kokazero/transaction/TransactionCoordinator.kt) aguardam replicação de quórum via `ReplicaManager.awaitHighWatermark`.
  * `reconcileOwnedPartitions` monitora `clusterMetadata.snapshot` de forma reativa: partições em replay respondem `COORDINATOR_LOAD_IN_PROGRESS (14)`, partições não pertencentes ou com `leaderEpoch` obsoleto respondem `NOT_COORDINATOR (16)`.
  * [`ConsumerOffsetsCodec`](../../src/main/kotlin/br/com/ocartaxo/kokazero/coordinator/ConsumerOffsetsCodec.kt) persiste também `GroupMetadataKey (v2)` / `GroupMetadataValue (v3)` no `SyncGroup`/`LeaveGroup`, permitindo reconstrução de geração, protocolo e membros com timeout curto (`REPLAYED_MEMBER_REBALANCE_TIMEOUT_CAP_MS = 500L`) após failover de líder de `__consumer_offsets`.

### 3. EOS Multi-Broker com `WriteTxnMarkers`, `AddOffsetsToTxn` e `TxnOffsetCommit` (T3.3)
* **`WriteTxnMarkers` (`ApiKey 27`, `v1`) sobre `ChannelLane.CONTROL`**:
  * [`WriteTxnMarkersApi`](../../src/main/kotlin/br/com/ocartaxo/kokazero/api/WriteTxnMarkersApi.kt) recebe lotes de marcadores `COMMIT`/`ABORT` nos líderes das partições participantes.
  * `TransactionCoordinator.writeSingleControlMarkerLocally` valida `coordinatorEpoch` por `(partition, producerId)` rejeitando coordenadores obsoletos com `TRANSACTION_COORDINATOR_FENCED (52)`, anexa o *control batch* com `acks = -1` (`ReplicaManager.awaitHighWatermark`) e notifica `GroupCoordinator.onTransactionalMarkerWritten` quando a partição pertence a `__consumer_offsets`.
  * `writeControlMarkersToPartitions` envia `WriteTxnMarkers` via `InterBrokerRpcClient.sendWriteTxnMarkers` (`ChannelLane.CONTROL`) agrupado por líder com backoff exponencial (`MARKER_INITIAL_RETRY_BACKOFF_MS` .. `MARKER_MAX_RETRY_BACKOFF_MS`) até todas as partições confirmarem ou o coordenador perder a propriedade.
* **`AddOffsetsToTxn` (`ApiKey 25`, `v3..v4`) e `TxnOffsetCommit` (`ApiKey 28`, `v3..v4`)**:
  * [`AddOffsetsToTxnApi`](../../src/main/kotlin/br/com/ocartaxo/kokazero/api/AddOffsetsToTxnApi.kt) registra a partição correspondente de `__consumer_offsets` na transação ativa.
  * [`TxnOffsetCommitApi`](../../src/main/kotlin/br/com/ocartaxo/kokazero/api/TxnOffsetCommitApi.kt) e `GroupCoordinator.commitTransactionalOffsets` gravam offsets pendentes (invisíveis ao `OffsetFetch` até o marcador `COMMIT`, descartados no marcador `ABORT`, e reconstruídos no replay após crash).
* **Crash Recovery de Transações Preparadas (`PREPARE_COMMIT` / `PREPARE_ABORT`)**:
  * Ao assumir liderança de uma partição de `__transaction_state`, `TransactionCoordinator.completePendingPreparedTransactionsForPartition` retoma transações em estado `PREPARE_COMMIT`/`PREPARE_ABORT` gravando os marcadores faltantes com o novo `leaderEpoch` como `coordinatorEpoch` e finalizando `COMPLETE_COMMIT`/`COMPLETE_ABORT`. Chamadas `EndTxn` retentadas pelo produtor durante `PREPARE_*` convergem de forma idempotente para o mesmo resultado.

### 4. Chaos Harness & Independent Invariant Checker (T3.4)
* **[`FaultInjectingRpcTransport`](../../src/test/kotlin/br/com/ocartaxo/kokazero/chaos/FaultInjectingRpcTransport.kt)**: implementa `InterBrokerRpcInterceptor` com seed determinística (`0x4b4f4b41000304`), bloqueio direcional assimétrico (`blockDirection`, `isolateNode`, `partition`), drop probabilístico/contado por `ApiKey`, hooks determinísticos (`onApiKeyIntercept`) e jitter de latência.
* **[`ClusterInvariantChecker`](../../src/test/kotlin/br/com/ocartaxo/kokazero/chaos/ClusterInvariantChecker.kt)**: amostrador assíncrono contínuo + auditor pós-recuperação verificando 4 invariantes independentes:
  1. `<= 1` líder KRaft por termo (`SINGLE_LEADER_PER_TERM`).
  2. Monotonicidade e limites de watermarks (`LSO <= HW <= LEO`, `HW_MONOTONICITY`, `LSO_MONOTONICITY`).
  3. Zero perda de registros confirmados com `acks = -1` nos logs dos líderes ativos (`ACKS_ALL_DURABILITY`).
  4. Zero vazamento de transações abortadas e zero duplicação de chaves sob `KafkaConsumer` oficial com `isolation.level = read_committed` (`READ_COMMITTED_LEAK`, `READ_COMMITTED_DUPLICATE`, `READ_COMMITTED_MISSING`).

## Evidências Verificadas (`ChaosClusterFaultInjectionTest` e Suítes Multi-Broker)

Executado com `./gradlew check installDist distTar distZip --no-daemon` (**132 testes em 41 suítes**, `0` falhas, `0` skips) e `ChaosClusterFaultInjectionTest`:

| Cenário Chaos | Seed | Amostras | Verificações `HW/LSO` | RPCs Interceptadas / Dropadas | Registros Verificados (`acks=-1` / `READ_COMMITTED`) | Violações |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `S1-AsymmetricPartition` | `0x4b4f4b41000304` | `108` | `335` | `538` / `146` (`145` partição, `5%` `RAFT_APPEND`) | `35` / — | **`0`** |
| `S2-CrashBetweenPrepareAndCompleteCommit` | `0x4b4f4b41000305` | `51` | `127` | `239` / `1` (`WRITE_TXN_MARKERS=1`) | `5` / `5` (`+1` abortada filtrada) | **`0`** |
| `S3-FailoverDuringTxnOffsetCommit` | `0x4b4f4b41000306` | `76` | `195` | `313` / `0` (kill do GC líder em voo) | `6` / `6` (`offset=6` preservado) | **`0`** |

Complementado pelas suítes caixa-preta com `kafka-clients:3.9.0`:
* `KRaftResilienceTest` (3 testes): isolamento sem inflação de `currentTerm`, *step-down* via `CheckQuorum` e rebalanceamento para líder preferencial apenas se `unfenced` e no `ISR`.
* `MultiBrokerCoordinatorIntegrationTest` (2 testes): commit com `commitSync()` + kill imediato do líder de `__consumer_offsets` sem perda de offsets + respostas `NOT_COORDINATOR (16)` e `COORDINATOR_LOAD_IN_PROGRESS (14)`.
* `MultiBrokerEosIntegrationTest` (2 testes): anúncio das **24 APIs** em `ApiVersions`, fluxo `consume-transform-produce` distribuído nos 3 brokers com `READ_COMMITTED` e fencing de `coordinator_epoch` obsoleto (`TRANSACTION_COORDINATOR_FENCED = 52`).

## Alternativas Consideradas

* **Usar `Raft` clássico sem `Pre-Vote` apenas aumentando timeouts eleitorais**: descartado porque apenas atrasaria, sem eliminar, a disrupção de termos causada por um seguidor particionado ao reconectar.
* **Criar `__consumer_offsets` e `__transaction_state` no `initialize()` de cada broker**: descartado porque, antes de `joinQuorum` / registro de todos os peers no KRaft, a criação cairia para `RF=1` sem redundância. A criação *lazy* via `InternalTopicManager` com barreira de maioria garante `RF=3` em clusters de 3 nós.
* **Testar falhas via mocks de `KRaftController`/`TransactionCoordinator`**: descartado porque condições de corrida entre sockets reais, `ChannelLane.CONTROL`, failover de líder e clientes `kafka-clients` só emergem em cluster real sob `FaultInjectingRpcTransport`.

## Consequências

### Positivas
* Cluster KRaft resistente a partições assimétricas (sem *term inflation* nem líderes zumbis) e capaz de reconvergir liderança para réplicas preferenciais.
* Coordenação de Consumer Groups e Transações *Exactly-Once* verdadeiramente distribuída nos 3 brokers com failover automático, `acks = -1` e isolamento `READ_COMMITTED` comprovados por verificador independente de invariantes.

### Negativas / Trade-offs
* **Custo adicional de persistência por rebalanceamento**: `SyncGroup` passa a gravar `GroupMetadata` (v2/v3) em `__consumer_offsets` com `acks = -1`, adicionando latência de replicação no caminho de controle de rebalanceamento em troca de sobrevivência do estado do grupo após queda do coordenador.
* **Timeout reduzido para membros replayed pós-failover (`500 ms`)**: evita que um failover de coordenador bloqueie o primeiro rebalanceamento pelo `maxRebalanceTimeoutMs` inteiro caso membros antigos ainda não tenham reconectado, podendo disparar um rebalanceamento extra rápido se algum membro demorar mais que `500 ms` para reenviar `JoinGroup`.
