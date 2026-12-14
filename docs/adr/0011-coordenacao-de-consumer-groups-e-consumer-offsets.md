# ADR-0011: Coordenação de Consumer Groups e Tópico Interno `__consumer_offsets`

* **Status**: Aceito
* **Data**: 2026-12-14

## Contexto

Consumidores Apache Kafka reais raramente operam apenas com `Fetch` isolado: em produção, múltiplas instâncias cooperam dentro de um **Consumer Group** para dividir dinamicamente as partições de um ou mais tópicos, detectar falhas de membros por *heartbeat* e persistir o progresso de leitura (`committed offsets`) de modo durável.

Para suportar grupos de consumidores compatíveis com o protocolo clássico de coordenação do Kafka (bem como clientes modernos que utilizam `FindCoordinator v3–v6` e `OffsetCommit`/`OffsetFetch` flexíveis), o **KoKa Zero** precisava implementar:
1. A máquina de estados completa do grupo (`Empty`, `PreparingRebalance`, `CompletingRebalance`, `Stable`, `Dead`) sem usar threads bloqueantes nem locks globais entre grupos distintos.
2. O protocolo de barreira cooperativa de `JoinGroup` e `SyncGroup`, onde os membros suspendem aguardando a chegada dos demais participantes ou do plano de atribuição do líder eleito do grupo.
3. Persistência durável e compactável dos commits de offset no tópico interno `__consumer_offsets`, sobrevivendo a reinícios completos do broker.

## Decisão

Criamos o pacote `br.com.ocartaxo.kokazero.coordinator` (`GroupCoordinator`, `GroupModels`, `ConsumerOffsetsCodec`) e sete novos handlers `suspend` no pacote `api`:

1. **Conjunto completo de APIs de Coordenação de Grupos**:
   * `FindCoordinator` (`ApiKey 10`, `v3–v6`, suportando lookup individual e em lote `coordinator_keys` para `GROUP = 0` e `TRANSACTION = 1`).
   * `JoinGroup` (`ApiKey 11`, `v6–v9`, incluindo suporte ao handshake KIP-394 `MEMBER_ID_REQUIRED = 79` quando aplicável e `group_instance_id` estático com fencing `FENCED_INSTANCE_ID = 82`).
   * `SyncGroup` (`ApiKey 14`, `v4–v5`), `Heartbeat` (`ApiKey 12`, `v4`), `LeaveGroup` (`ApiKey 13`, `v4–v5`, single e batch), `OffsetCommit` (`ApiKey 8`, `v8–v9`) e `OffsetFetch` (`ApiKey 9`, `v6–v9`, single e multi-grupo).
2. **Concorrência granular por `GroupId` e barreiras baseadas em `CompletableDeferred`**:
   * `GroupCoordinator` mantém `ConcurrentHashMap<GroupId, GroupRuntimeState>`, onde cada grupo possui seu próprio `Mutex` de corrotina. Operações no `group-a` nunca bloqueiam nem disputam lock com o `group-b`.
   * Durante `PreparingRebalance`, cada membro que envia `JoinGroup` registra um `CompletableDeferred<JoinGroupOutcome>` em `GroupRuntimeState`, libera o `Mutex` do grupo e **suspende cooperativamente** fora do lock até que todos os membros conhecidos se juntem ou o timer estruturado de rebalanceamento (`rebalanceTimeoutMs` / `group.initial.rebalance.delay.ms`) dispare a transição para `CompletingRebalance`.
   * Na transição, o coordenador elege o protocolo comum por votação majoritária (rejeitando protocolos incompatíveis com `INCONSISTENT_GROUP_PROTOCOL = 23`), incrementa `generationId`, designa o líder do grupo e entrega a lista completa de metadados dos membros exclusivamente ao líder.
   * Em `CompletingRebalance`, seguidores que chamam `SyncGroup` aguardam via `CompletableDeferred<SyncGroupOutcome>` até que o líder envie as atribuições serializadas, recebendo sua fatia exata.
3. **Expiração estruturada de sessão por `Heartbeat`**:
   * Uma corrotina filha periódica sob o escopo estruturado do broker varre os membros ativos usando o `Clock` injetável; membros cujo último `Heartbeat` exceda `sessionTimeoutMs` (validado entre `group.min.session.timeout.ms` e `group.max.session.timeout.ms`) são removidos e disparam automaticamente um novo rebalanceamento (`REBALANCE_IN_PROGRESS = 27` nos próximos heartbeats dos membros sobreviventes).
4. **Persistência durável em `__consumer_offsets` com *Log Compaction***:
   * No bootstrap, `GroupCoordinator.initialize()` provisiona (ou recupera) o tópico interno `__consumer_offsets` com `offsets.topic.num.partitions` partições (default `16`), roteando cada grupo deterministicamente por `abs(groupId.hashCode()) % numPartitions`.
   * `ConsumerOffsetsCodec` serializa chaves binárias `(version = 1, groupId, topic, partition)` e valores `(version = 3, offset, leaderEpoch, metadata, commitTimestampMs)` (ou `value = null` como *tombstone*).
   * `LogCleaner` aplica `CleanupPolicy.COMPACT` automaticamente a `__consumer_offsets` ([ADR-0009](0009-retencao-e-log-compaction-assincrono.md)), mantendo o replay de inicialização enxuto mesmo após milhões de commits de offset.

## Alternativas Consideradas

* **Lock global único no `GroupCoordinator`**: descartado porque rebalances com timeouts longos ou commits síncronos em disco de um grupo degradariam todos os demais grupos hospedados no broker.
* **Armazenar offsets apenas em memória ou em banco SQLite separado**: descartado porque violaria a arquitetura nativa *log-centric* do Kafka; persistir em `__consumer_offsets` via `PartitionLogStore` herda `CRC32C`, índices esparsos, compactação por chave e replicação entre brokers gratuitamente.

## Consequências

### Positivas
* **Ciclo completo de Consumer Groups funcional**: múltiplos consumidores conseguem descobrir o coordenador, negociar atribuição de partições, manter sessão viva por heartbeat, comitar offsets e retomar exatamente do último offset confirmado após restart do broker.
* **Zero threads bloqueadas durante rebalanceamentos**: centenas de consumidores aguardando barreiras `JoinGroup`/`SyncGroup` ocupam apenas objetos leves de continuação na heap.

### Negativas / Trade-offs
* **Foco no protocolo clássico de grupo (`JoinGroup`/`SyncGroup`)**: o novo protocolo de rebalanceamento server-side KIP-848 (`ConsumerGroupHeartbeat`, API Key 68) ainda não está incluído, pois a ampla maioria dos clientes e bibliotecas do ecossistema Kafka suporta e negocia nativamente o protocolo clássico `v6–v9` / `v4–v5`.
