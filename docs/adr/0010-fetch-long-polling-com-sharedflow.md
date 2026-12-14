# ADR-0010: Long Polling Cooperativo em `Fetch` com `SharedFlow` (`max_wait_ms` e `min_bytes`)

* **Status**: Aceito
* **Data**: 2026-12-14

## Contexto

No protocolo Apache Kafka, consumidores e réplicas follower evitam *busy-polling* enviando em cada requisição `Fetch` (`v13–v16`) dois parâmetros de controle de espera:
* `min_bytes`: quantidade mínima acumulada de bytes de `RecordBatch` desejada antes que o broker responda.
* `max_wait_ms`: tempo máximo que o broker pode reter a requisição aguardando novos dados chegarem caso o total disponível inicialmente seja inferior a `min_bytes`.

Em brokers tradicionais baseados em threads ou seletores Java NIO manuais (como o *Purgatory* `DelayedOperationPurgatory` + *Timing Wheels* do Apache Kafka), implementar *long polling* exige estruturas complexas de filas temporizadas, callbacks sincronizados e cuidado extremo contra condições de corrida (*lost wakeups*) entre um `Produce` recém-concluído e o registro da operação pendente.

No **KoKa Zero**, onde cada conexão TCP já executa dentro de uma corrotina estruturada leve ([ADR-0002](0002-concorrencia-estruturada-com-coroutines-e-ktor-network.md)), precisávamos entregar *long polling* real com **latência zero no fast-path**, imunidade a *lost wakeups* e cancelamento limpo imediato em desconexões ou *graceful shutdown*.

## Decisão

Implementamos um barramento reativo por partição baseado em `MutableSharedFlow` e suspensão cooperativa em `FetchApi`, `PartitionLogStore`, `TransactionCoordinator` e `ReplicaManager`:

1. **Fast-path sem alocação nem suspensão desnecessária**:
   * `FetchApi.handle` executa primeiro uma passagem imediata (`executeFetchPass`).
   * A requisição responde imediatamente (zero overhead de agendamento) se qualquer uma das condições ocorrer: `totalBytesRead >= minBytes`, `minBytes <= 0`, `maxWaitMs <= 0`, ocorrência de qualquer erro de partição (ex.: `UNKNOWN_TOPIC_ID`, `OFFSET_OUT_OF_RANGE`, `NOT_LEADER_OR_FOLLOWER`) ou se o orçamento de bytes (`max_bytes` / `partition_max_bytes`) já tiver impedido a leitura de batches maiores disponíveis em disco (`!canReadMoreBytes`).
2. **Notificações não-bloqueantes por partição via `MutableSharedFlow`**:
   * Cada `PartitionState` em `PartitionLogStore` mantém um `appendNotifications = MutableSharedFlow<LogOffset>(replay = 0, extraBufferCapacity = 1, onBufferOverflow = BufferOverflow.DROP_OLDEST)`.
   * Ao concluir `append` (após publicar os segmentos atualizados e avançar `recoveredNextOffset`), o escritor emite `tryEmit(LogOffset(prepared.nextOffset))` — operação `O(1)`, sem suspensão e sem contenção.
3. **Eliminação de *lost wakeups* com verificação em `onSubscription`**:
   * Para impedir que um `Produce` ocorra na janela entre a leitura inicial do `Fetch` e a inscrição no `SharedFlow`, `PartitionLogStore.watchAppends(watchedOffsets)` registra um bloco `.onSubscription { ... }` em cada partição monitorada que relê `recoveredNextOffset` e emite imediatamente caso `currentOffset > observedNextOffset`.
4. **Integração multi-fonte para `READ_COMMITTED` e Replicação Multi-Broker**:
   * Para consumidores `READ_COMMITTED` (`isolation_level = 1`), `FetchApi` combina via `merge(...)` o fluxo de novos appends com `TransactionCoordinator.watchLsoAdvances(...)` (que notifica quando `EndTxn` destrava o *Last Stable Offset*).
   * Em clusters multi-broker (`replicaId == -1`), consumidores leem apenas até o `committedHighWatermark`; portanto, `FetchApi` também mescla `ReplicaManager.watchHighWatermarkAdvances(...)`, acordando o consumidor assim que as réplicas do `ISR` confirmam o batch, enquanto réplicas follower (`replicaId >= 0`) acordam diretamente no avanço do `LEO` local do líder.
5. **Loop cooperativo com orçamento de tempo monotônico**:
   * `FetchApi` calcula `deadlineNanos = System.nanoTime() + maxWaitMs * 1_000_000L` e suspende dentro de `withTimeoutOrNull(remainingMs) { mergedWakeups.first() }`.
   * A cada sinalização, reexecuta `executeFetchPass` até acumular `totalBytesRead >= minBytes` ou esgotar `max_wait_ms`, respeitando instantaneamente `CancellationException` se o socket fechar ou o broker iniciar `shutdown()`.

## Alternativas Consideradas

* **Polling interno com `delay(10)` dentro de `FetchApi`**: descartado porque introduziria latência artificial de até 10 ms em todo consumo em tempo real e desperdiçaria ciclos de CPU revarrendo partições ociosas.
* **Estrutura global de *Timing Wheel* / `DelayedFetchPurgatory` inspirada no Kafka Scala**: descartada porque as primitivas nativas de `kotlinx.coroutines` (`withTimeoutOrNull`, `MutableSharedFlow`, `merge` e cancelamento estruturado da árvore de `Job`s) já resolvem temporização e limpeza de recursos com muito menos código e menor propensão a vazamentos de memória.

## Consequências

### Positivas
* **Despertar sub-milissegundo**: assim que um `Produce` (ou avanço de `LSO` / `High Watermark`) ocorre, consumidores suspensos na partição são retomados imediatamente e acumulam batches até atingir `min_bytes`.
* **Zero vazamento de corrotinas**: desconexão TCP ou `BrokerRuntime.shutdown()` cancela o escopo da conexão, desregistrando instantaneamente todos os coletores dos `SharedFlow`s.
* **Determinismo em testes com relógio virtual**: por usar `withTimeoutOrNull` das corrotinas, os testes validam expiração exata de `max_wait_ms` com `kotlinx-coroutines-test` (`runTest` + `StandardTestDispatcher`).

### Negativas / Trade-offs
* **Releitura idempotente em acúmulos incrementais**: quando `min_bytes` exige múltiplos `Produce`s pequenos espaçados dentro de `max_wait_ms`, `executeFetchPass` relê as fatias da partição via *OS page cache* até atingir `min_bytes`, privilegiando simplicidade e *zero state* intermediário por requisição.
