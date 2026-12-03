# ADR-0002: Concorrência Estruturada com Coroutines e `ktor-network`

* **Status**: Aceito
* **Data**: 2026-12-03

## Contexto

Clientes Kafka mantêm conexões TCP persistentes com *pipelining* de múltiplas requisições por conexão e abrem diversas conexões simultâneas (produtores, consumidores e clientes administrativos). Um modelo clássico *thread-per-connection* com sockets bloqueantes desperdiça memória de pilha de threads do SO sob centenas de conexões ociosas, enquanto NIO puro baseado em callbacks (`java.nio.channels.Selector` manual) fragmenta o fluxo de controle e torna o tratamento de erros e fechamento de recursos propenso a vazamentos.

Era essencial também garantir duas propriedades operacionais rigorosas:
1. Um cliente malicioso ou defeituoso (que envie bytes truncados ou tamanho de frame inválido) jamais pode derrubar conexões vizinhas nem cancelar o loop de aceitação do servidor.
2. O encerramento do broker (`shutdown()`) deve cancelar todas as conexões ativas, tarefas de telemetria e descritores de socket de maneira determinística, sem deixar corrotinas órfãs.

## Decisão

Adotamos **Concorrência Estruturada com `kotlinx-coroutines-core`** combinada a **`ktor-network`** em `KafkaServer` e `BrokerRuntime`:

1. **Hierarquia explícita de `CoroutineScope` e `SupervisorJob`**:
   * `BrokerRuntime` cria um escopo raiz `CoroutineScope(SupervisorJob() + dispatcher + CoroutineName("koka-broker-${config.brokerId}"))`, restringindo `runBlocking` exclusivamente à fronteira `main` (e ao shutdown hook da JVM) em `App.kt`.
   * `KafkaServer` instancia `serverSupervisor = SupervisorJob(parentJob)` como filho do escopo raiz e lança:
     * `acceptJob` (`koka-accept-loop-<id>`) executando `boundSocket.accept()`.
     * Uma corrotina filha independente (`koka-conn-<connId>`) em `serverScope` para cada cliente aceito (`handleClient`).
     * `metricsReporterJob` (`koka-metrics-reporter-<id>`) dentro do mesmo `serverScope`.
   * Graças ao `SupervisorJob`, qualquer falha em `koka-conn-N` fica estritamente confinada àquela conexão.
2. **I/O TCP suspenso com `ActorSelectorManager` e canais Ktor**:
   * `KafkaServer.start()` vincula `aSocket(ActorSelectorManager(ioDispatcher)).tcp().bind(...)`.
   * Cada conexão consome `ByteReadChannel` e `ByteWriteChannel` (`autoFlush = false`) em loop sequencial suspenso: `input.awaitContent(1)` detecta EOF limpo entre frames sem lançar exceções espúrias; `input.readInt()` + `input.readFully(...)` reconstroem frames TCP fragmentados sem bloquear carrier threads; `output.writeFully(...)` + `output.flush()` enviam o frame de resposta completo.
3. **Preservação estrita de `CancellationException` e limpeza com `NonCancellable`**:
   * Todos os blocos `try/catch` em `KafkaServer`, `RequestRouter` e APIs capturam e relançam `CancellationException` explicitamente antes de qualquer `catch (e: Exception)`.
   * No bloco `finally` de `handleClient` e em `KafkaServer.stop()`, o fechamento de canais, sockets, `serverSupervisor.cancelAndJoin()` e `selectorManager.close()` roda dentro de `withContext(NonCancellable)` para garantir liberação determinística mesmo durante cancelamento ativo.

## Alternativas Consideradas

* **Java 21 Virtual Threads (`Executors.newVirtualThreadPerTaskExecutor()`) com `java.net.ServerSocket` bloqueante**: embora viável na JVM 21, perderíamos a integração nativa com primitivas assíncronas do Kotlin (`StateFlow`, `Mutex` não-bloqueante, `kotlinx-coroutines-test` com relógio virtual e hierarquia declarativa `SupervisorJob`).
* **Netty puro**: altíssima performance, porém introduz modelo de eventos imperativo (`ChannelInboundHandlerAdapter`), contagem manual de referência (`ByteBuf`) e complexidade desproporcional ao objetivo de um broker Kotlin idiomático e enxuto.
* **NIO `Selector` manual**: alta propensão a bugs sutis de estado parcial de leitura/escrita e *wakeup storms*, já resolvidos e testados em `ActorSelectorManager` do `ktor-network`.

## Consequências

### Positivas
* **Alta densidade de conexões com código sequencial legível**: `handleClient` lê-se como código imperativo linear enquanto suspende de forma cooperativa sem prender threads de SO.
* **Isolamento total de falhas**: validado em `KafkaServerIntegrationTest`, onde conexões enviando tamanhos negativos/acima de `maxRequestBytes` ou cabeçalhos corrompidos são encerradas individualmente enquanto clientes concorrentes continuam operando sem interrupção.
* **Zero vazamento de corrotinas ou sockets no shutdown**: `serverSupervisor.cancelAndJoin()` aguarda a execução de todos os blocos `finally` (incluindo decremento de `activeConnections` em `BrokerMetrics`) antes de encerrar o `SelectorManager`.

### Negativas / Trade-offs
* **Alocação de `ByteArray(messageSize)` por requisição**: como `ByteReadChannel` lê o frame para um buffer de requisição dedicado, há pressão moderada sobre o GC em cargas extremas quando comparado a pooling off-heap (mitigada pelo teto estrito `maxRequestBytes` e pela eficiência do coletor G1/ZGC na JVM 21 para objetos de curta duração).
* **Disciplina obrigatória com `CancellationException`**: desenvolvedores que estenderem handlers precisam manter a regra de jamais engolir `CancellationException` em capturas genéricas.
