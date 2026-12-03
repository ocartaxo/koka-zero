# ADR-0006: Estratégia de Testes Orientada ao Contrato Binário e Observabilidade RED/USE

* **Status**: Aceito
* **Data**: 2026-12-03

## Contexto

Em um broker de mensageria binário e concorrente, testes baseados em mocks excessivos geram falsa confiança: um mock pode passar mesmo que um campo `INT32` esteja deslocado em 2 bytes no fio ou que uma condição de corrida ocorra sob 16 produtores simultâneos. Da mesma forma, testes assíncronos que dependem de portas fixas (`9092`) ou `Thread.sleep(...)` arbitrário tornam a suíte lenta e instável (*flaky*).

No aspecto operacional, o broker também precisa oferecer visibilidade clara de taxa, erros e latência por API, bem como saturação de conexões e volume de I/O, sem acoplar agentes pesados de telemetria ao binário standalone.

## Decisão

Adotamos uma pirâmide de **64 testes automatizados** focada em contrato binário real e concorrência determinística, aliada a observabilidade assíncrona nativa em `br.com.ocartaxo.kokazero.observability`:

1. **Testes em três níveis complementares sem mocks frágeis**:
   * **Unidade de Protocolo, Storage e Metadados** (`BinaryCodecTest`, `HeadersAndEnumsTest`, `Crc32cTest`, `PartitionLogStoreTest`, `ClusterMetadataTest`, `BrokerConfigTest`, `BrokerMetricsTest`): validam invariantes byte-a-byte, corrupção de CRC/magic, limites anti-OOM e concorrência usando `runTest` (`kotlinx-coroutines-test`) e diretórios isolados `@TempDir` do JUnit 5.
   * **Contrato Binário de APIs em Memória** (`ApiVersionsApiTest`, `CreateTopicsApiTest`, `MetadataApiTest`, `DescribeTopicPartitionsApiTest`, `ProduceApiTest`, `FetchApiTest`, `RequestRouterTest`): exercitam diretamente o método `suspend handle(header, reader)` com payloads binários reais e validam `reader.remaining == 0` ao decodificar cada resposta.
   * **Integração TCP Concorrente e Durabilidade End-to-End** (`KafkaServerIntegrationTest`, `DescribeTopicPartitionsIntegrationTest`, `TopicManagementIntegrationTest`, `ProduceIntegrationTest`, `FetchIntegrationTest`, `BrokerEndToEndIntegrationTest`): sobem instâncias reais de `BrokerRuntime` em **portas efêmeras (`--port=0`)**, executam clientes concorrentes com `async(Dispatchers.IO)` + `awaitAll()` sobre sockets reais e validam **shutdown + restart completo do broker** sobre o mesmo diretório de segmentos.
2. **Observabilidade lock-free seguindo os métodos RED e USE**:
   * **RED por `ApiKey`** (`ApiRedSnapshot` em `BrokerMetrics`): `RequestRouter` mede a duração monotônica (`System.nanoTime()`) de cada requisição e contabiliza `requests`, `errors` (incluindo `UNSUPPORTED_VERSION`, exceções e respostas com `ApiResponse.hasError == true`) e latências média/máxima usando `LongAdder` e `AtomicLong.accumulateAndGet`.
   * **USE de Recursos** (`UseMetricsSnapshot` em `BrokerMetrics`): `KafkaServer` e `PartitionLogStore` contabilizam `activeConnections` (com decremento garantido em `finally` sob `NonCancellable`), `peakConnections`, `totalConnectionsAccepted`, `bytesRead`, `bytesWritten`, `protocolErrors`, `storageBytesAppended` e `storageBytesRead`.
   * **Reporter Periódico Estruturado** (`MetricsReporter`): corrotina filha lançada no `serverScope` de `KafkaServer` (configurável via `metrics.report.interval.ms`), testada deterministicamente com relógio virtual (`advanceTimeBy`) em `BrokerMetricsTest` e cancelada automaticamente no `stop()`.

## Alternativas Consideradas

* **Uso de bibliotecas de mocking (MockK / Mockito) para isolar `PartitionLogStore` e `ClusterMetadata` nos testes de API**: descartado porque instanciar `PartitionLogStore(@TempDir)` e `ClusterMetadata` reais leva poucos milissegundos e valida de ponta a ponta a integração real com `RecordBatchCodec` e `CRC32C`.
* **Dependência obrigatória de Micrometer + servidor HTTP Prometheus para métricas**: descartada para manter o binário enxuto e livre de portas HTTP extras; `BrokerMetricsSnapshot` fornece dados imutáveis prontos tanto para logging estruturado periódico quanto para futura exposição JMX/OpenTelemetry se desejado.

## Consequências

### Positivas
* **Execução rápida e 100% reprodutível**: toda a suíte de 64 testes compila e executa em poucos segundos com zero conflitos de porta e zero *flakiness*.
* **Baixíssimo overhead de telemetria**: `LongAdder` evita contenção de CAS entre múltiplas threads de I/O sob alta taxa de requisições, e o snapshot final é emitido automaticamente no log de *graceful shutdown* do broker.

### Negativas / Trade-offs
* **Latência agregada (média e máxima) sem histogramas de percentis (`p95`/`p99`)**: optamos por `LongAdder` + `AtomicLong` para manter memória constante e zero dependências externas (como `HdrHistogram`), deixando percentis exatos como extensão futura caso necessário.
