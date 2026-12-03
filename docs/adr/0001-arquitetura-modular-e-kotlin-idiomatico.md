# ADR-0001: Arquitetura Modular e Kotlin Idiomático

* **Status**: Aceito
* **Data**: 2026-12-03

## Contexto

Um broker compatível com o Kafka Wire Protocol precisa lidar simultaneamente com framing TCP binário, múltiplas versões de cabeçalhos e esquemas de API, catálogo de metadados de tópicos/partições, persistência sequencial em disco e telemetria operacional. Em implementações ad-hoc ou acopladas a frameworks pesados de injeção de dependência, detalhes de baixo nível (como offsets de `ByteArray`, `FileChannel` ou `ByteReadChannel`) facilmente vazam para a lógica de negócio das APIs, dificultando evolução incremental e testes unitários rápidos.

Além disso, identificadores numéricos primitivos (`Int` para `correlationId` e `partitionIndex`, `Long` para `offset`, `String` para nomes de tópicos) são propensos a erros acidentais de ordem de parâmetros e estados nulos ambíguos.

## Decisão

Estruturamos o **KoKa Zero** como um módulo Gradle único e enxuto em Kotlin 2.2.0 visando **JVM 21**, organizado em fronteiras estritas sob o pacote `br.com.ocartaxo.kokazero`:

1. **Separação de responsabilidades em 7 pacotes coesos**:
   * `config` (`BrokerConfig`): configuração imutável com precedência determinística (`Defaults < server.properties < Variáveis de Ambiente < CLI`) e validação *fail-fast* em `init`.
   * `protocol` (`ApiKey`, `ErrorCode`, `BinaryReader`, `BinaryWriter`, `RequestHeader`, `ResponseHeader`, `Crc32c`, `ProtocolTypes`): primitivos binários big-endian e cabeçalhos sem acoplamento a sockets ou disco.
   * `broker` (`KafkaServer`, `RequestRouter`): transporte TCP assíncrono e despacho `suspend` desacoplado por `ApiKey`.
   * `api` (`ApiHandler`, `ApiResponse`, `ApiVersionsApi`, `CreateTopicsApi`, `MetadataApi`, `DescribeTopicPartitionsApi`, `ProduceApi`, `FetchApi`): handlers `suspend` coesos por chave do protocolo.
   * `metadata` (`ClusterMetadata`, `MetadataRecordCodec`, `MetadataSnapshot`, `TopicMetadata`, `PartitionMetadata`): catálogo durável e visão imutável em memória.
   * `storage` (`PartitionLogStore`, `RecordBatchCodec`, `StorageTypes`, `TopicValidator`): motor append-only de segmentos `RecordBatch` v2.
   * `observability` (`BrokerMetrics`, `MetricsReporter`): métricas RED/USE lock-free e reporter periódico em corrotina.
2. **Injeção de dependências explícita via construtor**:
   * `App.kt` (`BrokerRuntime.bootstrap`) atua como único *composition root*, instanciando e conectando `BrokerConfig`, `BrokerMetrics`, `PartitionLogStore`, `ClusterMetadata`, `RequestRouter` e `KafkaServer` sem containers de reflexão, singletons mutáveis ou setters pós-construção.
3. **Modelagem forte de domínio em Kotlin idiomático**:
   * `@JvmInline value class` sem overhead de alocação em runtime para `CorrelationId`, `TopicName`, `PartitionId` e `LogOffset`.
   * `sealed interface` para hierarquias fechadas verificadas exaustivamente pelo compilador (`ResponseHeader.V0` / `ResponseHeader.V1` e `MetadataRecord.TopicRecord` / `PartitionRecord` / `UnknownMetadataRecord`).
   * `enum class` tipados para `ApiKey` e `ErrorCode`.
   * Encapsulamento defensivo de `ByteArray` em tipos de valor/transporte (`TaggedField` e `LogReadResult`), implementando cópia defensiva e igualdade estrutural via `contentEquals` / `contentHashCode`.
   * Zero uso do operador `!!`, zero `GlobalScope` e zero `println` em produção (logging estruturado lazy via `kotlin-logging` + Logback).
4. **Stack minimalista do ecossistema Kotlin**:
   * Uso exclusivo de `kotlinx-coroutines-core`, `ktor-network` e `kotlin-logging` + `logback-classic` em runtime, gerenciados via Version Catalog (`gradle/libs.versions.toml`).

## Alternativas Consideradas

* **Frameworks completos (Spring Boot, Micronaut ou Ktor HTTP Server + plugins DI)**: descartados por adicionarem tempo de inicialização, reflexão/proxies desnecessários e abstrações voltadas a HTTP/REST que não agregam valor a um protocolo binário customizado sobre TCP puro.
* **Uso de tipos primitivos puros (`Int`, `Long`, `String`) em todas as assinaturas internas**: descartado porque aumenta o risco de confundir `partitionIndex` com `leaderId` ou `fetchOffset` com `maxBytes`, enquanto `@JvmInline value class` entrega segurança estática sem custo de boxing no caminho comum.
* **Projeto multi-módulo Gradle separado por camada**: descartado para manter build rápido e navegação direta em um broker standalone coeso, preservando isolamento lógico via pacotes e visibilidade `private`/`internal`.

## Consequências

### Positivas
* **Testabilidade imediata**: qualquer `ApiHandler` (como `ProduceApi` ou `FetchApi`) pode ser exercitado em milissegundos passando um `BinaryReader` em memória, sem abrir sockets TCP.
* **Inicialização instantânea e baixo consumo de memória**: ausência de escaneamento de classpath em tempo de execução.
* **Segurança de tipos e manutenção previsível**: o compilador impede desvios de contrato em `when` sobre `ResponseHeader` e `MetadataRecord`, e `RequestRouter.withDefaultApiVersions` sincroniza automaticamente as APIs registradas com o anúncio do `ApiVersionsApi`.

### Negativas / Trade-offs
* **Wiring manual no `BrokerRuntime`**: adicionar novos componentes exige conectar explicitamente suas dependências em `App.kt` (custo intencionalmente baixo e transparente dado o escopo focado do broker).
* **Conversão explícita na fronteira binária**: ao ler/escrever no fio, é necessário embrulhar/desembrulhar `value class` (`TopicName(rawName)`, `offset.value`), trocando mínima verbosidade por clareza semântica.
