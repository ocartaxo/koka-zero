# Architecture Decision Records (ADRs) — KoKa Zero

Este diretório registra as principais decisões arquiteturais tomadas na construção do **KoKa Zero**, uma réplica funcional e autônoma do broker Apache Kafka escrita do zero em **Kotlin 2.2.0 (JVM 21)** com abordagem **Coroutines-First**.

Todos os registros seguem o formato **MADR / Michael Nygard** (*Status*, *Data*, *Contexto*, *Decisão*, *Alternativas Consideradas* e *Consequências / Trade-offs*) e refletem fielmente as classes e mecanismos presentes em `../src/main/kotlin/br/com/ocartaxo/kokazero`.

## Índice de Decisões

| ADR | Título | Status | Resumo Técnico |
| :--- | :--- | :---: | :--- |
| [ADR-0001](adr/0001-arquitetura-modular-e-kotlin-idiomatico.md) | Arquitetura Modular e Kotlin Idiomático | Aceito | Separação em 7 pacotes sob `br.com.ocartaxo.kokazero`, DI via construtor em `BrokerRuntime`, `value class`, `sealed interface`, imutabilidade e stack enxuta. |
| [ADR-0002](adr/0002-concorrencia-estruturada-com-coroutines-e-ktor-network.md) | Concorrência Estruturada com Coroutines e `ktor-network` | Aceito | Servidor TCP assíncrono em `KafkaServer` com `ActorSelectorManager`, `SupervisorJob`, cancelamento cooperativo e *graceful shutdown* sob `NonCancellable`. |
| [ADR-0003](adr/0003-codec-binario-e-programacao-defensiva.md) | Codec Binário Próprio e Programação Defensiva | Aceito | `BinaryReader`/`BinaryWriter` em big-endian, suporte completo a KIP-482 (varints, `COMPACT_*`, `TAG_BUFFER`), `CRC32C` nativo da JDK 21 e limites contra OOM/DoS. |
| [ADR-0004](adr/0004-armazenamento-append-only-mutex-por-particao-e-durabilidade.md) | Armazenamento Append-Only, `Mutex` por Partição e Durabilidade | Aceito | `PartitionLogStore` com segmentos nativos `RecordBatch` v2, `Mutex` não-bloqueante por `(TopicName, PartitionId)`, I/O em `Dispatchers.IO`, anti-*path traversal* e `flushOnProduce`. |
| [ADR-0005](adr/0005-gestao-de-metadados-e-snapshots-imutaveis.md) | Gestão de Metadados Duráveis e Snapshots Imutáveis | Aceito | Persistência estilo KRaft em `__cluster_metadata-0` (`TOPIC_RECORD` / `PARTITION_RECORD`) e leitura concorrente *lock-free* via `StateFlow<MetadataSnapshot>`. |
| [ADR-0006](adr/0006-estrategia-de-testes-e-observabilidade.md) | Estratégia de Testes Orientada ao Contrato Binário e Observabilidade RED/USE | Aceito | Testes determinísticos com `kotlinx-coroutines-test`, `@TempDir`, portas efêmeras (`port = 0`), suíte TCP E2E com restart e métricas lock-free em `BrokerMetrics`/`MetricsReporter`. |
| [ADR-0007](adr/0007-pipeline-ci-cd-e-empacotamento.md) | Pipeline de CI/CD, Empacotamento Distribuível e Containerização Segura | Aceito | GitHub Actions (`ci.yml`, `release.yml`) com *least privilege*, Kover, distribuições `.tar.gz`/`.zip` + `SHA256SUMS`, Dockerfile multi-stage não-root (`10001:10001`), GHCR e Dependabot. |
