# ADR-0018: Segurança Unificada (`AuthorizedRouter`, TLS/mTLS, SASL `PLAIN`/`SCRAM-SHA-256`, ACLs), Admin HTTP (Prometheus/KEDA) e Caos Adicional

* **Status**: Aceito
* **Data**: 2027-01-01

## Contexto

Com o motor de armazenamento isolado (`IoLanes`, `HotBatchCache`, `DiskSpaceMonitor` e tiering `.s3`) consolidado na `v0.5.0` ([ADR-0017](0017-io-lanes-batch-cache-e-protecao-de-disco.md)), restavam duas frentes essenciais do plano evolutivo para operar o **KoKa Zero** em ambientes compartilhados e orquestrados por Kubernetes (Etapa 5 / `v0.6.0`):

1. **Segurança de Transporte, Autenticação e Autorização sem Quebrar `PLAINTEXT` nem `jlink`**:
   * Tanto clientes quanto canais inter-broker (`KRaftController` / `ReplicaManager`) trafegavam exclusivamente em `PLAINTEXT`, sem criptografia TLS/mTLS, sem autenticação SASL (`PLAIN` ou `SCRAM-SHA-256`) e sem controle de acesso por recurso (ACLs).
   * Ao mesmo tempo, era inegociável preservar o modo `PLAINTEXT` aberto por padrão para desenvolvimento/testes existentes, evitar custos de PBKDF2 por conexão em tempestades de reconexão e manter compatibilidade estrita com os módulos `jlink` declarados no [`Dockerfile`](../../Dockerfile).
2. **Observabilidade Prometheus, Integração Segura com KEDA e Engenharia de Caos Expandida**:
   * As métricas RED/USE permaneciam restritas a logs periódicos (`MetricsReporter`), sem endpoint `/metrics` para scraping Prometheus nem endpoint `/keda/groups/{groupId}` protegido contra *failover* do coordenador (onde um broker sem liderança ou em transição poderia reportar `lag = 0` e disparar *scale-down* indevido de consumidores).
   * Na suíte de caos, restava validar cenários combinados de *torn writes* aleatórios em disco com restart/retorno ao `ISR` e disparo do `DiskSpaceMonitor` sob `SASL SCRAM-SHA-256`.

## Decisão

Implementamos as entregas **T5.1** e **T5.2** mantendo 100% *Coroutines-First*, compatibilidade verificada com `jlink` e zero regressões nas 24 APIs existentes (elevando o total para **26 APIs**):

### 1. Transporte TLS 1.2/1.3 & mTLS sobre `SSLEngine` + `ktor-network` ([`TlsSupport.kt`](../../src/main/kotlin/br/com/ocartaxo/kokazero/security/TlsSupport.kt))
* **Abstração [`FramedByteTransport`](../../src/main/kotlin/br/com/ocartaxo/kokazero/security/TlsSupport.kt)**: unifica `PlainChannelTransport` e `TlsChannelTransport` sob a mesma interface de leitura/escrita em [`KafkaServer`](../../src/main/kotlin/br/com/ocartaxo/kokazero/broker/KafkaServer.kt) e [`InterBrokerRpcClient`](../../src/main/kotlin/br/com/ocartaxo/kokazero/raft/InterBrokerRpcClient.kt).
* **TLS 1.3 Concorrente e Sem Bloqueio**: [`TlsChannelTransport`](../../src/main/kotlin/br/com/ocartaxo/kokazero/security/TlsSupport.kt) encapsula `javax.net.ssl.SSLEngine` (`java.base` + `jdk.crypto.ec`), trata `NEED_UNWRAP_AGAIN`, executa `delegatedTask` em `ioDispatcher`, aplica `requestFrameTimeoutMs` também no handshake do servidor (anti-Slowloris TLS) e protege `netOut`/`engine.wrap`/`output.flush()` com `Mutex` dedicado (`writeMutex`) para impedir corrida entre escritas normais e mensagens pós-handshake `NEED_WRAP` (ex.: `NewSessionTicket` / `KeyUpdate` em TLS 1.3) na corrotina leitora multiplexada.
* **mTLS Opcional**: suporta `ssl.client.auth = none | requested | required` e extração de `X500Principal` do certificado do par quando verificado.

### 2. SASL `PLAIN` / `SCRAM-SHA-256` e Cache LRU Anti-DoS ([`ScramSha256.kt`](../../src/main/kotlin/br/com/ocartaxo/kokazero/security/ScramSha256.kt), [`CredentialStore.kt`](../../src/main/kotlin/br/com/ocartaxo/kokazero/security/CredentialStore.kt))
* **Novas APIs Wire Protocol (`26` APIs no total)**:
  * [`SaslHandshakeApi`](../../src/main/kotlin/br/com/ocartaxo/kokazero/api/SaslHandshakeApi.kt) (`ApiKey.SASL_HANDSHAKE = 17`, `v0–v1`, Header `v1` / ResponseHeader `v0`).
  * [`SaslAuthenticateApi`](../../src/main/kotlin/br/com/ocartaxo/kokazero/api/SaslAuthenticateApi.kt) (`ApiKey.SASL_AUTHENTICATE = 36`, `v0–v2`).
* **`SCRAM-SHA-256` Puro na JDK (`java.base`)**: implementado sobre `javax.crypto.Mac` (`HmacSHA256`), `javax.crypto.SecretKeyFactory` (`PBKDF2WithHmacSHA256`) e `java.security.MessageDigest` (`SHA-256`), validado com o vetor oficial da RFC 7677 e contra clientes `kafka-clients:3.9.0`.
* **Proteção Anti-DoS e Zero Senhas em Texto Puro**: [`CredentialStore`](../../src/main/kotlin/br/com/ocartaxo/kokazero/security/CredentialStore.kt) pré-deriva credenciais `SaltedPassword`/`StoredKey`/`ServerKey` na inicialização e utiliza [`SaslAuthCache`](../../src/main/kotlin/br/com/ocartaxo/kokazero/security/CredentialStore.kt) (LRU limitado por `sasl.auth.cache.max.entries` e expirado por `sasl.auth.cache.ttl.ms`) armazenando apenas digests `SHA-256(pepper || mechanism || username || \0 || secret)`.
* **Tráfego Inter-Broker Autenticado**: `InterBrokerRpcClient` realiza handshake TLS + `SaslHandshake`/`SaslAuthenticate` (`PLAIN` ou `SCRAM-SHA-256`) ao abrir conexões `CONTROL` e `REPLICATION` quando `security.protocol` usa SASL e `sasl.inter.broker.*` está configurado.

### 3. Fronteira Única `AuthorizedRouter` e [`AclAuthorizer`](../../src/main/kotlin/br/com/ocartaxo/kokazero/security/AclAuthorizer.kt)
* **Ponto Único de Autorização**: [`RequestRouter`](../../src/main/kotlin/br/com/ocartaxo/kokazero/broker/RequestRouter.kt) valida o estado SASL por conexão (`ConnectionSecurityContext`), rejeitando chamadas diferentes de `ApiVersions`, `SaslHandshake` e `SaslAuthenticate` antes da autenticação com `ILLEGAL_SASL_STATE (34)`, e avalia [`AclAuthorizer`](../../src/main/kotlin/br/com/ocartaxo/kokazero/security/AclAuthorizer.kt) antes de despachar qualquer handler protegido.
* **Precedência Kafka**: `superUsers -> DENY explícito -> ALLOW explícito -> allowEveryoneIfNoAclFound` (default `true` para manter `PLAINTEXT` aberto por padrão), retornando `TOPIC_AUTHORIZATION_FAILED (29)`, `GROUP_AUTHORIZATION_FAILED (30)`, `CLUSTER_AUTHORIZATION_FAILED (31)` ou `TRANSACTIONAL_ID_AUTHORIZATION_FAILED (53)` com enquadramento fiel por `ApiKey`.

### 4. Servidor Admin HTTP Leve para Prometheus e KEDA ([`AdminHttpServer.kt`](../../src/main/kotlin/br/com/ocartaxo/kokazero/admin/AdminHttpServer.kt))
* Servidor HTTP/1.1 assíncrono opcional (`admin.port`, default `0` = desabilitado) sobre `ktor-network`:
  * `GET /healthz`: JSON de saúde (`status`, `brokerId`, `raftRole`, `raftLeaderId`, `diskCircuitBreakerTripped`).
  * `GET /metrics`: exposição Prometheus (`text/plain; version=0.0.4`) cobrindo métricas RED por `ApiKey`, USE (conexões, rede, storage, `IoLanes`, `DiskSpaceMonitor`, tiering `.s3`), segurança (`koka_sasl_auth_*`, `koka_acl_denials_total`, cache SASL), KRaft, ISR, `HotBatchCache` e `consumer_group_lag`.
  * `GET /keda/groups/{groupId}[?topic=<name>]`: consulta [`GroupCoordinator.computeGroupLag`](../../src/main/kotlin/br/com/ocartaxo/kokazero/coordinator/GroupCoordinator.kt) e retorna **HTTP `503 Service Unavailable`** sempre que o quórum KRaft estiver sem líder (`UNAVAILABLE`), o broker não for dono da partição de `__consumer_offsets` (`NOT_OWNER`, informando `leaderBrokerId`) ou a partição ainda estiver em carga (`LOADING`), evitando *scale-down* falso no KEDA.

### 5. Expansão da Suíte de Caos ([`ChaosClusterFaultInjectionTest.kt`](../../src/test/kotlin/br/com/ocartaxo/kokazero/chaos/ChaosClusterFaultInjectionTest.kt))
* Adicionados os cenários **S4** (injeção determinística de *torn write* aleatório na cauda do seguidor + parada + progresso `acks=all` no quórum 2/3 + restart, verificando `truncatedTornBatches >= 1`, retorno ao `ISR` e `violations = 0`) e **S5** (broker `SASL_PLAINTEXT` com `SCRAM-SHA-256` disparando `DiskSpaceMonitor` com `KAFKA_STORAGE_ERROR (56)` enquanto leituras, `OffsetCommit` e recuperação após alívio de disco seguem intactos).

## Evidências Verificadas

* **Build e Testes**: `./gradlew check installDist distTar distZip --no-daemon` executado após todas as alterações (**156 testes em 49 suítes**, `0` falhas, `0` skips):
  * [`ScramSha256Test`](../../src/test/kotlin/br/com/ocartaxo/kokazero/security/ScramSha256Test.kt) (3 testes): vetor oficial RFC 7677, rejeição de provas/senhas inválidas e evicção LRU/TTL de `SaslAuthCache`.
  * [`AclAuthorizerTest`](../../src/test/kotlin/br/com/ocartaxo/kokazero/security/AclAuthorizerTest.kt) (2 testes): precedência `DENY`/`ALLOW`/super-users e extração de recursos de payloads wire.
  * [`SaslAndTlsIntegrationTest`](../../src/test/kotlin/br/com/ocartaxo/kokazero/security/SaslAndTlsIntegrationTest.kt) (3 testes): `kafka-clients` oficial com `SASL_PLAINTEXT` (`PLAIN`) + ACLs + `ILLEGAL_SASL_STATE`, `SASL_SSL` (`SCRAM-SHA-256`), e cluster KRaft de 3 nós comunicando inter-broker em `SASL_SSL` (`SCRAM-SHA-256`) com ACLs.
  * [`AdminHttpServerTest`](../../src/test/kotlin/br/com/ocartaxo/kokazero/admin/AdminHttpServerTest.kt) (2 testes): `/healthz`, `/metrics` (`consumer_group_lag`), `/keda/groups/{id}` (`200 ACTIVE`, `503 NOT_OWNER`, `503 UNAVAILABLE` pré-eleição e pós-perda de quórum).
  * [`ChaosClusterFaultInjectionTest`](../../src/test/kotlin/br/com/ocartaxo/kokazero/chaos/ChaosClusterFaultInjectionTest.kt) (5 cenários, `violations = 0`) e [`BrokerConfigTest`](../../src/test/kotlin/br/com/ocartaxo/kokazero/config/BrokerConfigTest.kt) (cobertura completa das propriedades da Etapa 5).
* **Auditoria `jdeps` e Bundle `jlink`**:
  * `jdeps --multi-release 21 --print-module-deps --ignore-missing-deps build/install/koka-zero/lib/*.jar` retornou `java.base,java.instrument,java.logging,java.management,java.naming,java.xml,jdk.unsupported` — 100% coberto pela lista `--add-modules` do [`Dockerfile`](../../Dockerfile) (que inclui também `jdk.crypto.ec` para curvas EC TLS).
  * Bundle standalone gerado com `jlink` da JDK 21 validado com `./scripts/docker-smoke-test.sh --standalone` (`ApiVersions v4 corr_id=42, error_code=0` + encerramento limpo sob `SIGTERM`).

## Alternativas Consideradas

* **Usar `ktor-network-tls` diretamente para servidor e cliente**: descartado porque `ktor-network-tls` 3.x foca no lado cliente (`tls()`), não oferecendo suporte completo e configurável para listener server-side com mTLS (`KeyManagerFactory` / `TrustManagerFactory` / `SslClientAuth`), além de adicionar dependência externa. Implementar [`TlsChannelTransport`](../../src/main/kotlin/br/com/ocartaxo/kokazero/security/TlsSupport.kt) diretamente sobre `javax.net.ssl.SSLEngine` resolve servidor, cliente e mTLS usando apenas módulos já presentes no `jlink`.
* **Embarcar servidor HTTP completo (Ktor Server Netty/CIO) para `/metrics`**: descartado para não inflar o artefato nem os módulos JDK necessários no `jlink`; o [`AdminHttpServer`](../../src/main/kotlin/br/com/ocartaxo/kokazero/admin/AdminHttpServer.kt) sobre `ktor-network` atende `/healthz`, `/metrics` e `/keda/groups/{groupId}` em ~500 linhas sem novas dependências.

## Consequências

### Positivas
* Suporte completo a `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` e `SASL_SSL` (`PLAIN` e `SCRAM-SHA-256`) com ACLs centralizadas e tráfego inter-broker protegido.
* Exportação nativa para Prometheus e escalonamento seguro no KEDA imune a falsos zeros durante eleições ou *failovers* de coordenador.
* Zero novas dependências externas no Gradle e compatibilidade integral preservada com imagens Alpine e bundles `jlink`.

### Negativas / Trade-offs
* **Cálculo de `consumer_group_lag` baseado em réplicas locais no coordenador**: `GroupCoordinator.computeGroupLag` usa o `highWatermark` conhecido localmente para as partições rastreadas no coordenador; quando o líder do tópico de dados reside em outro broker, há um breve atraso assíncrono até o follower local replicar e atualizar `localLogEndOffset`/`committedHighWatermark`.
* **Gestão estática de usuários e ACLs via configuração**: usuários SASL e regras ACL são carregados de `server.properties`/variáveis de ambiente/CLI no boot, sem APIs dinâmicas (`AlterUserScramCredentials` / `CreateAcls`) nem integração externa com KMS nesta versão.
