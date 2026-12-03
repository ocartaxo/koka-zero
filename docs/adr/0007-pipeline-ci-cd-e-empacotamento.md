# ADR-0007: Pipeline de CI/CD, Empacotamento Distribuível e Containerização Segura

* **Status**: Aceito
* **Data**: 2026-12-03

## Contexto

Com a implementação do broker standalone **KoKa Zero**, sua suíte de 64 testes (unidade, contrato binário, integração TCP e E2E com restart) e sua observabilidade RED/USE concluídas, o repositório precisa de uma pipeline de **Integração e Entrega Contínua (CI/CD)** reproduzível, rápida e segura.

Os principais requisitos operacionais são:

1. Garantir verificação automática a cada `push` em `main` e a cada `pull_request`, impedindo regressões no contrato binário Kafka, na concorrência ou no empacotamento Docker.
2. Publicar artefatos distribuíveis verificáveis (`SHA256SUMS`) e imagens de container imutáveis no **GitHub Container Registry (GHCR)** apenas a partir de tags semânticas validadas (`vX.Y.Z`).
3. Empacotar o broker em um container mínimo, não-root e compatível com *graceful shutdown* (`SIGTERM` entregue diretamente ao processo JVM para executar `Runtime.addShutdownHook` e `BrokerRuntime.shutdown()`).
4. Aplicar segurança de cadeia de suprimentos (*least privilege* em `GITHUB_TOKEN`, builds reproduzíveis e atualização automatizada de dependências via Dependabot).

## Decisão

Adotamos uma arquitetura de CI/CD nativa em **GitHub Actions** composta por dois workflows desacoplados, empacotamento Gradle padrão (`application` plugin + `kover`) e imagem Docker multi-stage endurecida:

1. **Integração Contínua ([`.github/workflows/ci.yml`](../../.github/workflows/ci.yml))**:
   * Acionada em `push` para `main`, `pull_request` e `workflow_dispatch`, com `permissions: contents: read` no topo e `concurrency` cancelando execuções obsoletas exclusivamente em PRs (`cancel-in-progress: ${{ github.event_name == 'pull_request' }}`).
   * **Job `build-and-test`**: usa `ubuntu-latest`, `actions/setup-java@v4` (Temurin JDK 21) e `gradle/actions/setup-gradle@v4` para cache otimizado de dependências e build cache. Executa `./gradlew check koverXmlReport koverHtmlReport --no-daemon --stacktrace`, publicando relatórios JUnit (XML/HTML) e de cobertura Kover como artefatos mesmo em caso de falha (`if: always()`).
   * **Job `docker-smoke-test`** (`needs: build-and-test`): constrói a imagem Docker sem push (`push: false`, `load: true`, cache `type=gha`), valida que o usuário configurado na imagem é não-root, inicializa o container em porta local, envia um frame real **`ApiVersions v4`** sobre TCP (verificando `correlation_id` e `error_code == 0`) e dispara `docker stop` (`SIGTERM`) confirmando a mensagem `"KafkaServer stopped cleanly"` nos logs.

2. **Entrega Contínua / Release ([`.github/workflows/release.yml`](../../.github/workflows/release.yml))**:
   * Acionada por tags semânticas `v*.*.*` e `workflow_dispatch` (com validação estrita via regex `vX.Y.Z` / `vX.Y.Z-prerelease`).
   * **Segregação de permissões (*Least Privilege*) por job**:
     * `verify` (`contents: read`): executa `./gradlew check --no-daemon --stacktrace` **antes** de gerar qualquer artefato, empacota `distTar` (`.tar.gz`) e `distZip` (`.zip`) injetando `-PreleaseVersion`, e gera/verifica `SHA256SUMS`.
     * `publish-container` (`contents: read`, `packages: write`, `needs: verify`): autentica no `ghcr.io` via `GITHUB_TOKEN`, extrai metadados OCI e tags semânticas (`vX.Y.Z`, `vX.Y` e `latest` para releases estáveis) com `docker/metadata-action@v5` e publica com `docker/build-push-action@v6` usando cache de layers `type=gha`.
     * `publish-release` (`contents: write`, `needs: [verify, publish-container]`): reverifica `SHA256SUMS` e cria a GitHub Release via `gh release create --generate-notes` anexando os arquivos `.tar.gz`, `.zip` e `SHA256SUMS` somente após a imagem estar publicada no GHCR.

3. **Empacotamento Gradle e Containerização Multi-Stage ([`Dockerfile`](../../Dockerfile) e [`build.gradle.kts`](../../build.gradle.kts))**:
   * Mantivemos o empacotamento nativo do plugin `application` (`installDist`, `distTar` em GZIP `.tar.gz` e `distZip`) com arquivos reproduzíveis (`isPreserveFileTimestamps = false`, `isReproducibleFileOrder = true`) e propriedade `-PreleaseVersion` para injetar a versão da tag no manifesto e no nome dos artefatos.
   * **Stage 1 (`eclipse-temurin:21-jdk-alpine`)**: copia `gradlew`, `gradle/`, `build.gradle.kts` e `settings.gradle.kts` antes de `src/`, aquecendo o cache de dependências (`./gradlew dependencies`) e gerando `build/install/koka-zero`.
   * **Stage 2 (`eclipse-temurin:21-jre-alpine`)**: cria o usuário/grupo dedicado não-root `koka` (`10001:10001`), copia `/opt/koka-zero` como `root:root` (imutável em runtime), define `VOLUME ["/var/lib/kafka/data"]`, `ENV KAFKA_LOG_DIRS=/var/lib/kafka/data`, `JAVA_OPTS="-XX:MaxRAMPercentage=75.0 -XX:+ExitOnOutOfMemoryError"`, `EXPOSE 9092`, `USER 10001:10001`, `STOPSIGNAL SIGTERM`, `HEALTHCHECK` TCP via `nc -z` e `ENTRYPOINT ["/opt/koka-zero/bin/koka-zero"]` em forma *exec*. Como o script gerado pelo Gradle termina em `exec "$JAVACMD"`, a JVM assume o **PID 1**, recebendo `SIGTERM` diretamente e repassando argumentos CLI (`server.properties`, `--port`, etc.) intactos.

4. **Automação de Manutenção ([`.github/dependabot.yml`](../../.github/dependabot.yml))**:
   * Verificação semanal (segundas-feiras) para `gradle` (incluindo `gradle/libs.versions.toml`), `github-actions` e `docker`.

## Alternativas Consideradas

* **Fat JAR / Uber JAR via plugin Shadow (`com.gradleup.shadow`)**: descartado porque introduz uma dependência adicional de build e exige cuidado com fusão de recursos `META-INF/services` (SLF4J/Logback, Ktor), enquanto o plugin `application` já nativo do Gradle produz `installDist` (~5,4 MiB), `distTar` (`.tar.gz`) e `distZip` com scripts POSIX/Windows limpos e classpath explícito.
* **Imagens `distroless` (`gcr.io/distroless/java21-debian12`)**: excelente superfície de ataque mínima, porém não inclui `/bin/sh` nem `nc`, o que impediria tanto o uso direto do script de inicialização do Gradle quanto o `HEALTHCHECK` TCP nativo sem adicionar um binário auxiliar. `eclipse-temurin:21-jre-alpine` oferece ótimo equilíbrio entre tamanho reduzido, disponibilidade de `nc` e manutenção oficial sincronizada com a JDK 21 usada no CI.
* **Ações de terceiros para criar GitHub Releases (ex.: `softprops/action-gh-release`)**: substituídas pelo `gh release create` oficial já pré-instalado nos runners `ubuntu-latest`, reduzindo a superfície de confiança de terceiros na pipeline de release.
* **Adicionar `ktlint` ou `detekt` diretamente no CI**: evitado neste momento para não impor reescrita cosmética em código já estabilizado; optamos pelo **Kover** (`org.jetbrains.kotlinx.kover`), que mede cobertura real de bytecode Kotlin sem alterar o código-fonte.

## Consequências

### Positivas
* **Feedback rápido e diagnóstico completo**: cache nativo de Gradle e Docker Buildx (`type=gha`), cancelamento automático de runs redundantes em PRs e publicação de relatórios JUnit e Kover mesmo em falhas.
* **Validação real de ponta a ponta do container**: o `docker-smoke-test` garante que toda alteração preserva usuário não-root, protocolo TCP `ApiVersions v4` e *graceful shutdown* sob `SIGTERM`.
* **Releases auditáveis e atômicas**: nenhuma tag gera artefatos sem antes passar 100% do `./gradlew check`, todos os arquivos distribuíveis possuem checksum `SHA256SUMS` e a GitHub Release só é criada após o push bem-sucedido no GHCR.
* **Menor superfície de risco em CI/CD**: permissões `GITHUB_TOKEN` estritamente isoladas por job e dependências mantidas atualizadas pelo Dependabot.

### Negativas / Trade-offs
* **Imagem publicada apenas para `linux/amd64` por padrão**: para manter o tempo de release baixo sem emulação QEMU lenta, o build atual gera imagem nativa da arquitetura do runner (`amd64`); suporte multi-arquitetura (`linux/arm64`) pode ser habilitado futuramente adicionando runners ARM nativos ou `platforms: linux/amd64,linux/arm64` no `build-push-action`.
* **Dependência de `ENV KAFKA_LOG_DIRS=/var/lib/kafka/data` no container**: como variáveis de ambiente têm precedência sobre `server.properties` em `BrokerConfig`, usuários que desejarem usar um `log.dirs` definido exclusivamente dentro de um arquivo `server.properties` montado no container devem sobrescrever via `--log-dirs=...` ou limpar a variável com `-e KAFKA_LOG_DIRS=""`.
