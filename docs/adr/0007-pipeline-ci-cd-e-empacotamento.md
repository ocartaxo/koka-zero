# ADR-0007: Pipeline de CI/CD ("Build Once, Verify Everywhere"), Bundles Standalone `jlink` e Containerização Multi-Arch Assinada

* **Status**: Aceito (Atualizado em 2026-12-14)
* **Data**: 2026-12-03

## Contexto

Com a implementação completa do broker distribuído **KoKa Zero** (incluindo rotação de segmentos, *Log Compaction*, *Long Polling*, Consumer Groups, compressão nativa `gzip`/`snappy`/`lz4`/`zstd`, transações `READ_COMMITTED` e consenso multi-broker KRaft), o repositório requer uma pipeline de **Integração e Entrega Contínua (CI/CD)** reproduzível, rápida e alinhada às práticas modernas de segurança de cadeia de suprimentos (*Software Supply Chain Security*).

Os principais requisitos operacionais são:

1. **Modelo *"Build Once, Verify Everywhere"***: compilar e testar o bytecode Kotlin/JVM uma única vez por execução no Gradle, reutilizando exatamente a mesma distribuição `installDist` aprovada tanto na imagem Docker quanto nos bundles standalone Linux, evitando recompilação sob emulação QEMU.
2. **Verificação uniforme antes de qualquer publicação**: executar o *smoke test* real do container (usuário não-root `10001:10001`, handshake TCP binário `ApiVersions v4` e *graceful shutdown* sob `SIGTERM`) e o scan de vulnerabilidades (**Trivy**) tanto em PRs/merges (`ci.yml`) quanto no fluxo de release (`release.yml`) antes do push ao registro.
3. **Governança estrita de versões e tags**: validar SemVer 2.0.0 estrito (sem metadados `+build` incompatíveis com tags OCI), exigir correspondência com a versão canônica declarada em `gradle.properties`, confirmar ancestralidade na branch `main`, impedir tags/releases duplicadas (*fail-fast*) e calcular `publish_latest` via `sort -V` para evitar que *hotfixes* de séries anteriores sobrescrevam `:latest`.
4. **Artefatos completos e verificáveis**: publicar tanto as distribuições JVM universais (`.tar.gz` e `.zip` para qualquer SO com Java 21+) quanto bundles Linux standalone (`linux-amd64` e `linux-arm64`) com JRE 21 mínima embutida via **`jlink`** (executáveis sem Java instalado no host), acompanhados de `SHA256SUMS` unificado, imagem multi-arquitetura (`linux/amd64,linux/arm64`) com atestações `provenance`/`sbom` e assinatura *keyless* OIDC via **Sigstore Cosign**.

## Decisão

Adotamos uma arquitetura modular em **GitHub Actions** (todas as actions pinadas por commit SHA completo em runners `ubuntu-24.04`), apoiada por um script unificado de *smoke test* ([`scripts/docker-smoke-test.sh`](../../scripts/docker-smoke-test.sh)) e um [`Dockerfile`](../../Dockerfile) multi-target com BuildKit (`dockerfile:1.7`):

1. **Workflows Reutilizáveis**:
   * **[`.github/workflows/_gradle-build.yml`](../../.github/workflows/_gradle-build.yml)**: centraliza o setup do Temurin JDK 21 e cache do Gradle, executando `./gradlew check installDist` (acrescido de `koverXmlReport koverHtmlReport` e/ou `distTar distZip` conforme inputs) com `-PreleaseVersion`. Publica `installDist` como artefato efêmero para os estágios subsequentes, além dos relatórios JUnit e Kover (`if: always()`).
   * **[`.github/workflows/_docker-pipeline.yml`](../../.github/workflows/_docker-pipeline.yml)**: consome o `installDist` pré-compilado via *named build context* (`dist=./dist-install` -> target `runtime-prebuilt`), executa [`scripts/docker-smoke-test.sh`](../../scripts/docker-smoke-test.sh) e escaneia vulnerabilidades `HIGH,CRITICAL` de SO e bibliotecas JVM com **Trivy** (`aquasecurity/trivy-action`). No modo de release (`standalone-bundles: true`, `push: true`):
     * Gera os bundles Linux `amd64` e `arm64` via target `standalone-bundle` (*cross-linking* nativo com `jlink` sem emulação QEMU), valida o bundle `linux-amd64` em ambiente limpo sem `JAVA_HOME` (`./scripts/docker-smoke-test.sh --standalone ...`) e empacota tars reproduzíveis.
     * Publica o manifesto multi-arch (`linux/amd64,linux/arm64`) no **GHCR** (`vX.Y.Z`, `X.Y.Z`, `vX.Y` em estáveis e `latest` somente quando `publish-latest == true`) com `provenance: true` e `sbom: true`, assinando o digest imutável (`${IMAGE}@${DIGEST}`) de forma *keyless* com **Cosign** (`sigstore/cosign-installer` + OIDC).

2. **Orquestradores (`ci.yml` e `release.yml`)**:
   * **CI ([`.github/workflows/ci.yml`](../../.github/workflows/ci.yml))**: acionado em `push` para `main`, `pull_request` e `workflow_dispatch` com `permissions: contents: read`; encadeia `_gradle-build.yml` (`run-coverage: true`) e `_docker-pipeline.yml` (`push: false`).
   * **Release ([`.github/workflows/release.yml`](../../.github/workflows/release.yml))**: acionado por push de tags `v*` ou `workflow_dispatch` (restrito à branch `main`), estruturado em quatro jobs com *least privilege*:
     * `verify` (`contents: read`): portão *fail-fast* que valida SemVer 2.0.0 estrito, confere `version` em [`gradle.properties`](../../gradle.properties) (permitindo `vX.Y.Z-rc.N` quando `gradle.properties` declara `X.Y.Z`), verifica `git merge-base --is-ancestor "$GITHUB_SHA" origin/main`, bloqueia tags/releases já existentes e exporta `is_prerelease` e `publish_latest`.
     * `ci` (`contents: read`, `needs: verify`): executa `_gradle-build.yml` completo (testes, Kover, `installDist`, `distTar` e `distZip`).
     * `image` (`contents: read`, `packages: write`, `id-token: write`, `attestations: write`, `needs: [verify, ci]`): executa `_docker-pipeline.yml` gerando os bundles standalone `jlink`, publicando e assinando a imagem multi-arch no GHCR e exportando `digest`.
     * `release` (`contents: write`, `needs: [verify, ci, image]`): reúne os 4 pacotes (`linux-amd64.tar.gz`, `linux-arm64.tar.gz`, `.tar.gz` e `.zip`), gera e verifica o `SHA256SUMS` unificado e cria a GitHub Release via `gh release create` com instruções de `docker pull` por tag/digest e comando exato de `cosign verify`.

3. **Empacotamento Gradle, Descoberta Automática de JRE e Targets do `Dockerfile`**:
   * **[`gradle.properties`](../../gradle.properties) e [`build.gradle.kts`](../../build.gradle.kts)**: `gradle.properties` define a versão canônica (`version=0.1.0`); `distributions.main.contents` inclui `LICENSE` e `README.md`; e `tasks.startScripts` injeta descoberta automática POSIX (`JAVA_HOME="$APP_HOME/jre"` quando `$APP_HOME/jre/bin/java` está presente e `JAVA_HOME` não foi sobrescrito).
   * **[`Dockerfile`](../../Dockerfile)**:
     * `runtime-base` (`eclipse-temurin:21-jre-alpine`): aplica `apk upgrade --no-cache` e instala `libc6-compat` (necessário para carregar os codecs JNI nativos `snappy-java`, `lz4-java` e `zstd-jni` em musl `amd64`/`arm64`), operando sob usuário não-root `10001:10001` com `ENTRYPOINT` em forma *exec* (JVM como PID 1).
     * `standalone-bundle`: executa `jlink` nativamente em `$BUILDPLATFORM` apontando `--module-path` para os `jmods` de `$TARGETPLATFORM` (`eclipse-temurin:21-jdk-noble`), produzindo um runtime enxuto (~40 MiB) com os módulos `java.base,java.instrument,java.logging,java.management,java.naming,java.xml,jdk.crypto.ec,jdk.unsupported`.
     * `runtime-prebuilt` (alvo do CI/CD via `--build-context dist=...`) e `runtime` (alvo padrão final para `docker build -t koka-zero:local .` autônomo com `--mount=type=cache` do Gradle).

4. **Automação de Manutenção ([`.github/dependabot.yml`](../../.github/dependabot.yml))**:
   * Verificação semanal para `gradle`, `github-actions` (atualizando tags e SHAs pinados) e `docker`.

## Alternativas Consideradas

* **Recompilar o projeto dentro do `docker buildx` para `linux/amd64` e `linux/arm64`**: descartado no CI/CD porque executar o compilador Kotlin e o daemon Gradle sob emulação QEMU `arm64` multiplica o tempo de release e compila artefatos diferentes dos testados na etapa de CI. O uso de `--build-context dist=./dist-install` consome o bytecode já testado em segundos.
* **Compilação nativa GraalVM (`native-image`) em vez de `jlink`**: embora produza binários ELF únicos, exige metadados de reflexão/JNI específicos para `logback`, `snappy-java`, `lz4-java` e `zstd-jni` e aumenta drasticamente o tempo de build multi-arch; o `jlink` cross-platform entrega bundles Linux autônomos em ~5 segundos preservando 100% da semântica e otimizações JIT da JVM 21.
* **Tags mutáveis em GitHub Actions (`@v4`, `@v6`)**: substituídas por commit SHAs imutáveis (`@<sha> # vX.Y.Z`) para mitigar ataques de comprometimento de tags em actions de terceiros.

## Consequências

### Positivas
* **Zero recompilação e multi-arch rápido**: `linux/amd64` e `linux/arm64` (tanto container GHCR quanto bundles standalone `jlink`) são empacotados em segundos a partir do mesmo `installDist` validado pelos testes e pelo Kover.
* **Cadeia de suprimentos verificável ponta a ponta**: actions pinadas por SHA, scan Trivy bloqueante para CVEs `HIGH/CRITICAL` corrigíveis, atestações OCI (`provenance` + `sbom`), assinatura keyless Cosign verificável via OIDC e `SHA256SUMS` cobrindo todos os artefatos da release.
* **Compatibilidade JNI validada em Alpine e Linux glibc**: `libc6-compat` garante funcionamento pleno de Snappy, LZ4 e Zstd no container Alpine `amd64`/`arm64`, enquanto os bundles standalone `jlink` rodam sem Java pré-instalado em distribuições Linux com glibc 2.34+.

### Negativas / Trade-offs
* **Manutenção da lista de módulos `jlink`**: caso futuras dependências utilizem módulos adicionais da JDK (ex.: `java.sql` ou `java.desktop`), a lista `--add-modules` no `Dockerfile` precisará ser atualizada — mitigado pelo *smoke test* automático `--standalone` executado em toda release antes da publicação.
* **Sincronização de `gradle.properties` antes do corte de tag**: assim como `Cargo.toml` em projetos Rust, cortar uma nova versão `vX.Y.Z` exige que `version=X.Y.Z` já esteja commitado na branch `main` (pré-releases `vX.Y.Z-rc.N` são aceitas enquanto `gradle.properties` declara `X.Y.Z`).
