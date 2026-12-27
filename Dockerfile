# syntax=docker/dockerfile:1.7

# ==============================================================================
# Stage 1: Standalone Gradle build (used only by default local target `runtime`)
# ==============================================================================
FROM --platform=$BUILDPLATFORM eclipse-temurin:21-jdk-alpine AS builder

WORKDIR /workspace

ARG RELEASE_VERSION=0.1.0-SNAPSHOT

COPY gradlew ./
COPY gradle ./gradle
COPY gradle.properties build.gradle.kts settings.gradle.kts LICENSE README.md ./
COPY src ./src

RUN --mount=type=cache,target=/root/.gradle/caches \
    --mount=type=cache,target=/root/.gradle/wrapper \
    chmod +x gradlew && \
    ./gradlew installDist -PreleaseVersion="${RELEASE_VERSION}" --no-daemon --stacktrace

# ==============================================================================
# Stage 2: Shared hardened non-root JRE 21 runtime base (CI/CD & local builds)
# ==============================================================================
FROM eclipse-temurin:21-jre-alpine AS runtime-base

LABEL org.opencontainers.image.title="koka-zero" \
      org.opencontainers.image.description="Standalone Apache Kafka Wire Protocol broker written in Kotlin (Coroutines-First)" \
      org.opencontainers.image.source="https://github.com/ocartaxo/koka-zero" \
      org.opencontainers.image.licenses="MIT"

# Apply Alpine security updates, add glibc compatibility loader for native JNI
# compression codecs (snappy-java, lz4-java, zstd-jni), and configure dedicated
# non-root user/group (10001:10001).
ARG APK_UPGRADE_DATE=""
RUN apk upgrade --no-cache && \
    apk add --no-cache libc6-compat && \
    addgroup -g 10001 -S koka && \
    adduser -u 10001 -S -G koka -h /var/lib/kafka -s /sbin/nologin koka && \
    mkdir -p /var/lib/kafka/data /etc/koka-zero && \
    chown -R 10001:10001 /var/lib/kafka /etc/koka-zero

ENV KAFKA_HOST="0.0.0.0" \
    KAFKA_PORT="9092" \
    KAFKA_LOG_DIRS="/var/lib/kafka/data" \
    JAVA_OPTS="-XX:MaxRAMPercentage=75.0 -XX:+ExitOnOutOfMemoryError"

WORKDIR /var/lib/kafka

VOLUME ["/var/lib/kafka/data"]

EXPOSE 9092

USER 10001:10001

STOPSIGNAL SIGTERM

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
    CMD nc -z 127.0.0.1 "${KAFKA_PORT:-9092}" || exit 1

# Exec-form entrypoint: Gradle's start script uses `exec "$JAVACMD"`, preserving PID 1
# and forwarding SIGTERM directly to the JVM shutdown hook while passing CLI args/config.
ENTRYPOINT ["/opt/koka-zero/bin/koka-zero"]

# ==============================================================================
# Target A (Release Linux bundles): cross-links minimal JRE 21 via jlink
# ==============================================================================
FROM eclipse-temurin:21-jdk-noble AS jlink-target-jdk

FROM --platform=$BUILDPLATFORM eclipse-temurin:21-jdk-noble AS jlink-packager
COPY --from=jlink-target-jdk /opt/java/openjdk/jmods /target-jmods
RUN jlink \
      --module-path /target-jmods \
      --add-modules java.base,java.instrument,java.logging,java.management,java.naming,java.xml,jdk.crypto.ec,jdk.unsupported \
      --strip-debug \
      --no-man-pages \
      --no-header-files \
      --compress=zip-6 \
      --output /bundle/jre
COPY --from=dist / /bundle
COPY LICENSE README.md /bundle/
RUN rm -f /bundle/bin/koka-zero.bat && \
    chmod -R a+rX /bundle && \
    chmod 0755 /bundle/bin/koka-zero

FROM scratch AS standalone-bundle
COPY --from=jlink-packager /bundle /

# ==============================================================================
# Target B (CI/CD container): consumes prebuilt `installDist` via build-context
# ==============================================================================
FROM runtime-base AS runtime-prebuilt
COPY --from=dist --chown=root:root / /opt/koka-zero

# ==============================================================================
# Target C (Default local container): `docker build -t koka-zero:local .`
# ==============================================================================
FROM runtime-base AS runtime
COPY --from=builder --chown=root:root /workspace/build/install/koka-zero /opt/koka-zero
