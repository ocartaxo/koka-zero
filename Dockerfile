# syntax=docker/dockerfile:1.7

# ==============================================================================
# Stage 1: Build executable Gradle distribution (JDK 21)
# ==============================================================================
FROM eclipse-temurin:25-jdk-alpine AS builder

WORKDIR /workspace

ARG RELEASE_VERSION=0.1.0-SNAPSHOT

# Copy Gradle wrapper and build descriptors first to maximize layer caching
COPY gradlew ./
COPY gradle ./gradle
COPY build.gradle.kts settings.gradle.kts ./

RUN chmod +x gradlew && \
    ./gradlew dependencies --no-daemon --stacktrace

# Copy application sources and assemble the standalone distribution
COPY src ./src

RUN ./gradlew installDist -PreleaseVersion="${RELEASE_VERSION}" --no-daemon --stacktrace

# ==============================================================================
# Stage 2: Minimal hardened non-root runtime (JRE 21)
# ==============================================================================
FROM eclipse-temurin:25-jre-alpine AS runtime

LABEL org.opencontainers.image.title="koka-zero" \
      org.opencontainers.image.description="Standalone Apache Kafka Wire Protocol broker written in Kotlin (Coroutines-First)" \
      org.opencontainers.image.source="https://github.com/ocartaxo/koka-zero" \
      org.opencontainers.image.licenses="MIT"

# Create dedicated non-root user/group and writable data/config directories
RUN addgroup -g 10001 -S koka && \
    adduser -u 10001 -S -G koka -h /var/lib/kafka -s /sbin/nologin koka && \
    mkdir -p /var/lib/kafka/data /etc/koka-zero && \
    chown -R 10001:10001 /var/lib/kafka /etc/koka-zero

# Copy immutable application distribution owned by root (read/execute for non-root user)
COPY --from=builder --chown=root:root /workspace/build/install/koka-zero /opt/koka-zero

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
