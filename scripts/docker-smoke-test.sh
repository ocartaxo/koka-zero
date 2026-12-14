#!/usr/bin/env bash
# ==============================================================================
# Smoke test for KoKa Zero container images and standalone Linux bundles.
#
# Usage:
#   ./scripts/docker-smoke-test.sh <docker-image-tag>
#   ./scripts/docker-smoke-test.sh --standalone <bundle-dir>
#
# Verifies:
#   1. Non-root user configuration (container mode) or zero-host-Java execution
#      using embedded jlink JRE (standalone mode);
#   2. Live Kafka Wire Protocol `ApiVersions v4` TCP handshake (error_code == 0);
#   3. Deterministic graceful shutdown under SIGTERM ("KafkaServer stopped cleanly").
# ==============================================================================
set -euo pipefail

probe_api_versions() {
  local port="$1"
  python3 - "$port" <<'PY'
import socket
import struct
import sys
import time

port = int(sys.argv[1])
deadline = time.monotonic() + 30.0
last_error = None

# Kafka ApiVersions v4 request:
# Header v2: api_key=18 (i16), api_version=4 (i16), correlation_id=42 (i32),
#            client_id=null (i16=-1), header tag_buffer=0 (u8)
# Body v4:   client_software_name="ci" (compact len=3 + b"ci"),
#            client_software_version="1.0" (compact len=4 + b"1.0"),
#            body tag_buffer=0 (u8)
payload = (
    struct.pack(">hhihB", 18, 4, 42, -1, 0)
    + b"\x03ci\x041.0\x00"
)
frame = struct.pack(">i", len(payload)) + payload

while time.monotonic() < deadline:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=2.0) as sock:
            sock.settimeout(3.0)
            sock.sendall(frame)
            raw_len = sock.recv(4)
            if len(raw_len) < 4:
                raise RuntimeError("Incomplete response frame length")
            resp_len = struct.unpack(">i", raw_len)[0]
            resp = bytearray()
            while len(resp) < resp_len:
                chunk = sock.recv(resp_len - len(resp))
                if not chunk:
                    raise RuntimeError("Unexpected EOF while reading ApiVersions response")
                resp.extend(chunk)
            corr_id, error_code = struct.unpack(">ih", resp[:6])
            assert corr_id == 42, f"Expected correlation_id=42, got {corr_id}"
            assert error_code == 0, f"Expected ApiVersions error_code=0, got {error_code}"
            print(f"Smoke probe succeeded: ApiVersions v4 corr_id={corr_id}, error_code={error_code}, bytes={resp_len}")
            sys.exit(0)
    except Exception as exc:
        last_error = exc
        time.sleep(0.5)

print(f"ERROR: Broker did not pass ApiVersions smoke probe in time: {last_error}", file=sys.stderr)
sys.exit(1)
PY
}

pick_free_port() {
  python3 - <<'PY'
import socket
with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
    s.bind(("127.0.0.1", 0))
    print(s.getsockname()[1])
PY
}

if [ "${1:-}" = "--standalone" ]; then
  BUNDLE_DIR="${2:?Usage: $0 --standalone <bundle-dir>}"
  LAUNCHER="${BUNDLE_DIR}/bin/koka-zero"
  EMBEDDED_JAVA="${BUNDLE_DIR}/jre/bin/java"

  if [ ! -x "$LAUNCHER" ]; then
    echo "ERROR: Standalone launcher not found or not executable: $LAUNCHER" >&2
    exit 1
  fi
  if [ ! -x "$EMBEDDED_JAVA" ]; then
    echo "ERROR: Embedded jlink JRE binary not found or not executable: $EMBEDDED_JAVA" >&2
    exit 1
  fi

  HOST_PORT="${SMOKE_HOST_PORT:-$(pick_free_port)}"
  TMP_DIR="$(mktemp -d)"
  LOG_FILE="${TMP_DIR}/broker.log"
  BROKER_PID=""

  cleanup_standalone() {
    local exit_code=$?
    if [ -n "$BROKER_PID" ] && kill -0 "$BROKER_PID" 2>/dev/null; then
      kill -TERM "$BROKER_PID" 2>/dev/null || true
      wait "$BROKER_PID" 2>/dev/null || true
    fi
    if [ "$exit_code" -ne 0 ] && [ -f "$LOG_FILE" ]; then
      echo "::group::Standalone broker logs on failure"
      cat "$LOG_FILE"
      echo "::endgroup::"
    fi
    rm -rf "$TMP_DIR"
    exit "$exit_code"
  }
  trap cleanup_standalone EXIT

  # Strip JAVA_HOME and restrict PATH to basic POSIX utilities so the launcher
  # MUST resolve its embedded $APP_HOME/jre runtime without any host JDK.
  env -i \
    PATH="/usr/bin:/bin" \
    HOME="$TMP_DIR" \
    KAFKA_HOST="127.0.0.1" \
    KAFKA_PORT="$HOST_PORT" \
    KAFKA_LOG_DIRS="${TMP_DIR}/data" \
    KAFKA_METRICS_INTERVAL_MS="0" \
    "$LAUNCHER" >"$LOG_FILE" 2>&1 &
  BROKER_PID=$!

  probe_api_versions "$HOST_PORT"

  echo "Sending SIGTERM to standalone broker (PID=${BROKER_PID})..."
  kill -TERM "$BROKER_PID"
  WAIT_RC=0
  wait "$BROKER_PID" || WAIT_RC=$?
  BROKER_PID=""

  # JVM processes terminating cleanly after running SIGTERM (15) shutdown hooks exit with 143 (128 + 15) or 0.
  if [ "$WAIT_RC" -ne 0 ] && [ "$WAIT_RC" -ne 143 ]; then
    echo "ERROR: Standalone broker exited with unexpected code ${WAIT_RC} after SIGTERM." >&2
    cat "$LOG_FILE" >&2
    exit 1
  fi

  if ! grep -q "KafkaServer stopped cleanly" "$LOG_FILE"; then
    echo "ERROR: Expected graceful shutdown confirmation in standalone broker logs." >&2
    cat "$LOG_FILE" >&2
    exit 1
  fi
  echo "Standalone bundle smoke test (embedded jlink JRE + ApiVersions v4 + SIGTERM) verified."
  exit 0
fi

IMAGE_TAG="${1:?Usage: $0 <docker-image-tag> | --standalone <bundle-dir>}"
CONTAINER_NAME="koka-zero-smoke-$$"
HOST_PORT="${SMOKE_HOST_PORT:-$(pick_free_port)}"

cleanup_container() {
  local exit_code=$?
  if [ "$exit_code" -ne 0 ]; then
    echo "::group::Container logs on failure"
    docker logs "$CONTAINER_NAME" 2>&1 || true
    echo "::endgroup::"
  fi
  docker rm -f "$CONTAINER_NAME" >/dev/null 2>&1 || true
  exit "$exit_code"
}
trap cleanup_container EXIT

IMAGE_USER="$(docker inspect --format '{{.Config.User}}' "$IMAGE_TAG")"
echo "Configured container user: ${IMAGE_USER}"
if [ -z "$IMAGE_USER" ] || [ "$IMAGE_USER" = "0" ] || [ "$IMAGE_USER" = "root" ] || [ "$IMAGE_USER" = "0:0" ]; then
  echo "ERROR: Container image must run as a non-root user." >&2
  exit 1
fi

docker run -d \
  --name "$CONTAINER_NAME" \
  -p "127.0.0.1:${HOST_PORT}:9092" \
  -e KAFKA_METRICS_INTERVAL_MS=0 \
  "$IMAGE_TAG" >/dev/null

probe_api_versions "$HOST_PORT"

echo "Sending SIGTERM via docker stop..."
docker stop --time 15 "$CONTAINER_NAME" >/dev/null

LOGS="$(docker logs "$CONTAINER_NAME" 2>&1)"
echo "$LOGS"
if ! printf '%s\n' "$LOGS" | grep -q "KafkaServer stopped cleanly"; then
  echo "ERROR: Expected graceful shutdown confirmation in container logs." >&2
  exit 1
fi
echo "Container smoke test (non-root + ApiVersions v4 + graceful SIGTERM) verified."
