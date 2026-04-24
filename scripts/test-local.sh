#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CONTAINER_NAME="${OPEN_SESAME_TEST_MQTT_CONTAINER:-open-sesame-test-mosquitto}"
HOST_PORT="${OPEN_SESAME_TEST_MQTT_PORT:-1883}"
BROKER_URI="tcp://127.0.0.1:${HOST_PORT}"
CONFIG_FILE="$(mktemp "${TMPDIR:-/tmp}/open-sesame-mosquitto.XXXXXX.conf")"
STARTED_CONTAINER=""

cleanup() {
  if [[ -n "$STARTED_CONTAINER" ]]; then
    docker rm -f "$STARTED_CONTAINER" >/dev/null 2>&1 || true
  fi
  rm -f "$CONFIG_FILE"
}

trap cleanup EXIT INT TERM

cat > "$CONFIG_FILE" <<'EOF'
listener 1883 0.0.0.0
allow_anonymous true
persistence false
log_dest stdout
EOF

if docker ps -a --format '{{.Names}}' | grep -Fxq "$CONTAINER_NAME"; then
  echo "Container '$CONTAINER_NAME' already exists. Stop it first or set OPEN_SESAME_TEST_MQTT_CONTAINER." >&2
  exit 1
fi

docker run -d --rm \
  --name "$CONTAINER_NAME" \
  -p "${HOST_PORT}:1883" \
  -v "$CONFIG_FILE:/mosquitto/config/mosquitto.conf:ro" \
  eclipse-mosquitto:2.0 >/dev/null
STARTED_CONTAINER="$CONTAINER_NAME"

for _ in {1..30}; do
  if docker exec "$CONTAINER_NAME" mosquitto_sub -h 127.0.0.1 -p 1883 -t '$SYS/broker/version' -C 1 >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

if ! docker exec "$CONTAINER_NAME" mosquitto_sub -h 127.0.0.1 -p 1883 -t '$SYS/broker/version' -C 1 >/dev/null 2>&1; then
  echo "Mosquitto did not become ready." >&2
  docker logs "$CONTAINER_NAME" >&2 || true
  exit 1
fi

cd "$ROOT_DIR"
if [[ "$#" -eq 0 ]]; then
  set -- clojure -M:test
fi

MQTT_BROKER_URI="$BROKER_URI" MQTT_TLS_ENABLED=false "$@"
