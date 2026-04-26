#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/docker/docker-compose.yml"
BOOTSTRAP_SCRIPT="$ROOT_DIR/docker/mosquitto/bootstrap-dev-security.sh"

BACKEND_USERNAME="${BACKEND_USERNAME:-open-sesame-backend}"
BACKEND_PASSWORD="${BACKEND_PASSWORD:-backend-secret}"
DEVICE_CREDENTIALS="${DEVICE_CREDENTIALS:-front-door:front-door-secret,side-door:side-door-secret}"

required_artifacts=(
  "$ROOT_DIR/docker/mosquitto/certs/ca.crt"
  "$ROOT_DIR/docker/mosquitto/certs/server.crt"
  "$ROOT_DIR/docker/mosquitto/certs/server.key"
  "$ROOT_DIR/docker/mosquitto/config/passwords"
  "$ROOT_DIR/docker/mosquitto/config/mosquitto.acl"
)

missing_security_artifacts() {
  local artifact

  for artifact in "${required_artifacts[@]}"; do
    if [ ! -s "$artifact" ]; then
      return 0
    fi
  done

  return 1
}

bootstrap_security_artifacts() {
  local device_pairs=()

  IFS=',' read -r -a device_pairs <<< "$DEVICE_CREDENTIALS"

  "$BOOTSTRAP_SCRIPT" \
    "$BACKEND_USERNAME:$BACKEND_PASSWORD" \
    "${device_pairs[@]}"
}

main() {
  if missing_security_artifacts || [ "${OPEN_SESAME_FORCE_BOOTSTRAP:-false}" = "true" ]; then
    echo "Generating local Mosquitto security artifacts..."
    bootstrap_security_artifacts
  fi

  echo "Starting local Mosquitto broker on ssl://localhost:8883..."
  docker compose -f "$COMPOSE_FILE" up -d mosquitto

  cat <<EOF

Mosquitto is starting/running.

Start the backend with:
  MQTT_TLS_ENABLED=true \\
  MQTT_BROKER_URI=ssl://localhost:8883 \\
  MQTT_CA_CERT_PATH=docker/mosquitto/certs/ca.crt \\
  MQTT_USERNAME=$BACKEND_USERNAME \\
  MQTT_PASSWORD=<backend password> \\
  clojure -M:run

Using default dev password unless overridden: $BACKEND_PASSWORD

Stop the broker with:
  docker compose -f docker/docker-compose.yml stop mosquitto
EOF
}

main "$@"
