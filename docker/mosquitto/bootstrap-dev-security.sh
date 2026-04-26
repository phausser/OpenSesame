#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONFIG_DIR="$SCRIPT_DIR/config"
CERT_DIR="$SCRIPT_DIR/certs"
PASSWORD_FILE="$CONFIG_DIR/passwords"
ACL_TEMPLATE="$CONFIG_DIR/mosquitto.acl.template"
ACL_FILE="$CONFIG_DIR/mosquitto.acl"
BACKEND_USERNAME=""
BACKEND_PASSWORD=""
DEVICE_PAIRS=()
PARSED_NAME=""
PARSED_SECRET=""

usage() {
  cat <<'EOF'
Usage:
  ./docker/mosquitto/bootstrap-dev-security.sh BACKEND_USERNAME:BACKEND_PASSWORD DEVICE_ID:PASSWORD [DEVICE_ID:PASSWORD ...]

Example:
  ./docker/mosquitto/bootstrap-dev-security.sh \
    open-sesame-backend:backend-secret \
    front-door:front-door-secret \
    side-door:side-door-secret

The script generates:
  - docker/mosquitto/certs/ca.crt
  - docker/mosquitto/certs/server.crt
  - docker/mosquitto/certs/server.key
  - docker/mosquitto/config/passwords
  - docker/mosquitto/config/mosquitto.acl
EOF
}

require_binary() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "Missing required command: $1" >&2
    exit 1
  fi
}

parse_pair() {
  local pair="$1"
  local name="${pair%%:*}"
  local secret="${pair#*:}"

  if [ -z "$name" ] || [ "$name" = "$pair" ] || [ -z "$secret" ]; then
    echo "Invalid credential pair: $pair" >&2
    exit 1
  fi

  PARSED_NAME="$name"
  PARSED_SECRET="$secret"
}

write_acl_file() {
  sed "s/__BACKEND_USERNAME__/$BACKEND_USERNAME/g" "$ACL_TEMPLATE" > "$ACL_FILE"
}

run_mosquitto_passwd() {
  local reset_flag="$1"
  local user="$2"
  local password="$3"

  if command -v mosquitto_passwd >/dev/null 2>&1; then
    if [ "$reset_flag" = "true" ]; then
      mosquitto_passwd -b -c "$PASSWORD_FILE" "$user" "$password"
    else
      mosquitto_passwd -b "$PASSWORD_FILE" "$user" "$password"
    fi
  else
    require_binary docker
    if [ "$reset_flag" = "true" ]; then
      docker run --rm -v "$CONFIG_DIR:/work" eclipse-mosquitto:2 \
        mosquitto_passwd -b -c /work/passwords "$user" "$password"
    else
      docker run --rm -v "$CONFIG_DIR:/work" eclipse-mosquitto:2 \
        mosquitto_passwd -b /work/passwords "$user" "$password"
    fi
  fi
}

generate_certs() {
  require_binary openssl

  mkdir -p "$CERT_DIR"

  openssl req -x509 -newkey rsa:2048 -nodes \
    -keyout "$CERT_DIR/ca.key" \
    -out "$CERT_DIR/ca.crt" \
    -days 365 \
    -subj "/CN=open-sesame-dev-ca" >/dev/null 2>&1

  openssl req -newkey rsa:2048 -nodes \
    -keyout "$CERT_DIR/server.key" \
    -out "$CERT_DIR/server.csr" \
    -subj "/CN=localhost" >/dev/null 2>&1

  cat > "$CERT_DIR/server-ext.cnf" <<'EOF'
subjectAltName=DNS:mosquitto,DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
EOF

  openssl x509 -req \
    -in "$CERT_DIR/server.csr" \
    -CA "$CERT_DIR/ca.crt" \
    -CAkey "$CERT_DIR/ca.key" \
    -CAcreateserial \
    -out "$CERT_DIR/server.crt" \
    -days 365 \
    -extfile "$CERT_DIR/server-ext.cnf" >/dev/null 2>&1

  rm -f "$CERT_DIR/server.csr" "$CERT_DIR/server-ext.cnf" "$CERT_DIR/ca.srl"
}

generate_password_file() {
  local reset_flag="true"

  run_mosquitto_passwd "$reset_flag" "$BACKEND_USERNAME" "$BACKEND_PASSWORD"
  reset_flag="false"

  for pair in "${DEVICE_PAIRS[@]}"; do
    parse_pair "$pair"
    run_mosquitto_passwd "$reset_flag" "$PARSED_NAME" "$PARSED_SECRET"
  done
}

main() {
  if [ "$#" -lt 2 ]; then
    usage
    exit 1
  fi

  parse_pair "$1"
  BACKEND_USERNAME="$PARSED_NAME"
  BACKEND_PASSWORD="$PARSED_SECRET"
  shift

  DEVICE_PAIRS=("$@")

  generate_certs
  write_acl_file
  generate_password_file

  cat <<EOF
Generated development security artifacts:
  ACL: $ACL_FILE
  Password file: $PASSWORD_FILE
  CA certificate: $CERT_DIR/ca.crt
  Broker certificate: $CERT_DIR/server.crt
  Broker key: $CERT_DIR/server.key

Set the backend environment like this:
  MQTT_TLS_ENABLED=true
  MQTT_BROKER_URI=ssl://localhost:8883
  MQTT_CA_CERT_PATH=$CERT_DIR/ca.crt
  MQTT_USERNAME=$BACKEND_USERNAME
  MQTT_PASSWORD=<your backend password>
EOF
}

main "$@"
