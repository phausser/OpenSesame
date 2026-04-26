#!/usr/bin/env sh

set -eu

CONFIG_DIR="${CONFIG_DIR:-/work/config}"
CERT_DIR="${CERT_DIR:-/work/certs}"
PASSWORD_FILE="$CONFIG_DIR/passwords"
ACL_TEMPLATE="$CONFIG_DIR/mosquitto.acl.template"
ACL_FILE="$CONFIG_DIR/mosquitto.acl"
BACKEND_USERNAME="${BACKEND_USERNAME:-open-sesame-backend}"
BACKEND_PASSWORD="${BACKEND_PASSWORD:-backend-secret}"
DEVICE_CREDENTIALS="${DEVICE_CREDENTIALS:-front-door:front-door-secret,side-door:side-door-secret}"

mkdir -p "$CONFIG_DIR" "$CERT_DIR"

if [ ! -f "$ACL_TEMPLATE" ]; then
  echo "Missing ACL template: $ACL_TEMPLATE" >&2
  exit 1
fi

escaped_backend_username="$(printf '%s' "$BACKEND_USERNAME" | sed 's/[\/&]/\\&/g')"
sed "s/__BACKEND_USERNAME__/$escaped_backend_username/g" "$ACL_TEMPLATE" > "$ACL_FILE"

openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout "$CERT_DIR/ca.key" \
  -out "$CERT_DIR/ca.crt" \
  -days 365 \
  -subj "/CN=open-sesame-dev-ca" >/dev/null 2>&1

openssl req -newkey rsa:2048 -nodes \
  -keyout "$CERT_DIR/server.key" \
  -out "$CERT_DIR/server.csr" \
  -subj "/CN=mosquitto" >/dev/null 2>&1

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

mosquitto_passwd -b -c "$PASSWORD_FILE" "$BACKEND_USERNAME" "$BACKEND_PASSWORD"

OLD_IFS="$IFS"
IFS=","
for pair in $DEVICE_CREDENTIALS; do
  name="${pair%%:*}"
  secret="${pair#*:}"
  if [ -z "$name" ] || [ "$name" = "$pair" ] || [ -z "$secret" ]; then
    echo "Invalid DEVICE_CREDENTIALS entry: $pair" >&2
    exit 1
  fi
  mosquitto_passwd -b "$PASSWORD_FILE" "$name" "$secret"
done
IFS="$OLD_IFS"

echo "Generated Mosquitto development security artifacts in /work"
