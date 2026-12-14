#!/usr/bin/env bash
# Generate isolated local TLS certificates, API keys, KMS key, and MinIO credentials
# under ./deploy/local-secrets/ for `docker compose --env-file deploy/local-secrets/compose.env up`.
# Local development only — never reuse these credentials in production.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
dest=${1:-deploy/local-secrets}
if ! mkdir -p "$dest"; then
  echo "Cannot create $dest." >&2
  exit 1
fi
if [ -e "$dest/ca.crt" ] || [ -e "$dest/kms-keys" ] || [ -e "$dest/api-keys" ]; then
  echo "$dest already contains generated secrets. Remove or reuse existing keys for existing volumes." >&2
  exit 1
fi

ca_key="$dest/.ca.key"
cd "$dest"
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj /CN=TrajectDB-Compose-CA \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign \
  -keyout .ca.key -out ca.crt

for role in server client; do
  openssl req -new -newkey rsa:2048 -nodes -subj "/CN=trajectdb-$role" \
    -keyout "$role.key" -out "$role.csr"
  {
    echo "basicConstraints=critical,CA:FALSE"
    echo "extendedKeyUsage=${role}Auth"
    if [ "$role" = server ]; then
      echo "subjectAltName=DNS:localhost,IP:127.0.0.1,DNS:trajectdb-coordinator,DNS:trajectdb-shard-0,DNS:trajectdb-shard-1,DNS:trajectdb-shard-2"
    fi
  } > "$role.ext"
  openssl x509 -req -in "$role.csr" -days 30 -CA ca.crt -CAkey .ca.key \
    -CAcreateserial -extfile "$role.ext" -out "$role.crt"
  rm -f "$role.csr" "$role.ext"
done
rm -f ca.srl

openssl rand -hex 32 > kms-keys
printf 'admin:%s\n' "$(openssl rand -hex 32)" > api-keys
{
  printf 'MINIO_ROOT_USER=%s\n' "$(openssl rand -hex 8)"
  printf 'MINIO_ROOT_PASSWORD=%s\n' "$(openssl rand -hex 24)"
} > compose.env

# UID 10001 inside containers reads the mounted ./deploy/local-secrets directory (:ro).
chmod 0755 .
chmod 0400 .ca.key compose.env
chmod 0444 ca.crt server.crt server.key client.crt client.key api-keys kms-keys
echo "Generated local Compose secrets in $dest (pass --env-file $dest/compose.env to docker compose)."
