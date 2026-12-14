# Install TrajectDB

TrajectDB compiles to a **single binary** with no external database daemon or JVM runtime (no ZooKeeper, Keeper, Kafka, or ClickHouse Server). On Linux, the default `full` build compiles C dependencies (`zstd-sys` / `libzstd` and `ring`) and links `glibc` dynamically. Deploy on macOS (`arm64`), Linux (`x86_64` / `aarch64`), Docker, or Kubernetes.

For the files each release publishes, the container image and SDK installs, see [Release artifacts and SDKs](access.md).

---

## Build from source

Use stable Rust supporting the [package's minimum version](https://github.com/future-agi/trajectdb/blob/main/Cargo.toml) (`1.88+`, Edition 2024) and a C toolchain (`build-essential` on Ubuntu/Debian or Xcode Command Line Tools on macOS). The default `full` build compiles native C/assembly code for `ring` and `zstd-sys` (`libzstd`), and Linux release targets link dynamically against `glibc`. Intel macOS users need a source build. No `cmake`, `protoc`, or OpenSSL system headers are required.

<!-- illustrative -->
```bash
git clone https://github.com/future-agi/trajectdb.git
cd trajectdb
cargo build --locked --release --bin trajectdb
mkdir -p "$HOME/.local/bin"
install -m 0755 "${CARGO_TARGET_DIR:-target}/release/trajectdb" "$HOME/.local/bin/trajectdb"
export PATH="$HOME/.local/bin:$PATH"
```

Add the `export PATH=...` line to your shell profile for new terminals (or use `sudo install -m 0755 ... /usr/local/bin/trajectdb`). Check subcommand-specific flags on `serve --help` and `reader --help`, since top-level `--help` shows only a summary.

<!-- test -->
```bash
trajectdb --version
trajectdb serve --help | grep -F -- '--grpc-bind'
trajectdb reader --help | grep -F -- '--object-store-prefixes'
```

---

## Download a prebuilt release

The [release workflow](https://github.com/future-agi/trajectdb/blob/main/.github/workflows/release.yml) builds three platforms: `linux-amd64` (glibc), `linux-arm64` (glibc), and `darwin-arm64`. There is no Linux `musl` or Intel macOS prebuilt binary; an older `glibc` may require building from source.

From a trusted checkout, `./scripts/install.sh` downloads release assets by default (even inside a clone) unless you set `TRAJECTDB_BUILD_LOCAL=1`. It installs to `$HOME/.local/bin` (add it to `PATH`). See [Release artifacts and SDKs](access.md) for the asset list and offline installs, or run this manual Bash download from the release (keeping the original archive filename so `SHA256SUMS.txt` verification matches exactly):

<!-- illustrative -->
```bash
(
  set -euo pipefail
  case "$(uname -s)-$(uname -m)" in
    Linux-x86_64) platform=linux-amd64 ;;
    Linux-aarch64|Linux-arm64) platform=linux-arm64 ;;
    Darwin-arm64) platform=darwin-arm64 ;;
    *) echo 'Build locally for this platform' >&2; exit 1 ;;
  esac
  version="${TRAJECTDB_VERSION:-v1.12.0}"
  archive="trajectdb-${version}-${platform}.tar.gz"
  base="https://github.com/future-agi/trajectdb/releases/download/${version}"
  stage="$(mktemp -d)"
  cd "$stage"
  curl -fsSL "$base/$archive" -o "$archive"
  curl -fsSL "$base/SHA256SUMS.txt" -o SHA256SUMS.txt
  awk -v name="$archive" 'NF==2 && $2==name {print; n++} END {exit n!=1}' SHA256SUMS.txt > selected.sha256
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -c selected.sha256
  else
    shasum -a 256 -c selected.sha256
  fi
  tar -xzf "$archive" trajectdb
  mkdir -p "$HOME/.local/bin"
  install -m 0755 trajectdb "$HOME/.local/bin/trajectdb"
)
export PATH="$HOME/.local/bin:$PATH"
```

---

## Docker

The [prebuilt image](https://github.com/future-agi/trajectdb/blob/main/deploy/Dockerfile.prebuilt) and [source Dockerfile](https://github.com/future-agi/trajectdb/blob/main/Dockerfile) run as UID `10001` with a default `CMD` binding `0.0.0.0:4318`. Running `docker run` with no extra arguments exits at the non-loopback security guard because non-loopback binds require both TLS (`--tls-cert` + `--tls-key`) and API keys (`--api-keys-file` or `TRAJECTDB_API_KEYS`), or `--allow-insecure-bind` for isolated local demos.

### Docker with TLS and API keys

Run [`scripts/generate_compose_secrets.sh`](https://github.com/future-agi/trajectdb/blob/main/scripts/generate_compose_secrets.sh) once from the repository root to generate a local CA, server/client certificates with SANs (`localhost`, `127.0.0.1`, and Compose hostnames), API keys, and a KMS key in `./deploy/local-secrets/`. Never use these generated demo credentials in production.

<!-- illustrative -->
```bash
./scripts/generate_compose_secrets.sh
docker run --rm -d --name trajectdb-keyed \
  -p 127.0.0.1:4318:4318 -v trajectdb_secure:/data \
  -v "$PWD/deploy/local-secrets:/run/secrets:ro" \
  ghcr.io/future-agi/trajectdb:v1.12.0 serve \
  --data /data --bind 0.0.0.0:4318 \
  --tls-cert /run/secrets/server.crt \
  --tls-key /run/secrets/server.key \
  --api-keys-file /run/secrets/api-keys
until curl --cacert deploy/local-secrets/ca.crt -fsS https://127.0.0.1:4318/readyz >/dev/null; do sleep 0.5; done
docker stop trajectdb-keyed
```

### Isolated local demo without authentication

**Warning:** Without authentication configured, any caller reaching these ports has administrator access and PGwire skips authentication. Publish ports on `127.0.0.1` only on an isolated development host with disposable data.

<!-- illustrative -->
```bash
docker run --rm -d --name trajectdb-demo \
  -p 127.0.0.1:4317:4317 \
  -p 127.0.0.1:4318:4318 \
  -p 127.0.0.1:5432:5432 \
  -p 127.0.0.1:8081:8081 \
  -p 127.0.0.1:9000:9000 \
  -v trajectdb_data:/data \
  ghcr.io/future-agi/trajectdb:v1.12.0 serve \
  --data /data \
  --bind 0.0.0.0:4318 \
  --grpc-bind 0.0.0.0:4317 \
  --pg-bind 0.0.0.0:5432 \
  --health-bind 0.0.0.0:8081 \
  --clickhouse-tcp-port 9000 \
  --allow-insecure-bind
```

### Docker Compose

Stop any standalone server holding port `4318`. Generate `./deploy/local-secrets/` first with `./scripts/generate_compose_secrets.sh`, then pass `--env-file deploy/local-secrets/compose.env` for MinIO credentials required by [Compose](https://github.com/future-agi/trajectdb/blob/main/docker-compose.yml):

<!-- illustrative -->
```bash
./scripts/generate_compose_secrets.sh
docker compose --env-file deploy/local-secrets/compose.env up --build -d
until curl --cacert deploy/local-secrets/ca.crt -fsS https://127.0.0.1:4318/readyz >/dev/null; do sleep 0.5; done
```

---

## Kubernetes with Helm

The [Helm chart](https://github.com/future-agi/trajectdb/blob/main/deploy/helm/trajectdb/values.yaml) defaults `tls.enabled=true`, `auth.enabled=true`, `kms.enabled=true`, `objectStore.primary=true`, and `image.tag` to `v1.12.0` (`v<Chart.appVersion>`). It mounts pre-existing Kubernetes Secrets. The chart sets no image pull secret. For a registry or mirror that requires login, the example below attaches one to the service account.

The shard and Raft volume claims request the storage class `fast-nvme` by default (`shards.storageClassName` and `raft.storageClassName` in `values.yaml`). On a cluster without a StorageClass of that name, such as a stock or kind cluster, the claims stay `Pending` and `helm --wait` times out. Run `kubectl get storageclass` and export `TDB_STORAGE_CLASS` with an existing class name. The command below passes it for both claims. A values file can instead set both keys to `""`, which omits `storageClassName` so the cluster's default class applies.

Prepare a restricted directory outside the repository (`export TDB_SECRETS=/abs/path/to/secrets`) with:

* `public/tls.crt`, `public/tls.key` for `trajectdb.trajectdb.svc.cluster.local` (and ingress DNS).
* `mesh/ca.crt` and per-pod leaf pairs (`<pod>.crt`, `<pod>.key`) for `trajectdb-shard-0.trajectdb-shards.trajectdb.svc.cluster.local`, `trajectdb-shard-1...`, `trajectdb-shard-2...` (never share CA private keys inside pod Secrets).
* `raft/ca.crt` and per-pod leaf pairs for `trajectdb-raft-0.trajectdb-raft.trajectdb.svc.cluster.local` and peers (only required when `multiRaft.enabled=true` or external Raft is enabled).
* `coordinator-mesh/` (`ca.crt`, `tls.crt`, `tls.key`) with SAN `trajectdb-coordinator.trajectdb.svc.cluster.local`.
* `raft-client/` (`ca.crt`, `tls.crt`, `tls.key`) signed by the Raft CA with SAN `trajectdb-coordinator.trajectdb.svc.cluster.local`.
* `api-keys` (`role:key` lines including an admin key), `kms-keys` (`openssl rand -hex 32` or KeyRing JSON), `s3.env` (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`), and, only for a registry or mirror that requires login, `ghcr.json` (Docker config with pull credentials). Without it, skip the `trajectdb-ghcr` Secret and the `patch serviceaccount` command.

<!-- illustrative -->
```bash
d="${TDB_SECRETS:?provide an absolute secrets directory}"
kubectl create namespace trajectdb
kubectl -n trajectdb create secret tls trajectdb-public-tls \
  --cert="$d/public/tls.crt" --key="$d/public/tls.key"
kubectl -n trajectdb create secret generic trajectdb-mesh-tls --from-file="$d/mesh/"
kubectl -n trajectdb create secret generic trajectdb-coordinator-mesh-tls --from-file="$d/coordinator-mesh/"
kubectl -n trajectdb create secret generic trajectdb-raft-tls --from-file="$d/raft/"
kubectl -n trajectdb create secret generic trajectdb-raft-client-tls --from-file="$d/raft-client/"
kubectl -n trajectdb create secret generic trajectdb-auth --from-file=api-keys="$d/api-keys"
kubectl -n trajectdb create secret generic trajectdb-kms --from-file=kms-keys="$d/kms-keys"
kubectl -n trajectdb create secret generic trajectdb-s3-creds --from-env-file="$d/s3.env"
kubectl -n trajectdb create secret generic trajectdb-ghcr --type=kubernetes.io/dockerconfigjson \
  --from-file=.dockerconfigjson="$d/ghcr.json"
kubectl -n trajectdb create serviceaccount trajectdb-sa
kubectl -n trajectdb patch serviceaccount trajectdb-sa \
  -p '{"imagePullSecrets":[{"name":"trajectdb-ghcr"}]}'
helm upgrade --install trajectdb ./deploy/helm/trajectdb -n trajectdb \
  --set serviceAccount.create=false --set serviceAccount.name=trajectdb-sa \
  --set image.tag=v1.12.0 --set-string objectStore.uri="s3://${TDB_BUCKET:?set bucket name}" \
  --set-string objectStore.region="${AWS_REGION:?set region}" \
  --set-string shards.storageClassName="${TDB_STORAGE_CLASS:?set an existing StorageClass}" \
  --set-string raft.storageClassName="${TDB_STORAGE_CLASS}" --wait
```

---

## Verify a local binary

Run this on an isolated machine with port `4318` free. It starts a temporary loopback-only node, waits for `/readyz`, and queries `system.tables`.

<!-- test -->
```bash
work="$(mktemp -d)"
trajectdb serve --data "$work/data" --bind 127.0.0.1:4318 >"$work/server.log" 2>&1 &
pid=$!
until curl -fsS http://127.0.0.1:4318/readyz >/dev/null; do sleep 0.5; done
kill -0 "$pid"
curl -fsS http://127.0.0.1:4318/healthz
trajectdb doctor --url http://127.0.0.1:4318
trajectdb query --url http://127.0.0.1:4318 "SELECT name FROM system.tables ORDER BY name LIMIT 5"
kill "$pid"
wait "$pid" || true
unset pid
```

Continue with the [Quickstart](quickstart.md) or the [CLI Reference](../interfaces/cli-reference.md).
