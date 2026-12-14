# Deploy TrajectDB

Use the [production deployment guide](operations/production-deployment.md) for server and container configuration, [Helm installation](operations/kubernetes.md) for cloud settings and [key management](operations/key-management.md) before the first production write.

---

## Try locally

<!-- illustrative -->
```bash
# Option A: Build from source
cargo build --locked --release --bin trajectdb
./target/release/trajectdb quickstart
```

Alternatively, use the [installer](getting-started/installation.md) where the
repository and release are accessible. Review the script before running it.
The checksum covers the release archive. The bootstrap script itself is separate.

<!-- illustrative -->
```bash
# Option B: Linux amd64/arm64 and macOS arm64 — download, inspect, then run
curl -fsSL https://raw.githubusercontent.com/future-agi/trajectdb/main/scripts/install.sh -o /tmp/trajectdb-install.sh
less /tmp/trajectdb-install.sh
bash /tmp/trajectdb-install.sh
rm -f /tmp/trajectdb-install.sh
"$HOME/.local/bin/trajectdb" quickstart
```

Open `http://127.0.0.1:4318/ui` for the demo.

## Deployment paths

- For Docker or PaaS, use [TLS, API key and object-store mounts](operations/production-deployment.md#docker-and-single-container-platforms). The default image `CMD` binds `0.0.0.0:4318`, which exits at the non-loopback guard unless TLS + API keys or `--allow-insecure-bind` are supplied.
- For [local Compose](operations/production-deployment.md#local-compose), create development material with [scripts/generate_compose_secrets.sh](https://github.com/future-agi/trajectdb/blob/main/scripts/generate_compose_secrets.sh).
- For [isolated local Kubernetes](operations/kubernetes.md#local-kubernetes), `values-local-dev.yaml` disables TLS and authentication and sets the dev-only `allowInsecureBind: true`, so the chart passes `--allow-insecure-bind` to the shard and coordinator pods. No extra patch is needed. Do not publish ports.
- For [EKS, GKE, AKS and MinIO](operations/kubernetes.md#cloud-overlays), provide the [required Secrets](operations/kubernetes.md#secret-inventory) first. GKE uses `objectStore.uri=gs://BUCKET` and Workload Identity. See the binding steps in the Helm guide.
