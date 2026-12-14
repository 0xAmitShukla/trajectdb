# Raw Kubernetes workload examples

Prefer the [Helm installation guide](../../docs/operations/kubernetes.md) for new clusters. These examples use fixed names and a separate configuration. Review the namespace, service account, storage classes, NetworkPolicy, ConfigMap endpoints, bucket and per-pod prefixes before use.

## Prerequisites

- Use a verified multi-architecture manifest digest for the release tag matching [Cargo.toml](../../Cargo.toml). Set `TRAJECTDB_IMAGE_DIGEST` to the full `sha256:…` value from your release verification process. The raw YAML intentionally contains an unresolved digest. The renderer checks the version and digest format. It cannot verify signatures or prove that a digest belongs to a tag.
- Provision Secrets through your secret manager. [secrets-example.yaml](secrets-example.yaml) is a schema example. Replace **every** placeholder. For a new KeyRing generate a fresh value with `openssl rand -hex 32` and securely store the output. Never regenerate keys for existing data.
- The raw shard and coordinator examples mount `trajectdb-mesh-tls` using `ca.crt`, `tls.crt` and `tls.key`. The shared leaf needs all shard DNS names, plus client and server use. For separate per-pod peer certificates use Helm. The Helm default (`meshTls.perPodCerts=true`, `meshTls.csi.enabled=false`) puts every shard's certificate and private key in one `trajectdb-mesh-tls` Secret that each shard pod mounts, so it does not isolate private keys; set `meshTls.csi.enabled=true` with `cert-manager-csi-driver` when each pod must hold only its own key. Raft peers require their individual pod certificates. Keep the public, mesh and Raft CAs separate.
- Install the Prometheus Operator CRDs before using `servicemonitor.yaml`. Keep plaintext health traffic internal.

## Render and review

From the repository root, update the legacy `0.3.0` image references in the YAML manifests to your verified multi-architecture digest before applying (or prefer the Helm chart in `deploy/helm/trajectdb`):

<!-- illustrative -->
```bash
grep -n 'image: ghcr.io/future-agi/trajectdb' deploy/kubernetes/*.yaml
# Replace the tag with your verified digest (e.g. v1.12.0@sha256:<digest>) before `kubectl apply`.
```

Apply the namespace and service account first. Once the Secrets and ConfigMap exist, apply the reviewed network policies and workload resources. Check the Raft quorum, shard startup and coordinator endpoints, then verify ingestion and read-back before opening traffic. Use [the operating guide](../../docs/operations/production-deployment.md) for maintenance and rollback.
