# Security model

## Assets and trust boundaries {#boundaries}

Treat prompts, traces, tenant identifiers, embeddings, imported tables and query results as sensitive. Protect backups, write-ahead logs, object-store manifests, key material, checkpoints and audit records under equivalent access controls.

Separate untrusted clients, database operators, replica peers, storage services and the identity provider. A coordinator forwards work across the shard boundary. A trusted endpoint, an authenticated user and an authorized table operation are separate decisions. Keep Studio and agent integrations inside the client trust boundary.

## Listener defaults {#listeners}

| Entry point | Initial posture and action |
| --- | --- |
| `serve` HTTP and `reader` HTTP | [Loopback by default](../reference/configuration.md#serve). On a fresh unconfigured writer, anonymous callers have administrative access. Readers restrict mutations. Configure TLS and keys before sharing. |
| `quickstart` | Loopback HTTP and PGwire. Treat the seeded data as disposable. |
| `coordinator` | The [configured bind default](../reference/configuration.md#coordinator) includes external interfaces. Choose an explicit bind, TLS, client authentication and trusted shard certificates. |
| ClickHouse TCP, PGwire and gRPC on `serve` | Disabled until configured. Check credentials independently on every enabled protocol. |
| `--health-bind` and `/metrics` | A dedicated probe bind is optional and plaintext. Restrict network access, including to probes exposed through the primary listener. |
| Raft and replication | Enable only on a private network with authenticated peers and distinct identities. Do not expose the control plane through client ingress. |
| Studio | Restrict to the operator workstation and review [profile and proxy handling](../guides/studio-troubleshooting.md). |

## Cryptography and responsibility {#implementation}

The project uses TLS libraries from the [dependency manifest](https://github.com/future-agi/trajectdb/blob/main/Cargo.toml). The [enterprise module](https://github.com/future-agi/trajectdb/blob/main/src/security/enterprise.rs) also contains project-written JWT parsing, claim validation and RSA verification code. Do not infer external certification from a self-test or dependency scan.

At-rest encryption depends on configuration and key availability. It does not protect data returned to an authorized client. Plan [key recovery](key-management.md), including access to historical keys, before enabling encryption.

## Hardening checklist {#hardening}

- Use the [role rules](../getting-started/authentication.md#roles) and give readers explicit read-only identities.
- Restrict database files, volumes, object-store prefixes, service identities and backups separately.
- Test an allowed read, a rejected write and a cross-tenant denial in staging. Check audit delivery after a restart.
- Restrict egress to intended identity, storage and integration endpoints. Review incoming data before sending it to tools or agents.

Follow the [security policy](../project/security.md) for private reports.

## Limits

Network policy, secret provisioning and retention are operator responsibilities. The bind guard cannot validate your external ingress configuration.

## Not supported

Browser controls and local UI restrictions do not substitute for database authorization.
