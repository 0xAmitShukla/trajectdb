# First-run troubleshooting

Start with the command, binary version and server log. Keep credentials and request bodies out of shared logs.

| Symptom | Likely cause | Check or fix |
| --- | --- | --- |
| Unknown flag | The option belongs to another command or release. | Compare `trajectdb --help` with [configuration](../reference/configuration.md) for that command. Reader cache sizes use MiB. |
| Refusal to bind a public address | TLS or authentication is missing. | Use `127.0.0.1` locally. For a service, configure [both](authentication.md). |
| Address already in use | Another process holds the port. | Pick a free loopback port and update every client URL. Do not stop an unrelated service. |
| Python `OSError` loading `libtrajectdb` | Missing native library or architecture mismatch. | Build the matching shared library and set `TRAJECTDB_LIB_PATH` as described in [embedded mode](embedded.md). |
| Studio unreachable | Studio and the database listen on different addresses. | Use the [Studio guide](../guides/trajectdb-studio.md) and set the target to the database URL, normally `http://127.0.0.1:4318` locally. |
| HTTP 401 | Missing, stale or rejected credential. | Repeat the [authenticated query check](authentication.md#verify). A public health probe does not test the key. |
| HTTP 403 | Role, scope, Host or Origin restriction. | Confirm the role and allowed origin with the operator. Check the server response before changing access. |
| Download 404 | Wrong tag or asset name. | Check [release artifacts](access.md) and the platform listed for the exact release. |
| `ImagePullBackOff` | Image tag, digest or registry authorization failed. | Check the rendered image reference and the namespace’s pull secret. |
| `CreateContainerConfigError` | Missing Secret, key or ConfigMap. | Compare pod events and mounted key names with the [Kubernetes prerequisites](../operations/kubernetes.md). |

For an already running service, see [operations troubleshooting](../operations/troubleshooting.md).
