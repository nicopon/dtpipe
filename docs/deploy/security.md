# Security, network and encryption

[← Deploying](README.md)

## HTTPS and reverse proxy

The coordinator listens on plain HTTP and does not terminate TLS. Put a TLS proxy in front and set
`Coordinator__PublicUrl` once (scheme, host, optional port, no path):

```bash
Coordinator__PublicUrl=https://coordinator.example
```

The coordinator ignores `Host` and `X-Forwarded-*` headers and uses `Coordinator__PublicUrl` for
OAuth metadata, sign-in redirects, and `Secure` cookies.

Proxy requirements:

- **Control plane (`/node-channel`):** Allow WebSocket upgrades and long-lived connections.
- **Pages' live stream (`/api/events`):** A WebSocket too, with no fallback. Without it the pages
  load but never update, and their status pill says *no live updates*.
- **Data plane (`/transportr`):** Allow SSE and unbuffered HTTP streams. On nginx, set
  `proxy_request_buffering off`, `proxy_http_version 1.1`, and `client_max_body_size 0`.

## Secrets and keys

- Pass `Coordinator__ConnectionString`, `Coordinator__Library__Remote__Token`,
  `Coordinator__Ui__ClientSecret`, `Coordinator__Bootstrap__*`, and `DtPipeNode__Oidc__ClientSecret`
  as environment variables or `@path` files, never CLI arguments.
- A key (`dtp_<id>_...`) is shown once when it is made; the coordinator keeps only its hash and
  never logs it.
- Restrict access to container inspection (`docker inspect`, pod specs) wherever secrets are passed
  as environment variables.
- The library keeps every version of a pipeline, and its remote a copy. A save that holds a
  credential as a value is refused (422), whichever client sends it, and the refusal names where it
  stands: write `${{NAME}}` or `keyring://alias`. It knows common keys only, and it takes a
  comparison such as `WHERE token_count = 5` for a credential: write `WHERE 5 = token_count`.

## What leaves a data node

```bash
DtPipeNode__ServeBrickText=true \
  dtpipe node --name shop --coordinator "$COORDINATOR_URL" \
  --client-secret '${{DTPIPE_NODE_KEY}}' --job bricks.yaml
```

A node announces each brick's id, title, description, version, parameters and cursor, and the names
of its variables, never their values. Rows leave it when a designer previews a brick or a check
samples one, and the coordinator logs each preview under the designer's name. Where the brick
carries steps, those rows are the ones its steps produce:
[Bricks that hide what they read](../distributed.md#bricks-that-hide-what-they-read).

A brick's text stays on its node unless the host sets `DtPipeNode__ServeBrickText=true`, as above.
A designer then reads it with **Read from** in the brick's **YAML** tab on **Nodes**. The
coordinator logs the read under their name, never the text, and keeps nothing. Any other node
refuses the read by name.

Pitfalls:

- `dtpipe node` refuses a brick holding a credential it recognises; it knows common keys only.
- A .NET node host checks nothing: keep every secret in a `${{NAME}}` or `keyring://` reference.
- The setting is per host: give every replica of a node the same value.

## Runner isolation and network egress

A runner hosts no data and runs pipeline steps (`--sql`, JavaScript, transformers) from any allowed
flow in isolated per-run directories under `/state`, with no access to disk endpoints or host
environment variables. Bound concurrent work with `DtPipeNode__MaxRuns` (default `8` in
`deploy/compose.yaml`; a host that offers bricks also bounds its reads with
`DtPipeNode__MaxBrickReads`) and container memory limits.

By default, the runner entrypoint installs `iptables`/`ip6tables` egress rules as `root`, reads
`@path` secrets, and drops privileges to `1654:1654` with no capabilities:

```bash
docker run -d --init --cap-add NET_ADMIN \
  -e DTPIPE_EGRESS_ALLOW=10.20.0.0/24 \
  -v "$PWD/runner.key:/run/secrets/runner.key:ro" \
  -e DtPipeNode__CoordinatorUrl=http://coordinator:8080 \
  -e DtPipeNode__Oidc__ClientSecret=@/run/secrets/runner.key \
  ghcr.io/nicopon/dtpipe-runner:latest
```

| Mode | Configuration | Behavior |
|:---|:---|:---|
| Restricted egress (recommended) | `DTPIPE_EGRESS_ALLOW=<CIDR,...>` | Allows outbound only to listed CIDRs (coordinator + IdP), loopback, and port 53 of the container's DNS resolvers; inbound replies only. Requires `NET_ADMIN` (plus `SETUID`, `SETGID`, `SETPCAP` if `cap_drop: ALL`). Startup fails if rules cannot be applied |
| No in-container rules | `DTPIPE_EGRESS_ALLOW` empty | Drops to `1654` without `NET_ADMIN`, logs a warning, installs no rules |
| External policy (Kubernetes) | `DTPIPE_EGRESS_RULES=off` | Enforces no rules; pair with a Kubernetes `NetworkPolicy` and `allowPrivilegeEscalation: false` with no capabilities |

Pitfalls:

- `DTPIPE_EGRESS_ALLOW` accepts IPv4/IPv6 CIDR masks only, not DNS hostnames; list the coordinator
  and identity provider subnets or fixed IPs.
- A Docker bridge subnet mask includes the host gateway and every port published on the host.
- The container's DNS resolver (Docker's on `127.0.0.11`, Podman's on the network gateway) still
  resolves external names even when egress to their IPs is blocked.
- `docker exec` runs as root with container capabilities; restrict `docker exec` access.

## Sealing the data plane

Rows traverse the coordinator's hub in clear unless nodes seal them. Generate one
32-byte key for all nodes and pass it to every node (`dtpipe node` and runner containers):

```bash
(umask 077; openssl rand -base64 32 > e2e.key)

# Data node
dtpipe node --name shop --coordinator "$COORDINATOR_URL" \
  --client-secret '${{DTPIPE_NODE_KEY}}' --e2e --e2e-key "@$PWD/e2e.key" --job bricks.yaml

# Runner container
docker run -d --init --cap-add NET_ADMIN -e DTPIPE_EGRESS_ALLOW=10.20.0.0/24 \
  -v "$PWD/runner.key:/run/secrets/runner.key:ro" \
  -v "$PWD/e2e.key:/run/secrets/e2e.key:ro" \
  -e DtPipeNode__CoordinatorUrl=http://coordinator:8080 \
  -e DtPipeNode__Oidc__ClientSecret=@/run/secrets/runner.key \
  -e DtPipeNode__EndToEndEncryption__Enabled=true \
  -e DtPipeNode__EndToEndEncryption__PreSharedKey=@/run/secrets/e2e.key \
  ghcr.io/nicopon/dtpipe-runner:latest
```

| Level | Configuration | Node drawer | Protects against |
|:---|:---|:---|:---|
| `none` | default | `in clear` | Nothing: the hub and a TLS-terminating proxy read the rows |
| `encrypted` | `--e2e` / `Enabled=true` | `sealed` | Hub and TLS-terminating proxies reading row payloads (tampering undetected) |
| `encrypted-psk` | `--e2e` + `--e2e-key` / `PreSharedKey` | `sealed, key` | Payload reading and stream alteration by the hub |

What the coordinator checks and reports:

- **Per node:** Each node announces its level and key fingerprint (never the key); mixed replicas
  show a warning on **Nodes**, in the strip above its views and in the node's drawer, to allow
  rolling updates.
- **Per edge:** **Deploy** and **Run** refuse mismatched ends before launch, naming the edge and
  each end's state. Studio's **Problems** tab warns before **Publish**.
- **Minimum policy:** Set `Coordinator__DataPlane__RequiredProtection` (`none`, `encrypted`, or
  `encrypted-psk`) so replicas below the floor are marked `below the minimum` and never scheduled.
- **Per run:** The **Runs** page records the protection applied by each end (`in clear`, `sealed`,
  `sealed, key`, or `unknown`) and flags altered or mismatched edges as the failure cause.

Pitfalls:

- Mount the E2E key on nodes only, never on the coordinator.
- Key rotation requires restarting all nodes with the new key.
- Sealing hides row payloads, not pipeline topology or edge row counts.
- Offline nodes are verified when a run is placed rather than at deploy time.

---

See [Node host settings](../../REFERENCE.md#node-host-settings-dtpipenode__) and
[Coordinator settings](../../REFERENCE.md#coordinator-settings-coordinator__).
