# Deploying the coordinator and runner

[← Distributed pipelines](../distributed.md)

The coordinator and runner ship as container images on GHCR (`ghcr.io/nicopon/dtpipe-coordinator`
and `ghcr.io/nicopon/dtpipe-runner`, `linux/amd64` and `linux/arm64`, tagged `<version>`,
`<major>.<minor>`, and `latest`). Each release also attaches a standalone coordinator archive
(`dtpipe-coordinator-<platform>`), which needs `git` on `PATH` and, on Linux, ICU (`libicu`).

| Scenario | Storage & library | Guide |
|:---|:---|:---|
| Local trial | SQLite on a volume | [`deploy/compose.yaml`](../../deploy/README.md) |
| Single host (Docker) | SQLite on `/state` | [Below](#single-host-docker-sqlite) |
| Production / Kubernetes / PaaS | PostgreSQL or SQL Server + Git remote | [Below](#managed-container-platform-or-paas) |

There is no image for the `dtpipe` CLI or a generic data node: declare data nodes with
`dtpipe node` or [`AddDtPipeNode`](../dotnet.md#a-service-as-a-node). Build images from source with
[`deploy/README.md`](../../deploy/README.md#building-from-source).

## Single-host Docker (SQLite)

Generate the first administrator key, owned by `1654:1654`, the coordinator's user:

```bash
mkdir -p secrets
dtpipe keygen admin --out secrets/admin.key
chmod 600 secrets/admin.key && sudo chown 1654:1654 secrets/admin.key

docker run -d --init --name coordinator -p 8080:8080 \
  -v coordinator-state:/state -v "$PWD/secrets":/secrets:ro \
  -e Coordinator__Initialize=true \
  -e Coordinator__PublicUrl=https://coordinator.example \
  -e Coordinator__Bootstrap__AdminKey=@/secrets/admin.key \
  ghcr.io/nicopon/dtpipe-coordinator:latest
```

The coordinator serves plain HTTP on port 8080: put a TLS proxy in front of it at
`Coordinator__PublicUrl` ([HTTPS and reverse proxy](security.md#https-and-reverse-proxy)). Its
cookies are `Secure`, so people sign in through the proxy, never on port 8080.

Sign in at `Coordinator__PublicUrl` with the key `sudo cat secrets/admin.key` prints (the file is
the coordinator's user's now), then create node, runner, monitor, and launcher keys in **Access**.
Remove `Coordinator__Initialize=true` after the first start so a missing volume halts startup
instead of re-initializing empty rights.

## Managed container platform or PaaS

On managed platforms (App Service sidecars, Container Apps, Kubernetes), keep state in a database
and a Git remote so containers need no shared writable volume:

```bash
# Coordinator
Coordinator__PublicUrl=https://coordinator.example
Coordinator__Store=postgresql                          # or sqlserver
Coordinator__ConnectionString=@/secrets/state.connection
Coordinator__Library__Remote__Url=https://git.example/team/library.git
Coordinator__Library__Remote__Token=@/secrets/git.token
Coordinator__Bootstrap__AdminKey=@/secrets/admin.key
Coordinator__Bootstrap__Identities__0__Id=runner-1
Coordinator__Bootstrap__Identities__0__Groups__0=runner
Coordinator__Bootstrap__Identities__0__Runner=true
Coordinator__Bootstrap__Identities__0__Key=@/secrets/runner-1.key
Coordinator__Initialize=true                           # first start only

# Sidecar runner
DtPipeNode__Name=runner-1
DtPipeNode__CoordinatorUrl=http://127.0.0.1:8080
DtPipeNode__Oidc__ClientSecret=@/secrets/runner-1.key
DTPIPE_EGRESS_RULES=off
```

- **Volume permissions:** Keep `/state` on the container's own disk (owned by `1654`) rather than a
  mounted platform volume that blocks `1654` writes.
- **Managed PostgreSQL:** Add `SSL Mode=Require` to `Coordinator__ConnectionString`.
- **Git remote:** The token's account must be able to push to `main`, a protected one
  included: see [The library's Git remote](storage-and-ha.md#the-librarys-git-remote).
- **Two addresses:** Sidecar runners connect to `http://127.0.0.1:8080` while fetching key tokens
  from `Coordinator__PublicUrl`.
- **Runner ingress:** The runner opens outbound connections only and listens on no port.
- **Non-overlapping updates:** Use a single revision or Kubernetes `Recreate` so the new coordinator
  does not collide with the old database lock.
- **Empty variables:** Any empty environment variable is treated as unset.

## Operational checklist

| Item | Requirement |
|:---|:---|
| Init process | Run both containers with `--init` (`init: true` in Compose) so `dtpipe` child signals are reaped |
| User and `/state` | Both images run `dtpipe` as `1654:1654`; bind mounts at `/state` must be writable by `1654` |
| Probes | `GET /livez` returns `200` while alive (including standby); `GET /healthz` returns `200` when active and `503 passive` on standby |
| Identity provider | Optional: set `Coordinator__Authority`, `Coordinator__Ui__ClientId`, `Coordinator__Ui__ClientSecret` (redirect URI `https://<public-url>/signin-oidc`), `Coordinator__Roles__*`, and `Coordinator__Auth__PersonKeys=false` |
| Studio access | Set `Coordinator__Studio__ClientId` (e.g. `dtpipe-studio`) so `dtpipe studio --coordinator` can authenticate |

## Related

- [Storage, backups and standby](storage-and-ha.md)
- [Security, network and encryption](security.md)
- [Building images and the trial Compose recipe](../../deploy/README.md)
- [All settings in `REFERENCE.md`](../../REFERENCE.md#distributed-pipeline)
