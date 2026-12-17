# Storage, backups and standby

[← Deploying](README.md)

The coordinator stores rights, armed pipelines, cursors, ignored hosts, run history, and session
signing keys in its store, and stores pipelines in a Git repository.

## SQLite (default)

By default, `/state/coordinator.db` holds the store and `/state/library` holds the Git repository
(override with `Coordinator__Sqlite__Directory` and `Coordinator__Library__Directory`). A single
coordinator holds the SQLite file exclusively in WAL mode; no online backup tool can open it
alongside the running coordinator.

Back up and restore offline, copying the **entire** `/state` directory (`coordinator.db`, its
`-wal` file, and `library/`):

```bash
# Backup
docker stop coordinator
docker run --rm -v coordinator-state:/state:ro -v "$PWD":/backup alpine \
  tar -C /state -czf /backup/coordinator-state.tgz .
docker start coordinator

# Restore (start WITHOUT Coordinator__Initialize)
docker stop coordinator
docker run --rm -v coordinator-state:/state -v "$PWD":/backup:ro alpine \
  sh -c 'find /state -mindepth 1 -delete && tar -C /state -xzf /backup/coordinator-state.tgz'
docker start coordinator
```

- Keep backups as private as the volume: they contain unencrypted session keys.
- If `Coordinator__Library__Remote__Url` is configured, startup aligns `/state/library` to the
  remote, preserving saves pushed after the backup.

## The library's Git remote

```bash
Coordinator__Library__Remote__Url=https://git.example/team/library.git
Coordinator__Library__Remote__Token=@/secrets/git.token
```

Each library save fetches `main`, commits on it and pushes it without force. The token's account
needs **write access to `main`**, including through its branch protection.

- **Protected `main`:** Add the account to the branch's push list; protection often restricts
  pushes to maintainers by default.
- **Token scope:** Grant write access to the repository, not read-only.
- **Push rules:** Commits are authored as `dtpipe-coordinator <coordinator@localhost>`.
- **A clone proves nothing:** it works with read access. Test with
  `git push origin HEAD:refs/heads/probe`, then delete the branch.
- **A refused save:** `…refused the save` means the remote rejected `main` (protection, push
  rule); `…refused the credentials` means a bad URL, token or user. The log has git's reason.

## PostgreSQL and SQL Server

```bash
Coordinator__Store=postgresql                             # or sqlserver
Coordinator__ConnectionString=@/secrets/state.connection
```

- **One database per coordinator:** Give each coordinator its own database or default schema; table
  names (`runs`, `rights`) are unprefixed.
- **Exclusive lock:** The coordinator holds a single session lock (`pg_advisory_lock` on PostgreSQL,
  `sp_getapplock` on SQL Server). A second start waits up to `Coordinator__StoreLockWait` (default
  `30` s), then exits.
- **Lost connection exits:** The lock connection is probed every 5 s. If lost, the coordinator exits
  with code `1` rather than silently reconnecting without a lock.
- **Keep-alives:** PostgreSQL sessions configure TCP keep-alives (releases dead locks in ~25 s); SQL
  Server relies on server keep-alives (~30 s).
- **Schema and rights:** The database user needs table creation rights (plus `sp_getapplock` on SQL
  Server). Tables are created when `Coordinator__Initialize=true`.
- **Backups:** Use `pg_dump` or SQL Server backups online, plus your Git remote for the library.
- **Kubernetes updates:** Use `strategy.type: Recreate` unless running a passive standby.

## Run history

The coordinator keeps the latest runs that are over of each pipeline, 10 by default, and erases the
older ones from the store as each new run ends and again at start. Set
`Coordinator__Health__RunsKeptPerPipeline` (1 to 1000) to keep more or fewer; a value outside that
range stops the start. Runs of no pipeline share one bucket of that size.

- **Size:** A kept run is a JSON document of about 3.5 KB (three fragments, a plan and the reports
  of its edges), and about 10 KB in memory, since the history is read once at start and served from
  memory. At 1000 runs, a pipeline takes about 3.5 MB of the store and 10 MB of memory.
- **Idempotency keys:** A service's key lives as long as its run is in the history, so a larger
  count lengthens how long a repeated request finds its first run.

## Passive standby

Run a second coordinator against the same PostgreSQL or SQL Server database with:

```bash
Coordinator__Standby=passive
```

- **Requirements:** PostgreSQL or SQL Server, `Coordinator__Library__Remote__Url`, and a separate
  `/state` directory per instance. Mutually exclusive with `Coordinator__StoreLockWait`.
- **Behavior:** The standby waits indefinitely for the database lock without reading state. It
  answers `GET /livez` with `200`, `GET /healthz` with `503 passive`, and other endpoints with `503`
  and `Retry-After`.
- **Failover:** When the active instance exits or its keep-alive expires (~25–30 s), the standby
  acquires the lock, marks in-flight runs as failed, and serves traffic. Connected nodes retry every
  2 s and re-register automatically.
- **Probes and Kubernetes:** Point readiness probes at `/healthz` and liveness probes at `/livez`.
  For active+standby pairs, `Recreate` remains simplest; for a single replica, `maxSurge: 1` and
  `maxUnavailable: 1` pre-warms the replacement pod.
- **Azure Container Apps:** In single revision mode, keep the readiness probe on TCP or `/livez`.
  A new revision then turns ready while it waits as a standby, the platform stops the old one, and
  the standby takes the lock. With readiness on `/healthz`, the new revision never turns ready and
  the old one keeps serving.

---

See [Coordinator settings](../../REFERENCE.md#coordinator-settings-coordinator__).
