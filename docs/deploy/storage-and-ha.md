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

---

See [Coordinator settings](../../REFERENCE.md#coordinator-settings-coordinator__).
