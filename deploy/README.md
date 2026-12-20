# Container deployment files

This directory holds the container definitions for the coordinator and the runner:

- `Dockerfile`: multi-stage build for the `coordinator` and `runner` targets.
- `compose.yaml`: local trial recipe (SQLite, plain HTTP on loopback, **not for production**).
- `runner-entrypoint.sh`: installs `DTPIPE_EGRESS_ALLOW` rules, reads `@path` secrets, and runs
  `dtpipe node --runner` as `1654:1654`.
- `trial/library/`: sample pipeline seeded by `compose.yaml`.

## Local trial

```bash
docker compose -f deploy/compose.yaml up --wait
docker compose -f deploy/compose.yaml exec coordinator cat /secrets/admin.key
```

Open `http://coordinator.localtest.me:8080` and sign in with the printed admin key.
[Your first distributed pipeline](../docs/guides/distributed-first-pipeline.md#or-with-docker)
goes on from there, and says what to do when that name does not resolve.

Set `DTPIPE_VERSION` to pick a published tag (default `latest`), or `DTPIPE_COORDINATOR_IMAGE` and
`DTPIPE_RUNNER_IMAGE` to use locally built images. The runner reaches only the recipe's network: set
`DTPIPE_SUBNET` when the subnet `compose.yaml` gives it overlaps a network of the host.

## Building from source

```bash
docker build -f deploy/Dockerfile --target coordinator \
  --build-arg SOURCE_REVISION=$(git rev-parse HEAD) -t dtpipe-coordinator .
docker build -f deploy/Dockerfile --target runner \
  --build-arg SOURCE_REVISION=$(git rev-parse HEAD) -t dtpipe-runner .
```

Pass `SOURCE_REVISION` because `.git` is excluded from the build context. The build fails if the
given revision is malformed or mismatches the compiled binaries, and sets
`org.opencontainers.image.revision` on the images; omitting it warns and labels `unknown`.

## Documentation

- [Deploying the coordinator and runner](../docs/deploy/README.md) (Docker, PaaS, Kubernetes)
- [Storage, backups and standby](../docs/deploy/storage-and-ha.md) (SQLite, PostgreSQL, SQL Server)
- [Security, network and encryption](../docs/deploy/security.md) (TLS, egress rules, E2E sealing)
- [Your first distributed pipeline](../docs/guides/distributed-first-pipeline.md)
