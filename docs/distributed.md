# Distributed pipelines

[← Documentation](README.md)

A distributed pipeline runs one pipeline across several hosts, streaming rows between them.

| Piece | What it does |
|:---|:---|
| **Coordinator** | Holds the pipeline library, plans placement, enforces access rights, and runs jobs |
| **Node** | Hosts data locally and exposes **bricks** (named sources and sinks) without sharing connection strings |
| **Runner** | A stateless node that runs processing steps (`--sql`, joins, anonymization) between bricks |

A node is `dtpipe node`, or a .NET host calling `AddDtPipeNode`
([a service as a node](dotnet.md#a-service-as-a-node)). The coordinator and runner ship as
container images.

- Try it step by step: [Your first distributed pipeline](guides/distributed-first-pipeline.md)
- Deploy for real: [Deploying the coordinator and runner](deploy/README.md)
- Four-node demo with injected faults: [The distributed lab](../distributed-lab/README.md)

## The studio

`dtpipe studio ./jobs` opens a local visual editor over YAML jobs, with live engine previews that
never write to targets. Connect a coordinator (`--coordinator`, or from the page) to browse node
bricks and publish pipelines to the library. Add `--llm-provider` to use
[The agent](guides/agent.md). Details: [REFERENCE.md](../REFERENCE.md#studio-dtpipe-studio).

## Sealing the data plane

By default, rows cross the coordinator's hub in clear. To protect payloads from the hub and proxies,
enable end-to-end encryption (`--e2e` and `--e2e-key`) on every node and runner. The coordinator
checks compatibility per edge before deploying or running and can enforce a minimum level via
`Coordinator__DataPlane__RequiredProtection`.

Setup, protection levels, and checks:
[Sealing the data plane](deploy/security.md#sealing-the-data-plane).

## Limits

- **Single active coordinator:** State and run history survive restarts, while in-flight runs end as
  errors. On PostgreSQL or SQL Server, a [passive standby](deploy/storage-and-ha.md#passive-standby)
  can wait to take over.
- **Platform support:** Tested as local processes on macOS and Linux containers; not tested on
  Windows.

---

Settings and CLI reference: [REFERENCE.md](../REFERENCE.md#distributed-pipeline).
