<img src="docs/assets/dtpipe.svg" alt="" width="64" align="left">

# DtPipe

A command-line tool that moves data between databases, files and object storage, and transforms or
anonymizes it on the way. One self-contained binary; nothing is staged in between.

## Install

```bash
dotnet tool install -g dtpipe        # or download a binary from the releases page
dtpipe --help
```

Linux, macOS and Windows, x64 and arm64. The .NET runtime, DuckDB and every database driver are
inside the binary. Details: [docs/install.md](./docs/install.md).

## Example

Anonymize a table on the way out, so the clear values never reach the disk:

```bash
dtpipe \
  -i "pg:Host=localhost;Database=prod;Username=postgres" \
  --query "SELECT * FROM users" \
  --fake "email:internet.email" \
  --fake "name:name.fullName" \
  --mask "phone:###-****" \
  --null "ssn" \
  -o anonymized_users.parquet
```

A first pipeline in six steps, with no database to set up:
[docs/quickstart.md](./docs/quickstart.md).

## What it connects to

| Family | Prefix |
|:---|:---|
| Databases | `pg:`, `mysql:`, `sqlite:`, `duck:`, `mssql:`, `ora:` |
| Files | `csv:`, `jsonl:`, `parquet:`, `arrow:`, `xml:`, or just the file extension |
| Object storage | `s3://bucket/key.parquet`, `azure://container/blob.csv` |
| Table formats | `delta:` (experimental: reads and writes a Delta Lake table, local or in Azure Blob), `iceberg:` (experimental: reads and writes an Apache Iceberg table through a REST catalog, or in a local directory) |
| Test endpoints | `generate:N` (a source), `null:` and `checksum:` (sinks) |

`dtpipe providers` lists what your binary carries.

## Studio and distributed pipelines

Two parts in beta build on the same engine; the examples above need neither.

**The studio** helps you design a job before you run it. `dtpipe studio ./jobs` opens a local
page where you edit YAML jobs and preview their rows without writing to any target. Connect a
model, and an assistant drafts the job with you:
[the studio](./docs/distributed.md#the-studio), [the agent](./docs/guides/agent.md).

**Distributed pipelines** move data between hosts or networks that do not reach each other. A
node runs beside each source or target, and a coordinator runs one pipeline across them, so no
single machine holds every connection string: [docs/distributed.md](./docs/distributed.md).

`dtpipe mcp` serves the same tools to an AI assistant you already use.

## Documentation

| | |
|:---|:---|
| [**docs/**](./docs/README.md) | **Start here**: install, quickstart, concepts, a guide per task, a page per connection |
| [REFERENCE.md](./REFERENCE.md) | The flags in common use, the YAML job schema, provider options, the MCP tools. `dtpipe --help` lists every flag |
| [EXTENDING.md](./EXTENDING.md) | Writing a new adapter or transformer |

## License

MIT. dtpipe also carries EngineeredWood, under the Apache License 2.0, and the packages it depends
on: their notices are in [THIRD-PARTY-NOTICES.md](./THIRD-PARTY-NOTICES.md).
