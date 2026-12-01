# DtPipe.Adapters — selectors, new adapters, adapter help

Mechanics for editing adapters. Full patterns for a new adapter: `EXTENDING.md`. Readers and writers
live under `Adapters/<Name>/`.

## Connection selectors are invisible to providers

`ComponentSelector` (`DtPipe.Core.Abstractions`) is the single authority on the
`{component}[+{variant}]:` grammar, and the only place that knows prefixes exist.

- **Never test for your own prefix.** `CanHandle` receives the RAW string and judges by content only:
  file extension (`.duckdb`, `.csv`) or connection-string keywords (`Host=`, `Data Source=`). A
  prefix test there hands the provider a string the router never stripped. See the warning on
  `IDataFactory.CanHandle`.
- **Route every site through `ComponentSelector`** (`git grep ComponentSelector` lists them). Never
  hand-roll `StartsWith(ComponentName + ":")`: hand-rolled copies of the grammar drift.
- **A remote URI is never a selector.** The grammar ends in `(?!//)`, so `s3://bucket/key.parquet`
  reaches the provider intact — a property of the grammar, not a guard each caller repeats.
- **Variants reach the provider as data, not text to re-parse.** `ComponentSelector` splits
  `duck+mysql:Host=…` into variant `mysql` + details `Host=…`; the router puts the variant on
  `ConnectionRoute.InputVariant` / `OutputVariant`, and `CliProviderFactory` pushes it onto options
  implementing `IVariantAwareOptions`. The selector owns the syntax; the provider decides which
  variants are valid (`DuckHubConnectionParser`). Retiring a variant is a provider change, never a
  grammar change.

`[CI: ComponentSelectorTests, RemoteUriClaimTests.No_Component_Selector_Strips_A_Remote_Uri —
catalogue-wide]` `[unchecked: a routing site that bypasses ComponentSelector entirely]`

## A file adapter's exclusion is the operating system's lock

The file adapters open through `FileStream` with a `FileShare`, which .NET turns into an flock on
Unix: a writer's `FileShare.None` is what refuses a run whose source and target are one file. It
sees through symbolic and hard links, which a path comparison does not. **Never disable it**
(`System.IO.DisableFileLocking`) **and never point a file adapter at a FIFO**: the lock can refuse the
process at the other end. A boundary between processes is stdio (`arrow:-`) or a named pipe
(`arrow:pipe://<name>`). `[local: run_catalog_tests.sh T81]` `[CI: validate_bind.sh]`
`[unchecked: DuckDB reading a file from inside a query, which takes no .NET lock]`
## The `arrow:` writer declares its schema from the first batch

A timestamp's zone and an extension type's metadata (`arrow.uuid`) live on the batch's `Field`, which
`PipeColumnInfo` cannot carry. The writer opens its IPC writer on the first `WriteRecordBatchAsync`
with that batch's schema, so the stream reads back under the contract it left with; the target
(file, stdout or pipe) is opened at `InitializeAsync`. With no batch, `CompleteAsync` writes the
schema of the columns explicitly: the end marker alone carries none, and an empty stream would
otherwise tell the next fragment nothing.

That header holds for the whole stream: a later batch whose columns differ from it (count, name, type,
zone, nullability, field metadata) is refused with the column named, never written under a header it
does not match. No conversion, per the core rule. `[CI: ArrowWriterSchemaFidelityTests,
validate_arrow_roundtrip.sh]`

## The PostgreSQL writer's COPY writes are synchronous

`NpgsqlBinaryImporter` writes each value synchronously, which saves the per-value async cost. A write
that fills Npgsql's buffer flushes to the socket and blocks its thread. That is accepted because a
process runs one pipeline at a time. The token is checked between rows (`ct.ThrowIfCancellationRequested`)
and passed to the COPY's start and completion, on the direct and the upsert path alike.
`[unchecked]`

## Azure Blob transport stays native and commits once

Azure Blob reads and writes (`azure://`, `az://`, `abfss://`) run directly over
`Azure.Storage.Blobs` and `Azure.Identity` without DuckDB:
- Writes: `BlockBlobWriteStream` buffers bytes and stages blocks via `StageBlock`/`StageBlockAsync`,
  calling `CommitBlockListAsync` once at the end of `CompleteAsync` (never on `Flush` or
  `Dispose`). Never use `BlockBlobClient.OpenWrite`/`OpenWriteAsync`, which commits on every `Flush`
  (including Parquet.Net's per-row-group flush) and on `Dispose` — publishing a partial blob on a
  failed or cancelled run.
- Reads: `AzureBlobReaderInput` opens a seekable range-request stream via
  `BlobClient.OpenReadAsync`. A glob expands over `AzureBlobKeys` and `ObjectKeyGlob` (keys in
  ordinal order) and reads through the shared `ConcatenatedStreamReader`
  (`src/DtPipe.Core/Infrastructure/Readers/`). Both read and write paths wrap Azure SDK exceptions
  with credential redaction without attaching the raw `InnerException`.

`[CI: validate_secret_redaction.sh — a failing SAS read and write]`
`[local: AzureBlobWriterIntegrationTests (Azurite) — one commit, a failed or cancelled run leaves the blob]`

## Writing adapter help (`[Description]` / `[ComponentHelp]`)

`get-adapter-help` is the only view a model gets of an adapter, so these attributes are a contract.

- **Say what reflection cannot.** Option names, types and descriptions are already emitted. Use
  `usageNotes` for prerequisites (MySQL bulk needs `local_infile=ON` server-side), silent fallbacks,
  and semantics that make an option dangerous (`--strategy Upsert` needs a PRIMARY KEY or UNIQUE
  index over the key columns, or MySQL appends duplicates). An option a model can set without
  knowing its failure mode is worse than one it cannot see.
- **Give reader and writer their own attributes**; both are emitted. The writer's carries the write
  semantics, not a copy of the reader's.
- **Keep the component's own side of an example concrete and the counterpart a placeholder**
  (`<adapter-prefix>:<target>` / `<source>`). A real counterpart anchors the model on an unrelated
  component, and a verbatim copy writes a file nobody asked for; a placeholder fails closed with "No
  writer factory resolved". Only exception: `generate:` ↔ `null:`, where the pairing is the lesson.
- **Name the driver and say the key list is open.** ADO.NET fixes the `Key=Value` form, not the
  vocabulary: the driver (Npgsql, MySqlConnector, …) owns the option set. Naming it lets a model reach
  past the keys shown and away from another driver's options.

`[CI: McpAdapterHelpTests — both roles present, counterpart placeholders, driver named]`
`[unchecked: the first bullet]`
