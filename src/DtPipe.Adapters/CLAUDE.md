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
  variants are valid. DuckDB accepts none: `DuckHubConnectionParser` refuses each, since dropping the
  variant would read `duck+mysql:Host=…` as a DuckDB connection string. Admitting or retiring a variant
  is a provider change, never a grammar change.

`[CI: ComponentSelectorTests, RemoteUriClaimTests.No_Component_Selector_Strips_A_Remote_Uri —
catalogue-wide]` `[unchecked: a routing site that bypasses ComponentSelector entirely]`

## A file adapter's exclusion is the operating system's lock

The file adapters open through `FileStream` with a `FileShare`, which .NET turns into an flock on
Unix: a writer's `FileShare.None` is what refuses a run whose source and target are one file. It
sees through symbolic and hard links, which a path comparison does not. **Never disable it**
(`System.IO.DisableFileLocking`) **and never point a file adapter at a FIFO**: the lock can refuse the
process at the other end. A boundary between processes is stdio (`arrow:-`) or a named pipe
(`arrow:pipe://<name>`). `[local: run_catalog_tests.sh T81]` `[CI: validate_bind.sh]`

DuckDB reading a file from inside a query takes no .NET lock, so `WriterOutput.ForLocalFile`, which every file writer
but `arrow:` opens its target through, **never empties a target that holds data**: it holds the target for the lock,
writes beside it and renames at `CommitAsync`. A target that holds nothing is written in place, which leaves devices
and pipes alone. Never compare the paths of a source and a target, nor read them out of the SQL, to find a cycle.
`[CI: LocalFileOutputTests]` `[unchecked: a file mounted by itself in a container, which takes a copy; Windows]`

## The `arrow:` writer declares its schema from the first batch

The writer opens its IPC writer on the first `WriteRecordBatchAsync` with that batch's schema, a
timestamp's zone and an extension type's metadata (`arrow.uuid`) included, so the stream reads back under the contract it left with; the target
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

## The PostgreSQL reader cancels its COPY from another connection

During a COPY, Npgsql's cancel sends the server nothing and ends only its asynchronous reads, while the exporter reads a
cell synchronously. `PostgreSqlReader.CancelOnTheServer` asks the server with `pg_cancel_backend`, matching the statement
as well as the process: behind a pooler the number the driver knows may be another session's.
`[local: validate_type_conformance.sh — ServerCancellationTests]`

**A connection whose COPY failed is closed, never reused** (`NpgsqlConnection.ClearPool`, the one way Npgsql gives): closing
an exporter after an error, Npgsql may step back past the start of its buffer, and the next read of the process that takes the
connection from the pool fails with an `IndexOutOfRangeException`. A host that reads more than once is the one that pays: a
node's read worker, the MCP server, the studio. `[local: validate_type_conformance.sh — ServerCancellationTests]`

## A reader stopped before its end cancels its command

- **A reader stopped before its end cancels its command before releasing it.** A driver that closes a reader
  unread reads the rest of the result to the end, so a `--limit`, a fault downstream or a reader never read ran
  as long as a whole read. `AdoColumnarReader.ReleaseReaderAsync` is the one place the ADO readers release their
  `DbDataReader`, whatever the engine. The cancellation a release asks for is never a fault of the run, and
  nothing already yielded is lost.
  `[local: validate_type_conformance.sh — ServerScanPushdownTests]`

## The DuckDB writer runs a run in one transaction

`DuckDbDataWriter` opens it in `InitializeAsync`, after the init SQL, and commits it at the end of
`CompleteAsync`: the strategy's DDL, the rows and the merge land together, so a failed or cancelled
run leaves the target as it was, and a lake catalog attached by the init SQL records one snapshot.
The appender's buffer is cleared before a rollback: closed afterwards, it flushes outside any
transaction. A hook runs outside the transaction: `ExecuteCommandAsync` first rolls back a run still
open, which only a failure leaves. The staging table of Upsert and Ignore is TEMP, never in the
target's catalog. `[CI: DuckDbWriterTransactionTests]` `[unchecked: a lake catalog, which needs its
extension]`

## DuckDB says which table a name reaches

`--table` holds up to `catalog.schema.table` (`DuckDbTableName`), and every statement of a run names the target by that one
quoted text. The inspection asks DuckDB for its columns under the same text (`pragma_show`), and the appender takes the parts.

- **Never look the target up in a catalog view by its name** (`information_schema`, `duckdb_tables()`): that is a second reading
  of the name, which finds a homonym of another schema or of an attached database, or misses a table that is there. What a first
  part is, a catalog or a schema, depends on what `--duck-init` attached and on the search path.
- **Never `DESCRIBE` a name either**: it opens a file for a table that does not exist (`people.csv`).
- A name DuckDB cannot place is refused by the writer's `ITargetGate`, so a sample refuses it too, and never taken for the literal
  name of a table: that wrote the rows into another database in code 0.

`[CI: DuckDbWriterTableNameTests]` `[unchecked: a lake catalog, which needs its extension]`

## The DuckDB writer hands DuckDB Arrow columns

`DuckDbTargetColumn` chooses how a column's cells go, on the Arrow type of the source's array: as they
are when DuckDB reads that type as the column's own, else rebuilt one by one in the column's type
(`DuckDbCellForm`) or refused naming the column.

- **Judge the array, never the field that announces it**: DuckDB reads the buffers by the type it is
  given, and the array is what it reads.
- **Leave DuckDB no other cast**: it rounds and truncates without saying so.
- **DuckDB judges no buffer it is handed.** A type goes as it is once `DuckDbHeldCells` names it and
  checks what it can hold that DuckDB does not: a date out of range, a decimal past its precision, a
  text that is not UTF-8.
- A DuckDB type `DuckDbCellForm.ArrowForm` does not name is refused: never give it a text form, which
  would read whatever DuckDB's own parser takes.
- A conversion that would round or cut a value refuses it, whose way out is a `CAST` in the query. The writers'
  conversion (`ColumnConverterFactory`) is the only judge of it: `DuckDbCellForm` adds what DuckDB's own types hold,
  never a second opinion on a pair.

`[CI: DuckDbWriterColumnTests, DuckDbWriterValueOverflowTests, WriteConformanceTests,
CDataOwnershipTests]`

## Object storage stays native and commits once

The object-storage providers read and write over each store's own SDK and through the readers and writers of
the local file adapters (`ObjectFormats`), never through DuckDB. `Common/` holds what the stores share; a provider
brings its URI, its client factory (with a `SecretRedactor`), its upload stream and its read stream.

- Writes: the upload stream extends `PartedUploadStream`, wrapped in `ObjectWriterOutput`. It publishes
  from `CommitAsync` alone, at the end of `CompleteAsync`, never on `Flush` or disposal. A format writer's
  `DisposeAsync` calls `WriterOutput.AbandonAsync` before tearing its encoder down, and disposes the
  stream whatever the teardown does. Never write through an SDK helper that commits on `Flush` or
  `Dispose` (`BlockBlobClient.OpenWrite`): a failed or cancelled run would publish a partial object.
- An S3 multipart upload that is not completed is aborted under a token of its own, since S3 keeps and
  bills its parts. Every part but the last has one size, which Cloudflare R2 requires: never grow it to
  pass the part limit.
- Reads: a seekable range-request stream pinned to one version of the object, either the SDK's own
  (`BlobClient.OpenReadAsync` without modifications) or a `RangedReaderInput` over an `IRangedObject`,
  whose requests name the version its head returned. A reader that asks for several ranges at once takes
  `ReaderInput.OpenRangesAsync` instead: a `PinnedObject` over the same head (Azure's through
  `AzureRangedObject`), which holds the attempts, the timeout and the faults `RangeReadStream` fetches
  through, so the two never part. A glob expands through `ObjectKeyListing` and reads through
  `ConcatenatedStreamReader` (`src/DtPipe.Core/Infrastructure/Readers/`).
- A fault goes through `ObjectStorageFault`: the redacted message, never the SDK exception as
  `InnerException`, and, wherever a token is at hand, a cancellation only when the run's token asked for
  it, since an SDK reports its own timeout as one.
- A credential or endpoint option stands for what its value names (`${{NAME}}`, `${{keyring://alias}}`,
  `@file`): `OptionValues.Resolve` reads it once, before the client is built, and the redactor is built over
  the resolved values.
- A location whose bucket or container carries user information (`key:secret@`), and an endpoint that does,
  are refused by every provider without being printed: no pattern masks every shape of them, and a location
  is printed in every fault.

`[CI: validate_secret_redaction.sh — failing S3 reads and writes; PartedUploadStreamTests,
ObjectWriterDisposalTests, RangeReadStreamTests, ObjectStorageReaderFaultTests, S3UploadStreamTests,
S3RangedObjectTests, S3KeysTests, S3ObjectUriTests, S3ClientFactoryTests, AzureBlobUriTests,
AzureBlobClientFactoryTests, AzureOptionReferencesTests, AzureBlobReaderInputTests, AzureRangedObjectTests,
ParquetRangedReadTests]`
`[local: S3WriterIntegrationTests, S3ReaderIntegrationTests (the S3 server of tests/infra),
AzureBlobWriterIntegrationTests (Azurite)]` `[unchecked: a new provider that bypasses these pieces]`

## A writer refuses where a sample sees it

A refusal a writer can give before it writes goes to one of two contracts, which the engine asks at one point, in the real
run and in a sample alike, before `InitializeAsync`:

- **`IColumnTypeGate`** when the schema alone decides it (a type the format cannot carry). It never reads the target.
- **`ITargetGate`** when it needs the target as it stands (an existing column's type, a table's features or partitions). It
  reads the target and creates, writes or changes nothing, a target that does not exist included. `InitializeAsync` may keep
  what it read instead of judging again.

Never judge such a refusal in `InitializeAsync` alone: a sample never initialises a writer that leaves the process, so
`--dry-run` and `contract check` exit 0 where the run exits 1. `RequiresTargetInspection` does not replace it: it feeds the
engine's compatibility report, whose tolerances are not the writer's.
`[CI: TargetGateTests, ExportServiceTests — the engine asks each in a sample and in the run]`
`[unchecked: a writer that judges its target in InitializeAsync alone]`

## A Delta table is judged before it is touched

`Adapters/Delta/` is the `delta:` reader and writer over the `DeltaLake` library, whose rules (the feature table, the
replay, the store, the deletion vectors, the checkpoint, the fixtures) are in `src/DeltaLake/CLAUDE.md`. The adapter
brings the Azure store, the data files, the columns, the keys and the gates.

- **A store's files meet the adapters' through `DeltaStoreFiles`**: a store's input and output are the `ReaderInput`
  and `WriterOutput` the Parquet reader and writer take, and an object store's input and output are a store's files.
  Each view passes every call through, the display name included, so a message prints what the store redacted;
  the view of a view gives the first input back, so an Azure data file reaches the Parquet reader with its ranges.
- **The Azure store creates a commit by an upload with `If-None-Match: *`**: a refusal is a lost race for 412 and for
  409 `BlobAlreadyExists` only. Its listing asks the service to start at the key and leaves out the directories a
  hierarchical namespace lists (`hdi_isfolder`). The reader's and the writer's descriptors claim a location and open
  its store through `DeltaStores`, and bind the `azure` options beside their own for an Azure location
  (`OptionTypesFor` strips the `delta:` prefix first); `AzureBlobClientFactory` resolves them as for `azure:`.
- **The reader judges the table in `OpenAsync`, before a row is read** (`DeltaStreamReader`): the features for a read,
  then each list column `DeltaColumns.ReadsListOf` refuses, so `--dry-run` refuses as the run does; each
  refusal names the way out through DuckDB's `delta_scan`. `--delta-version` replays up to that version, and a version
  the log no longer reaches is refused, naming it. The table's schema decides each column's type, never a file: a data file's column of the table's Delta type under another unit or width (milliseconds, a fixed-width binary) is rebuilt into the table's field, and one of another type is refused naming the file. Each
  active file is read through `DeltaDataFiles`, as the keyed writer reads one, with the physical names of column
  mapping, the partition values (`DeltaPartitionValues`, the protocol's serialization, refused through
  `ColumnValueRefusedException` without the value) and the rows its deletion vector deletes (the library's
  `DeltaDeletionVectors`).
- **The writer judges the table in its `ITargetGate`**: `DeltaDataWriter.RefuseAgainstTargetAsync` reads the log and
  hands `DeltaWritePlan.Judge` the features, the partitions, the columns, the key and the wall-clock option, and keeps
  the plan for `InitializeAsync`; `RefuseColumns` refuses what the schema alone decides. `RequiresTargetInspection`
  stays false: the compatibility report would skip a column or widen a number, which a Delta table refuses.
- **A batch is judged against the columns announced whenever its schema changes.** A `--merge` branch's decimal of
  another width or timestamp of another unit goes into the column the announcement fixed, the engine having refused a value the column would not keep; a wall clock where
  the column holds instants, or the reverse, is refused naming the column. `[CI: DeltaDataWriterTests]`
- **A run publishes one commit, at the end of `CompleteAsync`, through `CreateIfAbsentAsync`**, never on a flush or a
  disposal; a failed or cancelled run commits nothing and its `DisposeAsync` deletes its data files. **A data file is
  deleted only when no version can name it**: a taken name and a fault are both read back (`CreateCommitAsync`), since a
  store can create a commit and lose the answer, and an unknown outcome keeps the files. The conflict
  rules are in the class's comment. A batch goes to its file's writer as it comes, never gathered or concatenated: the file closes between two batches once its
  written bytes and the writer's open row group (`OpenRowGroupBytes`) reach the target. The data files go through `ParquetDataWriter`, never through a copy of its mapping:
  the columns it is given are the table's (`DeltaColumns.ToPipeColumns`), so a wall clock is INT64 microseconds and
  never INT96. Their statistics go through `DeltaFileStats`.
- **An Upsert and an Ignore match by `--key` in copy-on-write, in that one commit.** The source's keys go into
  `SourceKeys` (`Common/`, shared with `iceberg:`), bounded by `DeltaDataWriter.KeyBudgetBytes`, never spilled; a null key, a repeated key and the bound
  stop the run. The table's files are read through `ParquetStreamReader` as it is (`DeltaDataFiles`), mapped to the
  table's columns by name, and only those whose min/max statistics may hold a key (`DeltaKeySet.MayHold`): a bound is
  trusted only for a type whose order it states. An Upsert rewrites a file that holds a key without its rows and
  removes it; an Ignore rewrites its own uncommitted files, never the table's. Both fail on a lost commit race, since
  the rows they chose come from the version they read. A file with a deletion vector refuses both: their read of a
  file does not apply it. A rewritten row keeps its values: nothing in this path converts a type the table holds.
- **A checkpoint follows a commit and never fails the run** (`DeltaDataWriter.CheckpointAsync`, through the library's
  `DeltaCheckpointWriter`): written when the committed version is a multiple of `delta.checkpointInterval`, from a
  replay **up to that version**, never the latest, since a later writer's commit is not part of what it names. A
  failure is a warning; only the run's own cancellation propagates. A `remove` or `add` another engine's OPTIMIZE
  leaves touches no `metaData` or `protocol`, so an Append's retry rule holds against it.

`[CI: DeltaColumnsTests, AzureDeltaStoreTests, DeltaDataWriterTests, DeltaKeyedWriteTests, DeltaCheckpointTests,
DeltaSampleTests, DeltaReaderTests, DeltaReaderDescriptorTests, DeltaReadSampleTests, DeltaRoundTripTests,
ReadConformanceTests, WriteConformanceTests, validate_cancellation.sh]`
`[local: readback_delta.sh, maintenance_delta.sh, AzureDeltaIntegrationTests (Azurite)]` `[unchecked: a path that
reads or writes a table without judging its features]`

## Parquet goes through EngineeredWood

**The package carries EngineeredWood** and declares no dependency on it (its version: root `CLAUDE.md`, Build): the
reference is `PrivateAssets="all"`, its assemblies ship in `lib/` and its license under `licenses/`, and the
packages they use are declared here. A host gets EngineeredWood.Parquet through `DeltaLake`, whose reference must stay
not private, and references the Iceberg packages, `EngineeredWood.Aws` and `EngineeredWood.Azure` itself
(`DtPipe.csproj`), or its `deps.json` lists none of them and the host never loads them. `[unchecked: a nuspec that names EngineeredWood; a host without the
direct references]`

`ParquetStreamReader` reads through EngineeredWood. **No EngineeredWood type leaves `Adapters/Parquet/` and
`Adapters/Iceberg/`**: a column is the field `ParquetColumnReading` announces, never one of its types (a UUID is a `FixedSizeBinary(16)` tagged
`arrow.uuid`, a list's element is `item`). A local file arrives as the stream `ReaderInput` opens, read through its
handle (`StreamRandomAccessFile`): never open a path of your own, since the lock that stream took is the exclusion
between a run's source and its target. An object store's file is read by range through its `PinnedObject`
(`ObjectRandomAccessFile` behind `CoalescingFileReader`), at most `MaxRequestsInFlight` requests at once and none past
the stream's window. Any other stream is refused as a pipe. **It gives the library no concurrency hint**: with one,
the reader fetches a row group's compressed chunks whole and the coalescing reader copies them, so about twice the
compressed row group is held at once; without, it reads page windows as from a local file, one row group at a time.

- **A column is refused when the file opens, naming it**: an interval, a union, a variant, a decimal past
  76 digits. `HeldCells` judges the cells a type cannot hold, a time outside a day and a decimal past its
  precision, once per batch and only on the columns that have some (`HeldCells.Judges`); a refusal is
  `ColumnValueRefusedException`, never EngineeredWood's own fault.
- **The reader gives away its batch's arrays, not the batch**: it takes the arrays of EngineeredWood's batch into the
  batch it yields. A retyped array shares its handles with the original, so only one of them is disposed. A refusal
  in a batch disposes what was taken and what remains.
- **A file with a nested column is decoded a row group at a time and handed on in slices**: every array has an
  `Offset`. A consumer reads a buffer from its offset, never from its start.

`[CI: ReadConformanceTests, ParquetNestedReadTests, ParquetSlicedBatchTests, ParquetInt96FileTests,
ParquetRangedReadTests]`
`[local: S3ReaderIntegrationTests, AzureBlobWriterIntegrationTests, AzureDeltaIntegrationTests]`
`[unchecked: an EngineeredWood type outside the two folders]`

`ParquetDataWriter` writes through EngineeredWood too, one batch at a time (`ParquetFileWriter.WriteBatchAsync`), and
publishes only through `WriterOutput.CommitAsync`: the file's stream is the output's, and completing it never
publishes.

- **The file's schema is built from the columns announced and judged before the target exists**
  (`ParquetColumnWriting.FileField`, `Writes`): a column with no file form, or two of one name, is refused by the gate
  with nothing created. The announced field becomes the file's (a UUID as the library's, a bool8 as a boolean, a
  `Date64` as milliseconds, an empty zone as none, a list's element named `element`, a map's key required) and
  **every array goes to the file under the file's type**, unchanged ones included: the library reads the type of
  every column off a batch as soon as one is in seconds.
- **A batch whose field differs from the one announced is rebuilt through `CompileValueReader` and `CompileAppender`**,
  never converted another way; a rebuild with no appender form, with other field names, or of a unit under a parent
  that does not widen into the column's is refused by its type, and a count a coarser unit does not keep is refused by
  its value.
- **A cell the file would store as given is judged first** (`HeldCells`: a time outside a day, a decimal past its
  precision, a text that is not UTF-8, a count of seconds the millisecond cannot hold, a null map key), naming the
  column.
- **The pages are a profile the option names** (`ParquetPageProfile`, `--parquet-pages`, on `parquet:` and on the data
  files of `delta:`): `V1Plain`, the default, is version 1 pages with plain integers and booleans, as DuckDB, sling,
  pyarrow, Spark and delta-rs write them; `V2` is the library's own pages and encodings, an option that shrinks the
  file. A dtpipe up to 1.26 refuses a `V2` file for a boolean, a timestamp, a date, a decimal of 18 digits or fewer, an
  8-bit integer and a list (its decoder has no form for them): the profile is the way out, never a conversion.
  **A checkpoint is
  `V1Plain` whatever the option** (`DeltaCheckpointWriter`): every node and engine reads it. A row group closes at
  `RowGroupMaxBytes` of estimated encoded size or at the library's row limit.

`[CI: WriteConformanceTests, ParquetNestedWriteTests, ParquetHeldCellsTests, ParquetFileShapeTests,
ParquetPageProfileTests, ParquetMergedBranchTests]` `[local: readback_delta.sh --spark --pages V2]`
`[unchecked: an EngineeredWood type outside the two folders]`

## An Iceberg table is a name in a catalog

`Adapters/Iceberg/` is the `iceberg:` reader and writer over EngineeredWood's Iceberg packages, which read the metadata,
plan the scans, write the files and commit. The adapter brings the address, the catalog and the store, the columns, the keys, the
gates and the rule of one commit per run. No content of an address tells it from another, so `CanHandle` answers false and the
prefix is always needed.

- **`IcebergTables` is the one place that reaches a catalog or a store**: a REST catalog, or a directory in the Hadoop
  layout. Where a table is stored is known once its metadata is read, so the `s3` and `azure` options are always borrowed
  (`s3` first: a key both carry stays S3's in the `iceberg` block), `IcebergStores` opens what its locations name, and a
  location of another store is refused. A fault goes through `Explained`, which prints a redacted message and never the
  library's exception.
- **The store's keys are the options', else the catalog's, else the SDK chain's** (`IcebergStores`), and no catalog has a
  name or an option of its own. The catalog is asked (`IcebergDelegation.Request`), and what it hands out is used, only when
  the options give no S3 key and no Azure secret (`IcebergStores.Asks`). Each prefix it gives keys for is a store
  registered apart, so the resolver picks the longest above a file; `storage-credentials` win over the table's `config`.
  The library keeps both and builds nothing from them. `IcebergLease` renews the keys by loading the table again, before
  their end, inside the request that needs them: never copy its keys into a client, which would outlive them. The AWS SDK
  asks a credential at each request (`VendedKeys`); the Azure SDK's one for a SAS does not, so `VendedSas` is a policy of
  the pipeline that signs each try, on a client with no credential. Every secret of an answer enters the redaction (`IcebergTables.HandedOut`) before a store is opened with it.
  So does every token a request carries, those the client obtains by itself included (`IcebergCatalogRequests`): what the library says of a
  refusal goes through `IcebergTables.Redact`, a commit's too, since a server may repeat what it received.
  `[CI: IcebergRestCommitTests, validate_secret_redaction.sh]`
- **A prefix is compared as a location, never as a text** (`IcebergDelegation.ScopeOf`). The library takes
  `https://<host>/<container>/…` and `abfss://<container>@<host>/…` for one location on the hosts it knows only, so an
  `https` prefix is spelled as `abfss` first. A SAS is looked up under the location's host, then its account.
- **The catalog may move the endpoint of an Azure account**, `adls.connection-string.<host>` read as the URL Iceberg's
  Java client takes it for; it is the one way a lent SAS reaches an emulator.
- **An Azure location is registered as the metadata names it** (`abfss://<container>@<host>`), never under the client's
  own `Location`: an emulator's is an `http` address no location matches. The client is `AzureBlobClientFactory`'s, so its
  redactor joins the run's. A connection string names its own endpoint, so one for another account than the location's is
  refused before the store: the files would go where the catalog does not look.
- **The schema is the table's, by field id.** A field the writer hands over carries no id (`IcebergColumns.WithoutIds`):
  a server renumbers the columns it is asked to create, and an id the source's own table left on a field would match the
  wrong column. The library then matches by name.
- **A conversion is `ParquetColumnWriting`'s**, as in every Parquet file dtpipe writes; the Iceberg type map
  (`IcebergColumns`) only says which types a table has, both ways, and which are refused.
- **The writer judges the table in its `ITargetGate`** (`IcebergWritePlan.Judge`) and creates it with the first row, or at
  the end of a run with none, except an Upsert or an Ignore: a sample creates nothing. A table the catalog created is judged as
  any other, and refused when its columns come in another order than the one the first batch was laid out in.
- **A run publishes one commit, at the end of `CompleteAsync`, through `IcebergRunCatalog`.** An Append tries again on a
  later snapshot, and is refused once the table's columns are no longer those it read: its files carry the ids of those
  columns, and a table that has others reads them as nulls. The commit asserts the schema to the server as well, since a
  commit that only adds a snapshot says nothing of it. A change of partitions alone is taken. Every other strategy commits
  against the version the run read, once. The answer to a commit can be lost, so a data file is deleted only when it is
  certain that no snapshot names it, and the run says when it is not. `IcebergRunCatalog.MayHaveCommitted` judges that on the
  library's own exception: never put a commit's failure through `Explained` first, which hides what it says.
- **A credential of the user goes where the user said, never where a table's metadata or its catalog says.** The host of an
  `abfss://` location gets an `--azure-*` key or this machine's identity only when it is in Azure's storage domains
  (`AzureBlobUri.IsServedByAzure`); any other host needs a connection string, which names its own endpoint. With
  `--iceberg-oauth-uri`, `IcebergCatalogRequests` sends every request for a token there, since the library's client follows the
  catalog's configuration first. A key the catalog lends is its own, and goes where it says. `[CI: IcebergStoresTests,
  IcebergRestCommitTests]`
- **No request to a REST catalog is without a limit** (`IcebergCatalogRequests`), which the library's client does not set. A
  request past it fails as a dropped connection, never as a cancellation: the client then looks for the run's snapshot
  before it calls the outcome unknown. A run cancelled during its commit gives it `IcebergDataWriter.CommitGrace` to end,
  then exits 130 with a warning that its rows may be in the table.
- **An Upsert and an Ignore write the source's rows as they come and hold its keys alone** (`SourceKeys`, in `Common/`: the
  budget and the refusals `delta:` has too; the plans stay apart, each judges the types of its format). They match them
  themselves (`IcebergKeyJoin`), in copy-on-write whatever the table's `write.merge.mode`: the library's MERGE refuses a
  table that has a `uuid` or a `time` column. A file is rewritten from a plan with every delete file that applies to it,
  never from a filtered plan, which leaves some out and would bring their rows back. An Ignore writes its own closed files
  again, without the rows whose key the table holds: those it wrote again are named by no snapshot, so they are deleted
  even when the answer to the commit is lost. It reads them through the run's stores, whose keys may have been renewed since.
- **The library picks the encodings of a data file, and Spark's vectorized reads under an Iceberg runtime before 1.11
  refuse the one it gives a text or a binary.** No option or property changes it, so a table the writer creates turns those
  reads off (`IcebergWritePlan.NewTableProperties`) and a run into another table warns (`SparkNotice`). Both go the day the
  library writes these columns plain, or no runtime before 1.11 is to be served. `readback_iceberg.sh --spark` reads with
  Spark only tables that have those reads off, so it shows neither.

`[CI: IcebergTablesTests, IcebergDelegationTests, IcebergDataWriterTests, ReadConformanceTests, WriteConformanceTests, ParquetSlicedBatchTests,
ComposedOptionsBindingTests]` `[local: readback_iceberg.sh, with --spark before a change of EngineeredWood's version;
IcebergAzureIntegrationTests (Azurite)]`
`[unchecked: a path that reaches a catalog or a store without IcebergTables]`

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
