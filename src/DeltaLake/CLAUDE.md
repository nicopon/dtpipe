# DeltaLake — the log of a Delta table

A standalone library. It reads a table's log over an `IDeltaStore`, decides what may be done to the table, writes
checkpoints and creates commits. The host reads and writes the data files, computes their statistics and judges its own
columns; `DtPipe.Adapters` (`Adapters/Delta/`) is one host.

## It depends on EngineeredWood.Parquet alone

No project of this repository and no DtPipe package, `Apache.Arrow.Serialization` included: it ships as a DtPipe
package. Its tests reference the library alone; a test that needs a DtPipe type belongs to `DtPipe.Tests`. A message
names no host: a refusal says what the library does not do. The library has no package of its own: `DtPipe.Adapters`
references it with `PrivateAssets="all"` and carries `DeltaLake.dll` inside its package, so a project that loads the
adapters references the library directly (`DtPipe.csproj`), or its `deps.json` lists no `DeltaLake` and the host never
loads it.
`[CI: validate_core_boundary.sh]` `[unchecked: a message that names a host; a new host of the adapters without the
direct reference]`

## A Delta table is judged before it is touched

- **`DeltaFeatures` judges the table before its data is read or anything is written**
  (`DeltaSnapshot.EnsureSupported`): a feature in force that the library does not honor, a feature the table does not
  know, or a protocol version above reader 3 / writer 7 refuses the access, naming each
  (`DeltaFeatureRefusedException.Features`). A feature merely listed refuses nothing: Spark lists `appendOnly` and
  `invariants` on tables that use neither. A feature enters the table with its in-force rule and what it asks of a
  reader and of a writer, read from the `PROTOCOL.md` revision its source names. A feature honoured by a read alone
  (`ReadOnly`) refuses every other access, and its `ReadObstacle` names a mode no read honours (column mapping by id).
- **The replay starts at the checkpoint `_last_checkpoint` names** and lists the log from that version on
  (`ListAsync`'s `startFrom`); it lists the whole log only when that checkpoint is missing or incomplete. A missing
  commit stops it. A `remove` takes a file out only when it names the deletion vector of the file's `add`, and every
  `remove` of a commit applies before its `add`s. A path in an action is decoded once (`DeltaFilePath`). A V2
  checkpoint (UUID-named, JSON or Parquet) applies the file actions of the sidecars it names, which only a read
  meets: a writer refuses `v2Checkpoint`. A sidecar it names and the store lacks stops the replay.
- **A Parquet checkpoint is read by the schema of its file** (`DeltaCheckpoint`), never into a class: Spark and delta-rs
  declare its fields' nullability differently, and a class read fails on one of them. A null column is left out of its
  row, a null map value is kept. A decimal reads at its exact value whatever its width, since an engine stores a decimal
  column's statistics in `stats_parsed`; a column with no JSON form is refused naming the table and the column.
- **A store lists files only, in ordinal key order, and creates a commit only if absent** (`CreateIfAbsentAsync`), so
  two writers racing for one version never both win it. The local store writes a commit whole under a temporary name,
  then links it (`link(2)`, a move on Windows): never `File.Move` on Unix, which tests the name then renames, so two
  writers win. A store's `DeltaStoreOutput` publishes from `CommitAsync` alone, never on a flush or a disposal, and its
  `DisplayName` carries no credential. The local store opens a file under `FileShare.Read` to read and
  `FileShare.None` to write, the operating system's lock the file adapters rely on.
- **A deletion vector is read in the descriptor's three storage forms** (`DeltaDeletionVectors`), the file's size and
  CRC-32 and the log's cardinality checked; the portable 64-bit RoaringBitmap is `DeltaDeletedRows`, written here
  rather than taken from a package.
- **A checkpoint is a classic V1 checkpoint** (`DeltaCheckpointWriter`) written batch by batch through
  `ParquetFileWriter`, every column optional, in V1 data pages with plain integers, booleans and byte arrays and no Arrow
  schema in the file, whatever the host writes elsewhere: every node and engine reads it. It holds the tombstones inside `delta.deletedFileRetentionDuration` (`DeltaSnapshot.Tombstones`,
  which no reader of `Files` sees). A table whose checkpoints follow the V2 spec, or that asks for its statistics as a
  struct, gets none: `WhyNone` says why, for the caller to warn.
- **A fixture comes from a real engine**: `tests/scripts/fixtures/generate_delta_fixtures.sh` writes every table under
  `tests/DeltaLake.Tests/Data/delta/`, which `DtPipe.Tests` links with `DeltaFixtures`. Never hand-make one: a
  hand-made table tests the reader against its own reading of the protocol. A cell that needs a log no engine leaves
  behind builds it in its own temporary directory. The checkpoint a release of dtpipe wrote is a fixture too
  (`Data/dtpipe/`): it must keep reading to the actions a checkpoint written now holds.

`[CI: DeltaLake.Tests — DeltaLogReplayTests, DeltaFeatureTableTests, DeltaLogJsonTests, LocalDeltaStoreTests,
DeltaDeletionVectorTests, DeltaCheckpointFileTests; DtPipe.Tests — DeltaCheckpointTests]`
`[local: generate_delta_fixtures.sh, generate_dtpipe_delta_fixture.sh]`
