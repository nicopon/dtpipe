# DtPipe.Processors — SQL stream processors

Each processor lives in its own subdirectory (`DuckDB/`, `Merge/`…) with a matching sub-namespace.

`CompositeSqlTransformerFactory` is the DI entry point for `--sql` branches. The only engine is
DuckDB — `DuckDBSqlTransformerFactory` / `DuckDBSqlProcessor`: Arrow C Data table functions on read
(`--from` and `--ref`), lazy streaming fetch on write, schema inferred from the prepared statement before
execution. The fetch goes through the shared DuckDB read path; never reimplement it here
(`src/DtPipe.Adapters.Shared/CLAUDE.md`).

**`DuckDbArrowTableSource` waits on the branch's token, never on DuckDB's callbacks.** An empty or
blocked `--from` channel stops on cancellation and sets a DuckDB function error so the run returns 130
instead of hanging in `DagOrchestrator`, which waits until every branch ends.
`[CI: DagOrchestratorTests, validate_cancellation.sh]`

**Each source registers a 0-arg table function (`__dtp_scan_{n}()`) exposed under a view of its alias.**
`duckdb_table_function_supports_projection_pushdown` gives `Init` the exact projected column indices, so
views stay `SELECT * FROM __dtp_scan_{n}()` without `EXPLAIN` or `disabled_optimizers='filter_pushdown'`.
Each projected column reaches its output vector through the shared `DuckDbArrowColumn`
(`src/DtPipe.Adapters.Shared/CLAUDE.md`). `[CI: DuckDBSqlProcessorTests]`

**A projected column identifier is one of the source's columns or one DuckDB reserves; any other is an
error naming the alias.** The scan skips only `COLUMN_IDENTIFIER_ROW_ID` and `COLUMN_IDENTIFIER_EMPTY`
(`DuckDbArrowTableSource.IsReservedColumnId`), and `Init` refuses, once per scan, any other identifier
past the source's columns: skipped, it would leave its output vector unfilled. DuckDB passes neither
reserved identifier to a function that declares no virtual column: a scan that reads no column
(`COUNT(*)`) is given column 0. `[CI: DuckDbArrowTableFunctionTests; DuckDBSqlProcessorTests —
ScanReadingNoColumn]`

**Batches are sliced at `DuckDbArrowColumn.VectorSize` and deterministically released.** Each slice of a
column retains its buffers (`ArrowOwnership.RetainArray`) and is disposed as soon as DuckDB releases its
vector. `[CI: DuckDBSqlProcessorTests]`

**`--ref` sources are re-scannable; `--from` allows a single scan.** Each `Init` on a `--ref` opens an
independent cursor over its in-memory batches (informed by `duckdb_bind_set_cardinality(..., isExact:
true)`). A second active `Bind` during `Prepare` or second `Init` on `--from` fails naming the alias,
catching both duplicate query references and recursive CTE rescans without rejecting DuckDB's
post-prepare rebinds (e.g. `read_parquet`).
`[CI: DuckDBSqlProcessorTests — RefScannedTwice, RefJoinedInARecursivePart, MainScannedTwice,
MainScannedInRecursiveCte, ScanReadingNoColumn]`

**The `--from` stream declares a cardinality far above any `--ref`, never none.** A `--ref` declares its
exact row count; a stream declared without one is estimated at one row, and DuckDB builds every hash join
on it: the whole stream held in memory and no row out before its end.
`[CI: DuckDBSqlProcessorTests — MainJoinedWithRef_StreamsBeforeMainEnds]`

**Multiple `--ref` sources are drained together, then registered one after the other; a single `--ref` under `--edges-only` streams directly into a `TEMP TABLE`.**
Drains overlap since wait time on sources dominates; registration mutates the connection and `_sources`, so two registrations at once race on both.
When a drained `--ref` reaches the spill threshold (`DuckDbMemoryBudget.RefSpillThresholdBytes`), or when a single `--ref` runs under `--edges-only`, it materializes into a DuckDB `TEMP TABLE` (when `CanMaterializeAsTempTable` holds recursively, allowing `arrow.uuid` and rejecting other Arrow extensions) and releases its in-memory batches (`ReleaseRefBatches`). `[CI: DuckDBSqlProcessorTests — RefsEndingTogether; DuckDBSqlProcessorEdgesOnlyTests]`

**Every processor gets a dedicated `temp_directory` removed on dispose; `--edges-only` bounds `memory_limit` from the container quota.**
`temp_directory` is created under `RunTempDirectory.Current ?? Path.GetTempPath()` and deleted after `_conn.Dispose()`. Under `--edges-only`, `DuckDbMemoryBudget` computes `memory_limit` from `GCMemoryInfo.TotalAvailableMemoryBytes` (300 MiB reserve, 60% cap, 64 MiB floor), divided by `DTPIPE_MAX_RUNS` when sibling fragments share the container. `[CI: DuckDBSqlProcessorEdgesOnlyTests; DuckDbMemoryBudgetTests]`

**The processor closes the result reader, then DuckDB, then `_sources`.** Closing `_conn` destroys all
DuckDB scan states and drops every vector reference so the releases `CArrowArrayReleaseHook` chained
run while `_sources` and its `GCHandle` / converted schemas / `--ref` batches are still valid.
`[CI: DuckDBSqlProcessorTests — RefBatchesNoScanRead]`

- `--duck-init` / `--compute` / `--expand` values resolve through `IStringContentResolver`
  (`CompositeStringContentResolver` for the CLI, `DefaultStringContentResolver` headless).
- `DuckInitSqlRunner` (Core) is the single init-SQL runner for reader, writer and processor.
- `MergeTransformer` judges each channel against the first, before any of its rows: count, names, and
  the type each cell reads as (`GetClrTypeFromField`), so a unit, a zone, a width or an encoding a
  rewriting step changes is not compared. It never converts: each batch goes on with its own schema, and the writer refuses, naming the column, a value
  of a later branch its column would not keep (`TargetConversion`, `TargetColumnGuard`).
  **`OpenAsync` judges every channel whose schema is known without rows, so a branch that differs is
  refused before the target exists; a branch that waits for a SQL step, directly or through its
  inputs, is judged when the merge reaches it**, since that step may drain a reference the merge has
  not yet read before it announces. The split is read off the DAG's shape
  (`BranchChannelContext.SchemaFollowsRows`, from `IStreamTransformerFactory.SchemaFollowsRows`), never
  off the order announcements arrive in.
  `[CI: MergeTransformerSchemaTests, MergeAtOpenTests, SqlStepAnnouncedTypeTests]`
- Each factory validates its own `--from` arity: `--merge` takes several aliases, `--sql` exactly one
  and materialises the rest through `--ref` (cost-based planning, see `REFERENCE.md#dag-syntax`).

User-facing syntax: `REFERENCE.md#provider-specific-options`, `docs/guides/sql-and-javascript.md`.
