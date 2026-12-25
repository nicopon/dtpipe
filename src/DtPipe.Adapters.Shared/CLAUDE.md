# DtPipe.Adapters.Shared — Arrow out of DuckDB, Arrow into it

Mechanics behind the rule "One way to read DuckDB, one way to hand it Arrow" of
`.claude/rules/adapters.md`.

`DuckDbArrowNative` + `DuckDbArrowResultReader` (`Infrastructure/DuckDb/`) own the whole
prepare-to-batch half: `duckdb_prepare` → schema off the prepared statement →
`duckdb_execute_prepared_streaming` → `duckdb_fetch_chunk` → `duckdb_data_chunk_to_arrow`.
**Both `DuckDataSourceReader` (`duck:`) and `DuckDBSqlProcessor` (`--sql`) read through it.**
Adapters and Processors are siblings that cannot reference each other, which is why this code lives
here: a copy in either is a second P/Invoke surface onto one native library, and type handling
(`ENUM`, `ARRAY`, `BOOLEAN`, `HUGEINT`, each brought to the one form of its type by `CanonicalForm`) drifts between the copies.

`[unchecked — validate_core_boundary.sh does not look here]`

## Arrow handed to DuckDB

`DuckDbArrowColumn` is the one way in. It converts a field once (`duckdb_schema_from_arrow`), gives the
DuckDB type the field reads as, and makes a vector of that type reference a slice of the column
(`duckdb_data_chunk_from_arrow`, then `duckdb_vector_reference_vector`), without a copy.

**One column per call, never a whole batch.** DuckDB 1.5.6 clears `arrow_array->release` on column 0
while allocating `owned_data` inside the column loop, so a multi-column call releases the array before
later columns are read. `[CI: DuckDBSqlProcessorTests]`

**A vector only references a vector of its own type.** DuckDB ends the process on any other, so a chunk
to fill takes its types from `DuckDbArrowColumn.LogicalType`. `[unchecked]`

**Cells reach DuckDB only under a field DuckDB reads them by.** DuckDB reads a buffer by the field it is
given and tells no other layout from it, so `TryReference` refuses, naming the column, cells whose type
does not read alike (`ReadsAlike`: layout, unit, decimal scale; a zone and a precision change no buffer).
`[CI: SqlStepAnnouncedTypeTests]`

**A slice is released once, when DuckDB lets go of its vector.** `CArrowArrayReleaseHook` chains a
release onto the exported `CArrowArray`: the exporter's release runs once, the slice is disposed once,
and an array DuckDB did not take is released on the error path. The hook reaches Apache.Arrow's internal
`release` field at the address the C Data Interface gives it, immediately before `private_data`.
`[CI: DuckDBSqlProcessorTests; CArrowArrayReleaseHookTests — the chain without DuckDB, and the struct's
layout]`

## Ownership of imported batches

A `RecordBatch` imported by `CArrowArrayImporter` follows the ordinary rule — the consumer disposes
what it receives — but the C Data release callback frees its memory, which never passes through a
`MemoryAllocator`. `TrackingMemoryPool` (and so `ArrowOwnershipTests`) cannot observe it.
`CDataReleaseProbe` counts the release callback instead, and `CDataOwnershipTests` runs the engine's
consumers — segment runner, writer boundary and its `--limit` slice, fan-out — over
imported batches.

**Never use peak memory to check ownership.** A finalizer releases a batch a consumer forgot to
dispose, so a broken dispose leaves peak memory unchanged. `validate_duck_streaming.sh` reads the
peak only to show that the result streams chunk by chunk rather than being held whole.
