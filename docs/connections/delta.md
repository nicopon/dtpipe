# Delta Lake

[← Connections](README.md) · [Documentation](../README.md)

`delta:` writes a Delta Lake table into a local directory or into Azure Blob Storage: Parquet data
files, then one commit in the table's log.

```bash
dtpipe -i sales.parquet -o delta:./lake/sales                      # creates the table, then appends
dtpipe -i sales.parquet -o delta:./lake/sales --strategy Truncate  # replaces the rows, keeps the columns
dtpipe -i sales.parquet -o delta:./lake/sales --strategy Recreate  # replaces the rows and the columns
dtpipe -i sales.parquet -o delta:./lake/sales --strategy Upsert --key id  # replaces the rows by key
```

The first run creates the table from the source's columns. A directory that already holds a
`_delta_log` is recognised without the prefix. A location in S3 (`s3://`) is refused: it is not
supported yet.

## A table in Azure Blob Storage

The location is a directory of a container, as in `az://`, `azure://` and `abfss://` for the
[Azure Blob](object-storage.md) provider. The prefix `delta:` is always needed there:

```bash
dtpipe -i sales.parquet -o delta:az://lake/tables/sales \
  --azure-connection-string "${{keyring://azure-conn}}"
dtpipe -i sales.parquet -o delta:abfss://lab@account.dfs.core.windows.net/tables/sales
```

The credential options are those of the Azure provider and resolve in the same order, down to
`AZURE_*` variables and managed identity when none is given; see
[Credentials](object-storage.md#credentials). Everything else on this page holds as it does
locally: the strategies, the types, one version per run, and `--dry-run`.

Two runs on two machines that append at once both succeed: the store creates a commit only if no
blob has its name, so one of them takes the next version. An account with a hierarchical namespace
works as any other.

## A run is one version

Each run adds at most one version to the table, at its very end. The data files come first, and
the commit that names them comes last, so a reader never sees part of a run. A run that fails or is
cancelled (exit `130`) adds no version and deletes the files it wrote. A file it could not delete
is never read, since no commit names it.

A run with no row still adds a version, except an `Append`, an `Upsert` or an `Ignore` into a
table that exists. The first run creates version `0`, and a `Truncate` with no row empties the
table. An `Upsert` or an `Ignore` with no row creates no table either.

## Writing into an existing table

Every strategy but `Recreate` writes every column of the table, under the same names and types. A
column missing, added or of another type is refused before anything is written, each one named.
Columns do not evolve: `--strategy Recreate` gives the table the source's columns.
`DeleteThenInsert` is the same version as a `Truncate`.

A table that uses a feature dtpipe does not honour is refused, naming the feature: column mapping,
CHECK constraints, generated or identity columns, among others. A partitioned table takes only a
`Recreate`, which makes it unpartitioned.

## Upsert and Ignore

```bash
dtpipe -i customers.parquet -o delta:./lake/customers --strategy Upsert --key customer_id
dtpipe -i orders.parquet -o delta:./lake/orders --strategy Ignore --key "order_id,line"
```

`Upsert` replaces the rows of the table whose key matches a row of the source and adds the others.
A key the table holds twice has both rows replaced by the one of the source. `Ignore` adds only
the rows whose key the table lacks, and changes no row of the table. Both need `--key`: a Delta
table has no primary key to find.

The run reads the files that may hold a key of the source. A file whose statistics bound a key of
numbers, dates or timestamps away from every key of the source is skipped. A key of text has no
bounds, so every file is read. An `Upsert` rewrites each file that holds a replaced row without
it, in the same version as the new rows.

The source's keys are held in memory, up to 512 MB. A null key, a key the source gives twice, and
a source with more keys than that stop the run, which adds no version. Split such a source into
several runs on ranges of the key, or replace the table with `Truncate`.

An `Upsert` into a table with `delta.appendOnly` or a change data feed is refused, and so are an
`Upsert` and an `Ignore` into a table whose files carry deletion vectors: run `REORG TABLE … APPLY
(PURGE)` in Spark first.

## Timestamps without a time zone

A timestamp without a time zone has two forms in Delta, so a new column needs you to pick one:

```bash
dtpipe -i "pg:…" -q "SELECT id, created_at FROM orders" -o delta:./lake/orders --delta-wall-clock ntz
```

- `ntz` keeps the wall clock, in a `timestamp_ntz` column. Some readers do not read that type.
- `utc` stores the same digits as an instant in UTC: `09:00` becomes `09:00 UTC`, whatever zone
  the source meant.

Into an existing table, the column decides. A `timestamp_ntz` column takes it without the option,
and a `timestamp` column only with `utc`. An option the column contradicts is refused.

## Two runs at once

Two runs that append to one table at the same time both succeed, one version each. Any other
strategy that another run beats to its version fails, names that version, and adds nothing: run it
again.

## Checkpoints

A run that commits version `10`, `20`, `30` and so on writes a checkpoint, a summary of the table
that spares a reader replaying the whole log. The spacing is the table's `delta.checkpointInterval`
(10 when unset). The checkpoint is written after the commit: if it fails, the run prints a warning,
exits `0` and the table reads as before. A table whose checkpoints follow the V2 spec, or that
asks for statistics as a struct, gets none, with a warning.

## Maintenance by another engine

An `OPTIMIZE` or a `VACUUM` run by Spark or delta-rs while a run writes does not break it. An
`Append` takes the next free version after an `OPTIMIZE`, and loses and duplicates no row. Any
other strategy that an `OPTIMIZE` beats to its version fails and names it, like any other writer:
run it again. A `VACUUM` at the default retention (7 days) never deletes the files of
a run in progress, which are minutes old.

## Reading a Delta table

dtpipe has no Delta reader of its own yet: it reads a table through DuckDB and its `delta`
extension.

```bash
dtpipe -i duck::memory: --duck-init "INSTALL delta; LOAD delta" \
  --query "SELECT * FROM delta_scan('./lake/sales')" -o sales.csv
```

For a table in Azure, DuckDB needs the `azure` extension and a secret. A service principal read
from the credential store looks like this:

```bash
dtpipe -i duck::memory: \
  --duck-init "INSTALL delta; LOAD delta; INSTALL azure; LOAD azure;
    CREATE SECRET lake (TYPE azure, PROVIDER service_principal,
      TENANT_ID '${{keyring://az-tenant}}', CLIENT_ID '${{keyring://az-client}}',
      CLIENT_SECRET '${{keyring://az-secret}}', ACCOUNT_NAME 'account')" \
  --query "SELECT * FROM delta_scan('abfss://lab@account.dfs.core.windows.net/tables/sales')" \
  -o sales.csv
```

Add `SET azure_transport_option_type='curl'` to the `--duck-init` when the files fail with
`Problem with the SSL CA cert`: DuckDB then uses the certificate store of the machine. This read
is checked on Azure Data Lake Storage Gen2 only, not on OneLake. A native reader will replace it.

## Pitfalls

- `--dry-run` refuses a column, an option, a key column or a table in the same words as the run.
- `--dry-run` judges the key, the table and its features; the run alone judges the key's values.
- A binary column that holds a null is refused, naming the column.
- An `Upsert` that would rewrite a row whose binary is null, written by another engine, is refused.
- Hooks (`--pre-exec` and the others) are refused: a Delta table runs no command.
- A failed checkpoint is only a warning: read the run's output if a long log slows readers.
- dtpipe neither compacts nor vacuums: a run with rows adds files, and removed files stay in the
  directory or the container.
- An Azure location is a directory, never a pattern: `*` and `?` are refused.
- A file system without hard links lets a reader catch a commit while it is being written.

---

Types, strategies and the option: [REFERENCE.md](../../REFERENCE.md#delta-lake)
