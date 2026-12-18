# Delta Lake

[← Connections](README.md) · [Documentation](../README.md)

`delta:` reads and writes a Delta Lake table in a local directory or in Azure Blob Storage:
Parquet data files, and a log of commits that says which of them make the table.

```bash
dtpipe -i delta:./lake/sales -o sales.csv                      # reads the latest version
dtpipe -i delta:./lake/sales --delta-version 3 -o sales.csv    # reads version 3
dtpipe -i sales.parquet -o delta:./lake/sales                      # creates the table, then appends
dtpipe -i sales.parquet -o delta:./lake/sales --strategy Truncate  # replaces the rows, keeps the columns
dtpipe -i sales.parquet -o delta:./lake/sales --strategy Recreate  # replaces the rows and the columns
dtpipe -i sales.parquet -o delta:./lake/sales --strategy Upsert --key id  # replaces the rows by key
```

The first run creates the table from the source's columns. A directory that already holds a
`_delta_log` is recognised without the prefix, to read and to write. A location in S3 (`s3://`) is
refused: it is not supported yet.

Delta Lake support is **experimental**: its options and its behaviour may change between
releases.

## Reading a table

```bash
dtpipe -i delta:./lake/sales -o sales.parquet
dtpipe -i delta:./lake/sales --delta-version 12 -o sales_v12.parquet
dtpipe -i delta:./lake/sales -o csv:- --dry-run 10
```

A read gives the rows of the table's latest version, or of the version `--delta-version` names.
A row that Spark or delta-rs deleted through a deletion vector is not read. Reading writes nothing
under the table.

The table's schema decides each column's type. A `timestamp` reads as an instant in UTC, a
`timestamp_ntz` as a time with no zone, and a decimal keeps its width. A column added after a file
was written reads as null in that file's rows. A partition column takes the value of its file's
partition, null included. A table with column mapping by name gives each column its name in the
table.

A version the table never had is refused, and so is one whose commits the table's log retention
has deleted. A version whose data files a `VACUUM` deleted fails at the first missing file. There
is no reading by date.

Rows come file after file, in the order the files were written.

## A table in Azure Blob Storage

The location is a directory of a container, as in `az://`, `azure://` and `abfss://` for the
[Azure Blob](object-storage.md) provider. The prefix `delta:` is always needed there:

```bash
dtpipe -i sales.parquet -o delta:az://lake/tables/sales \
  --azure-connection-string "${{keyring://azure-conn}}"
dtpipe -i delta:abfss://lab@account.dfs.core.windows.net/tables/sales -o sales.parquet
```

The credential options are those of the Azure provider and resolve in the same order, down to
`AZURE_*` variables and managed identity when none is given; see
[Credentials](object-storage.md#credentials). In a job, they go in the `azure` block, or in the
Delta block, which wins a key both carry:

```yaml
sales:
  input: sales.parquet
  output: delta:az://lake/tables/sales
  provider-options:
    azure:
      account-name: myaccount
      sas-token: ${{AZURE_STORAGE_SAS_TOKEN}}
    delta-writer:
      strategy: Truncate
```

Everything else on this page holds as it does locally: reading, the strategies, the types, one
version per run, and `--dry-run`.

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

A table that uses a feature dtpipe does not honour in a write is refused, naming the feature:
column mapping, V2 checkpoints, CHECK constraints, generated or identity columns, among others. A
partitioned table takes only a `Recreate`, which makes it unpartitioned.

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

An `Upsert` into a table with `delta.appendOnly` or a change data feed is refused. So are an
`Upsert` and an `Ignore` into a table whose files carry deletion vectors: run `REORG TABLE … APPLY
(PURGE)` in Spark first, or replace the rows with `Truncate`.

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

## Pages of the data files

The data files are Parquet with version 1 pages, plain integers and booleans, which every reader of
Delta takes. `--parquet-pages V2` (YAML: `pages`, under `provider-options` -> `delta`) writes
version 2 pages, which DuckDB, delta-rs, Spark and the other readers of Delta take too, in files 25
to 30 % smaller at the same speed on the set measured: choose it when every reader of the fleet is
up to date. A dtpipe up to 1.26 refuses such a file, with an error, when it holds a boolean, a
timestamp, a date, a decimal of 18 digits or fewer, an 8-bit integer or a list. A checkpoint is
always written as version 1 with plain encodings, whatever the option, since every reader and every
node reads it.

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

## A table dtpipe refuses to read

```text
Error: -> DeltaFeatureRefusedException: Cannot read the Delta table at './lake/sales':
'typeWidening' (…). To read it anyway, go through DuckDB's delta extension: …
```

A table that uses a feature a reader must honour and dtpipe does not is refused before a row is
read, naming the feature: type widening, variant columns, a table a catalog manages, column mapping
by id, among others. So is a struct or a map. DuckDB's `delta` extension
reads such a table:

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
`Problem with the SSL CA cert`: DuckDB then uses the certificate store of the machine.

## Pitfalls

- `--dry-run` refuses a column, an option, a key column or a table in the same words as the run.
- A read of a table with a feature dtpipe does not honour fails at `--dry-run` as at the run.
- A partition of timestamps written without a zone stops a read at its first file.
- `--dry-run` judges the key, the table and its features; the run alone judges the key's values.
- Hooks (`--pre-exec` and the others) are refused: a Delta table runs no command.
- A failed checkpoint is only a warning: read the run's output if a long log slows readers.
- dtpipe neither compacts nor vacuums: a run with rows adds files, and removed files stay in the
  directory or the container.
- An Azure location is a directory, never a pattern: `*` and `?` are refused.
- A file system without hard links lets a reader catch a commit while it is being written.

---

Types, features, strategies and the options: [REFERENCE.md](../../REFERENCE.md#delta-lake)
