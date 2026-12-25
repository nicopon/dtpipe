# DuckDB

[← Connections](README.md) · [Documentation](../README.md)

DuckDB plays two roles in dtpipe:

- **a provider**: read from or write to a `.duckdb` file, or an in-memory database, with `duck:`;
- **the SQL engine** behind `--sql`: see [SQL and JavaScript](../guides/sql-and-javascript.md).

## As a provider

```bash
dtpipe -i duck:analytics.duckdb --query "SELECT * FROM sales WHERE year = 2026" -o sales.parquet
dtpipe -i sales.parquet -o duck:analytics.duckdb --table sales
dtpipe -i "duck::memory:" --query "SELECT 1 AS id" -o out.csv      # in memory, no file
```

## Naming the table

`--table` reads as DuckDB reads a name, up to `catalog.schema.table`. A database attached with
`--duck-init` is a catalog, under its `AS` name:

```bash
dtpipe -i sales.parquet -o duck:local.duckdb \
  --duck-init "ATTACH 'warehouse.duckdb' AS lake" --table lake.main.sales
```

| `--table` | The table |
|:---|:---|
| `sales` | In the current schema, `main` unless `--duck-init` ran a `USE`. A table of that name in another schema or an attached database is not looked at |
| `staging.sales`, `lake.sales` | In the schema `staging`, or in the attached database `lake`. A name that is both a schema and a database is refused: write the three parts |
| `lake.main.sales` | In that database and that schema |
| `'"a.b"'`, `'lake.main."a.b"'` | A part whose own name holds a dot goes in double quotes |

A missing table is created where its name says; its database and its schema must exist. A database
attached `READ_ONLY` refuses the run, and nothing is written elsewhere.

## Writing into an existing table

A value its column cannot hold stops the run with exit `1`, naming the column: a number out of
range, or a decimal with more digits than the column. The run writes none of its rows.

| Source | What happens |
|:---|:---|
| Another type than the column's, whose value the column gives back (`HUGEINT` into `BIGINT`, `DATE` into `TIMESTAMP`, `TIMESTAMP` into `VARCHAR`) | Written |
| A value the column would round or cut, or a type with no conversion (`TIMESTAMP` into `TIME`) | Refused: cast it in the query, as in `CAST(seen AS TIME)` |
| `STRUCT`, `MAP`, `UNION`, `INTERVAL`, a list of these | Refused before the table is touched: cast to `VARCHAR` in a SQL step |
| A list or an array of scalars | Written as a list |
| `ENUM` | Written as text |
| `HUGEINT`, `UHUGEINT` | Read as `DECIMAL(38,0)`, which a created table declares; an existing `HUGEINT` column takes it back |
| `TIMESTAMP_S`, `TIMESTAMP_MS`, `TIMESTAMP_NS` | Read as `TIMESTAMP`: a value with digits below the microsecond is refused. An existing column of these types takes the values it keeps |
| A decimal with no declared width | Creates a `DECIMAL(38,18)` |

The full rules: [Types a writer cannot write](../../REFERENCE.md#types-a-writer-cannot-write).

## A run writes all or nothing

```bash
dtpipe -i daily.parquet -o duck:analytics.duckdb --table sales --strategy Truncate
```

The writer runs in one transaction. If the run fails or is cancelled, `sales` is left as it was:
the `Truncate` and every row written so far are rolled back. `--on-error-exec` runs after the
rollback.

A lake catalog attached with `--duck-init` records the run as one snapshot. Such a catalog may
hold no constraints: create its tables without `--key`.

## Extensions: `--duck-init`

`--duck-init` runs SQL on the DuckDB connection right after it opens. It loads extensions, which
reach what dtpipe has no provider for: HTTP, spatial formats, Excel.

```bash
dtpipe -i duck::memory: \
  --duck-init "INSTALL httpfs; LOAD httpfs; SET s3_region='eu-west-1'" \
  --query "SELECT * FROM read_parquet('s3://bucket/dt=2026-*/part-*.parquet')" \
  -o report.csv
```

- Each branch of a DAG has its own connection: give `--duck-init` to every branch that needs it.
- It accepts `keyring://`, `${{ENV}}` and `@file`, so credentials stay out of the command line.
- It is not `--pre-exec`, which runs on the target database.
- Extensions are downloaded on first use: an air-gapped host needs them installed beforehand.

---

See also: [Object storage](object-storage.md) · [REFERENCE.md](../../REFERENCE.md#duckdb)
