# Files: CSV, JSONL, Parquet, Arrow, XML

[← Connections](README.md) · [Documentation](../README.md)

```bash
dtpipe -i sales.csv      -o sales.parquet
dtpipe -i csv:sales.data -o parquet:sales.out      # a prefix, when the extension does not say
```

| Format | Read | Write | Options |
|:---|:---:|:---:|:---|
| CSV | ✅ | ✅ | `.csv`, and `.tsv` read and written tab-separated; `--csv-separator`, `--csv-has-header` (reader), `--csv-header` (writer), `--encoding` |
| JSONL | ✅ | ✅ | One JSON object per line; `--path` selects a sub-document |
| Parquet | ✅ | ✅ | Columnar; reads and writes list, struct and map columns |
| Arrow IPC | ✅ | ✅ | `--arrow-compression` |
| XML | ✅ | — | `--path "//Product"` selects the record element |

## Standard input and output

Use `-` as the path:

```bash
cat export.csv | dtpipe -i csv:- -o jsonl:- --mask "email:###****" | jq .
dtpipe -i "pg:…" --query "SELECT * FROM users" -o jsonl:- --no-stats > users.jsonl
```

## Several files at once

A `*` or `?` in the file name reads every match as one stream, in path order:

```bash
dtpipe -i "daily/*.csv" -o events.parquet
```

The first file sets the schema; a file with other columns stops the run. Matching nothing is an
error. Locally, the wildcard must be in the file name, not in a folder name; object storage allows
both (see [Object storage](object-storage.md)).

## Parquet row groups

A Parquet file whose columns are all flat is read in small batches whatever the size of its row
groups. A file that has a nested column (a struct, a map, a list of lists) is decoded one row group
at a time, since its levels cannot be cut anywhere else, so what it holds in memory follows the size
of its row groups.

A Parquet file is written a row group at a time, closed at one million rows or about 128 MB of
encoded data. A timestamp is stored as a 64-bit integer, never INT96, in the unit of its column, and
a NULL binary stays NULL. The pages are version 1 with plain integers and booleans, which DuckDB,
pyarrow, pandas, polars, Spark, delta-rs, sling and ingestr read, as they read the version 2 pages
of `--parquet-pages V2`. Two columns of one name, a duration, a column of nulls and a 128-bit
integer are refused before the file exists.

### Pages for a smaller file

The pages are version 1, with plain integers and booleans, which every reader takes. Version 2 pages
make the file 25 to 30 % smaller at the same speed on the set measured. Write them when every reader
of the fleet is up to date: a dtpipe up to 1.26 refuses a V2 file, with an error, when it holds a
boolean, a timestamp, a date, a decimal of 18 digits or fewer, an 8-bit integer or a list.

```bash
dtpipe -i "pg:…" -q "SELECT * FROM orders" -o orders.parquet --parquet-pages V2
```

In YAML the key is `pages`, under `provider-options` -> `parquet-writer`. Under both profiles an
older dtpipe still reads a nanosecond timestamp or time at the microsecond and refuses a struct, a
map or a list of text. A dtpipe after 1.26 reads the files of every release, whatever the pages.

## Text columns are text until you say otherwise

A CSV has no types: every column is a string. Summing one fails.

```bash
# ✗ Binder Error: No function matches sum(VARCHAR)
dtpipe -i orders.csv --alias o --from o --sql "SELECT sum(amount) FROM o" -o total.csv

# ✓ infer the types from a sample of rows
dtpipe -i orders.csv --auto-column-types --alias o --from o --sql "SELECT sum(amount) FROM o" -o total.csv

# ✓ or declare the ones that matter
dtpipe -i orders.csv --column-types "amount:decimal,order_id:int32" --alias o …
```

This applies to CSV, JSONL and XML. `--max-sample` sets how many rows inference reads.

- A number uses `.` as its decimal point and no thousands separator: `1,5` is refused.
- A value that does not fit its type stops the run, naming the line and the column.
- Inference never rounds: a number that a `double` cannot hold exactly stays a `decimal` or text.
  Declare `decimal` for exact arithmetic, since `4.29` is inferred as a `double`.

The type names and the rules: [REFERENCE.md](../../REFERENCE.md#type-hints).

## Nested values

A list or a nested object keeps its shape where the target has one (a Parquet list, struct or map, a
PostgreSQL array), and is written as JSON text elsewhere. To turn a nested field into its own
column:

```bash
dtpipe -i events.jsonl \
  --compute "severity:row.payload.severity" --compute-types "severity:string" --drop payload \
  -o "pg:…" --table events
```

---

See also: [SQL and JavaScript](../guides/sql-and-javascript.md) ·
[REFERENCE.md](../../REFERENCE.md#source-reader-options)
