# DtPipe CLI Reference

> **Docs map:** [README.md](./README.md) — quick start · [docs/](./docs/README.md) — guides ·
> [EXTENDING.md](./EXTENDING.md) — new adapters/transformers · [CLAUDE.md](./CLAUDE.md) —
> contributor internals.

## Table of Contents

- [Synopsis](#synopsis)
- [Core Options](#core-options)
- [Secret Management](#secret-management)
- [Value Resolution](#value-resolution)
- [Providers](#providers)
- [Source (Reader) Options](#source-reader-options)
- [Data Transformations](#data-transformations)
- [Schema & Projection](#schema--projection)
- [Target (Writer) Options](#target-writer-options)
- [Execution & Statistics](#execution--statistics)
- [DAG Syntax](#dag-syntax)
- [YAML Job File Schema](#yaml-job-file-schema)
- [Provider-Specific Options](#provider-specific-options)
- [Incremental Loading](#incremental-loading)
- [Sample Mode and Materialisation](#sample-mode-and-materialisation)
- [Shell Completion](#shell-completion)
- [Studio](#studio-dtpipe-studio)
- [Distributed pipeline](#distributed-pipeline)
- [Model Context Protocol (MCP) Server](#model-context-protocol-mcp-server)
- [MCP Guardrails](#mcp-guardrails-isqlsafetypolicy--iapprovalgate)

## Synopsis

```
dtpipe -i SOURCE [OPTIONS] -o DESTINATION
dtpipe --job FILE [OVERRIDES]
```

This page lists the flags in common use. `dtpipe --help` lists every flag the binary carries,
grouped by provider and transformer; `dtpipe providers` lists the providers.

---

## Core Options

| Flag | Description |
|:---|:---|
| `-i`, `--input SOURCE` | Source ADO.NET connection string or file path |
| `-o`, `--output DEST` | Target ADO.NET connection string or file path |
| `-q`, `--query SQL` | SQL query (required for database sources) |
| `--dry-run N` | Run the pipeline over N source rows without writing |
| `--job FILE`, `-j FILE` | Load a pipeline from a YAML job file; given once per command line. The file is the source of the branches: [only engine controls](#execution--statistics) may be given beside it |
| `--export-job FILE` | Serialize the current CLI pipeline to YAML and exit |
| `--alias NAME` | Name the current branch for DAG references |
| `--cursor COLUMN` | Cursor column for incremental loading (writer-side tracking) |
| `--state PATH` | State file path for cursor persistence (writer-side) |
| `--cursor-from VALUE` | Global override cursor value for this run |
| `--version` | Print version and exit |

---

## Secret Management

DtPipe stores secrets in the OS credential store (macOS Keychain, Windows Credential Manager, Linux
Secret Service).

```bash
# Store a connection string
dtpipe secret set prod-db "pg:Host=...;Password=secret"

# Use it as a connection string
dtpipe -i keyring://prod-db --query "SELECT * FROM users" -o users.parquet

# Inline substitution within a larger string
dtpipe -i duck:memory --duck-init "LOAD httpfs; SET s3_access_key_id='${{keyring://aws-key}}';" ...
```

| Command | Description |
|:---|:---|
| `dtpipe secret set <alias> <value>` | Store or update a secret |
| `dtpipe secret list` | List all stored aliases |
| `dtpipe secret get <alias>` | Print a secret value |
| `dtpipe secret delete <alias>` | Delete a specific secret |
| `dtpipe secret nuke` | Delete all stored secrets |

Secrets can be referenced in two ways:
- **`keyring://alias`** — replaces the entire value (connection strings, `--duck-init`)
- **`${{keyring://alias}}`** — inline substitution within a string

> See [Value Resolution](#value-resolution) for the full resolution pipeline, supported contexts,
> and CLI/YAML differences.

---

## Value Resolution

DtPipe resolves string values through a sequential pipeline before use. The available mechanisms
depend on the context.

### Resolution pipeline

1. **Full-value replacement** (mutually exclusive — first match wins):
   - `@/path/to/file` — load entire file content
   - `keyring://alias` — load full value from OS keyring

2. **Inline substitution** (applied to the result of step 1):
   - `${{ENV_VAR}}` — substitute an environment variable
   - `${{keyring://alias}}` — substitute an inline keyring secret
   - `${{cursor://path|default}}` — substitute the cursor value a state file keeps, or the default
     while it keeps none (without a default, that run is [refused](#incremental-loading))
   - `${{param://name}}` — substitute a parameter the branch declares, from `--params` or its
     default (job files only: [Parameters of a branch](#parameters-of-a-branch))

Steps are composable: a keyring block can itself contain `${{ENV_VAR}}` placeholders that are
resolved afterwards.

A variable is read inside `${{…}}` alone: `-o NAME` writes to a target called `NAME`, whether or
not a variable has that name, and `-o '${{NAME}}'` to the one the variable holds.

A `${{…}}` that nothing resolves (a variable that is not set, an alias the keyring does not hold)
stops the run with exit code `1`, naming it, before anything is written. A variable set to an empty
text resolves to it.

A file you write (a job file, an `@file`, the values of `--params`) is read as UTF-8, or as its byte
order mark says. Bytes that are not UTF-8 stop the run with exit code `1`, naming the file and the
line: save the file in UTF-8.

### Compatibility matrix

Not all mechanisms are available in every context:

| Context | `@file` | `keyring://` | `${{ENV_VAR}}` | `${{keyring://…}}` | `${{cursor://…}}` | `${{param://…}}` |
|:---|:---:|:---:|:---:|:---:|:---:|:---:|
| Connection strings (`-i`, `-o`) | ✅ | ✅ | ✅ | ✅ | ✅ | — |
| `--duck-init` | ✅ | ✅ | ✅ | ✅ | ✅ | — |
| `--query` | ✅ | ✅ | ✅ | ✅ | ✅ | — |
| `--pre-exec`, `--post-exec`, etc. | ✅ | ✅ | ✅ | ✅ | ✅ | — |
| `--compute`, `--expand`, `--filter` scripts| ✅ | ✅ | ✅ | ✅ | ✅ | — |
| YAML job files (text values) | — | — | ✅ | ✅ | ✅ | ✅ |

> [!IMPORTANT]
> **YAML Interpolation**: In YAML job files, `${{ENV_VAR}}`, `${{keyring://...}}` and
> `${{cursor://...}}` interpolations run through the same resolver engine as the CLI (env → keyring
> → cursor, in that order), applied to each scalar as it is read. They reach every **text** value —
> `input`, `output`, `query`, and every `provider-options` entry, `separator` included. They do not
> reach a key the loader converts to another type: `batch-size: ${{SIZE}}` fails with the token
> quoted back, because the token is what `int` is asked to parse. Full-value replacement (`@file`
> and `keyring://alias` without braces) only works for specific string fields that pass through the
> CLI resolver (connection strings, queries, hooks, and transformer scripts).
>
> `--export-job` writes the reference, never the value it resolves to — on both entry points.

### Parameters of a branch

A branch of a job file declares the values a run may choose under `parameters:` and cites each as
`${{param://name}}` in any text value:

```yaml
orders:
  input: "pg:Host=db;Database=shop"
  provider-options:
    pg:
      query: SELECT * FROM orders WHERE region = '${{param://region}}' AND created_at >= '${{param://since}}'
  output: csv:orders-${{param://region}}.csv
  parameters:
    region: { type: enum, values: [EU, US, APAC], default: EU }
    since: { type: date, default: "2024-01-01" }
```

```bash
dtpipe --job orders.yaml --params region=US,since=2024-06-01
```

| Key | Holds |
|:---|:---|
| `type` | `enum`, `integer`, `date` or `instant` |
| `values` | The values an `enum` offers; a declaration of another type lists none |
| `default` | The value of a run that gives none. Without one, every run must give a value |
| `cursor` | What the value does to the cursor of the branch: `per-value` (an `enum` only) keeps one cursor per value, `shared` leaves the value out of what the cursor keeps and compares. Absent: the cursor keeps the value and refuses a run that gives another |

| Type | Admits |
|:---|:---|
| `enum` | One of its `values`, each 1 to 64 letters, digits, `_`, `.` or `-` |
| `integer` | 1 to 18 digits |
| `date` | `YYYY-MM-DD` |
| `instant` | `YYYY-MM-DDThh:mm:ss` (a space may replace `T`), up to 7 fractional digits, then `Z`, `±hh:mm` or nothing |

- `--params` takes `name=value` pairs separated by commas, or `@file` with one pair per line. It
  is a global flag and is given once. `DTPIPE_PARAMETERS`, a JSON object of name to value, gives
  values too; `--params` wins name by name.
- A run stops before anything is read, written or created, naming the parameter, for a value its
  type refuses, a value missing with no default, a name no branch declares, or two branches that
  declare one name differently.
- A branch cites only its own parameters, and declares only parameters it cites. A branch that
  references a brick declares none: the brick declares its own on its node.
- A command line without `--job` declares none: `${{param://…}}` and `--params` are refused there.
- A value is public: the pages show it and the run's log keeps it. A declaration holds no `${{…}}`.
- Two declarations of one name carry the same `cursor`, absent included.
- A cursor's state file keeps one entry per value of the `per-value` parameters, and beside them
  the values with no `cursor` key: [State File Format](#state-file-format).

Walkthrough: [Parameters](docs/guides/parameters.md).

### Examples

```bash
# Connection string from keyring (full replacement)
dtpipe -i keyring://prod-db -q "SELECT * FROM users" -o users.parquet

# Inline keyring secrets in duck-init
dtpipe -i duck:memory \
  --duck-init "LOAD httpfs; SET s3_access_key_id='${{keyring://aws-key}}';" \
  -q "SELECT * FROM read_parquet('s3://bucket/data.parquet')" \
  -o result.csv

# Load SQL from a file
dtpipe -i pg:... -q @queries/export.sql -o export.parquet

# Environment variables
dtpipe -i "pg:Host=${{DB_HOST}};Database=${{DB_NAME}}" -q "SELECT 1" -o out.csv

# Composable: keyring value containing env var placeholders
dtpipe secret set s3-init "LOAD httpfs; SET s3_region='${{AWS_REGION}}';"
dtpipe -i duck:memory --duck-init "keyring://s3-init" ...
# → loads the block, then substitutes ${{AWS_REGION}}
```

---

## Providers

| Provider | Input | Output | Prefix | Requires query | Stdin/Stdout | Notes |
|:---|:---:|:---:|:---|:---:|:---:|:---|
| **DuckDB** | ✅ | ✅ | `duck:` | ✅ | — | `--duck-init` supported |
| **SQLite** | ✅ | ✅ | `sqlite:` | ✅ | — |
| **PostgreSQL** | ✅ | ✅ | `pg:` | ✅ | — |
| **MySQL / MariaDB** | ✅ | ✅ | `mysql:` | ✅ | — | Bulk needs `local_infile=ON`; see [MySQL](#mysql) |
| **Oracle** | ✅ | ✅ | `ora:` | ✅ | — |
| **SQL Server** | ✅ | ✅ | `mssql:` | ✅ | — |
| **CSV** | ✅ | ✅ | `csv:` / `.csv`, `.tsv` (tab-separated) | — | ✅ |
| **JsonL** | ✅ | ✅ | `jsonl:` / `.jsonl` | — | ✅ |
| **XML** | ✅ | — | `xml:` / `.xml` | — | ✅ |
| **Apache Arrow** | ✅ | ✅ | `arrow:` / `.arrow` | — | ✅ |
| **Parquet** | ✅ | ✅ | `parquet:` / `.parquet` | — | ✅ |
| **S3 object storage** | ✅ | ✅ | `s3://` / `s3a://` | — | — | See [Object storage](#object-storage-s3-azure) |
| **Azure Blob** | ✅ | ✅ | `azure://` / `az://` / `abfss://` | — | — | See [Object storage](#object-storage-s3-azure) |
| **Delta Lake** (experimental) | ✅ | ✅ | `delta:` / a directory holding `_delta_log` | — | — | Local directory or Azure Blob. See [Delta Lake](#delta-lake) |
| **Apache Iceberg** (experimental) | ✅ | ✅ | `iceberg:<namespace>.<table>` | — | — | REST catalog, or a local directory. See [Apache Iceberg](#apache-iceberg) |
| **Data Gen** | ✅ | — | `generate:N` | — | — |
| **Null** | — | ✅ | `null:` | — | ✅ |
| **Checksum** | — | ✅ | `checksum:` | — | ✅ |

> `dtpipe providers` lists what the binary carries, as a table on stderr. `dtpipe providers --format
> json` writes the same inventory to stdout for a script: one object per component with `name`,
> `kind` (`reader`, `writer`, `stream-processor` or `transformer`), `stdio` and `category`. A
> `transformer` also has `declarative`: `true` when its options say all it does, `false` when it
> runs code or reads a file. A source brick may carry only the first
> ([`dtpipe node`](#a-node-from-the-cli-dtpipe-node)). Such a transformer also has `options`, the
> keys its step takes under `options:`, and `mapped`: `true` when it names its columns under
> `mappings:` alone.

> For Stdin/Stdout: use `-` as the connection string (`csv:-`) or the bare provider name (`csv` =
> `csv:-`).

> **DuckDB dual role**: Beyond being a regular read/write provider, DuckDB also serves as the
> **internal SQL engine** for `--sql` branches in DAG pipelines (joins, unions, CTEs). See
> [DAG Syntax](#dag-syntax) and [Provider-Specific Options](#provider-specific-options) for details
> on `--duck-init`.

### Database Connection Strings (ADO.NET format)

DtPipe is powered by .NET database providers, which expect standard **ADO.NET connection strings**
rather than the connection URIs typically used in the Python/data ecosystem (e.g. by SQLAlchemy or
psycopg2).

* **ADO.NET format**: A list of semicolon-separated `Key=Value;` pairs (e.g.
  `Host=localhost;Database=mydb;`).
* **Python URIs** (e.g. `postgresql://user:pass@host:port/db`) are **not natively supported** by the
  underlying database drivers and must be translated.

For a comprehensive catalog of all connection string options, parameters, and database drivers,
visit **[connectionstrings.com](https://www.connectionstrings.com/)**.

#### Conversion Reference Table

If you are coming from Python or SQLAlchemy, use this translation guide to build your `-i` / `-o`
strings:

| Database | Prefix | Python URI Format | ADO.NET Format (DtPipe) |
|:---|:---|:---|:---|
| **PostgreSQL** | `pg:` | `postgresql://user:pass@host:port/db` | `pg:Host=host;Port=port;Database=db;Username=user;Password=pass` |
| **MySQL** | `mysql:` | `mysql+pymysql://user:pass@host:port/db` | `mysql:Server=host;Port=3306;Database=db;User ID=user;Password=pass` |
| **SQL Server** | `mssql:` | `mssql+pyodbc://user:pass@host/db` | `mssql:Server=host;Database=db;User Id=user;Password=pass;TrustServerCertificate=True` |
| **SQLite** | `sqlite:` | `sqlite:///path/to/file.db` | `sqlite:Data Source=path/to/file.db` |
| **Oracle** | `ora:` | `oracle+oracledb://user:pass@host:port/?service_name=service` | `ora:Data Source=host:port/service;User Id=user;Password=pass` |

---

## Source (Reader) Options

| Flag | Example | Description |
|:---|:---|:---|
| `--connection-timeout` | `30` | Connection timeout in seconds |
| `--query-timeout` | `60` | Seconds a query of a database server may leave the run without an answer before the run ends in an error (default: `0`, no limit). Oracle: the wait for the first row. SQLite: the wait for a locked database. DuckDB has no limit |
| `--unsafe-query` | | Allow non-SELECT queries (stored procs, etc.) |
| `--csv-separator` | `","` | CSV field separator |
| `--csv-has-header` | `false` | Whether the CSV has a header row (default: `true`). Takes `true` or `false`: see [Boolean flags](#boolean-flags) |
| `--encoding` | `windows-1252` | Encoding of a text source (CSV, JSONL, XML; default: `UTF-8`, or what an XML document declares), a code page included. A byte order mark wins over it. Bytes it does not decode stop the run, naming the line |
| `--column-types` | `"Id:uuid,Qty:int32"` | Explicit column type declarations for text readers. A hint naming no type, an entry without its `:type` and a column the source does not have are refused — see [Type hints](#type-hints) |
| `--auto-column-types` | | Infer column types from a sample of rows (size is `--max-sample`, default varies by reader) |
| `--max-sample` | `500` | Rows sampled to infer schema or column types for a text reader (CSV, JSONL, XML); `0` disables inference. Default: 100 for CSV, 1000 for JSONL and XML. A later JSONL or XML record that holds a key, an element or an attribute the sample did not stops the run, naming it. The rows of the sample are rows of the run, on standard input too. A name that differs from a column's by case alone is that column, and a record that gives a value to both spellings stops the run, unless a schema declares a column for each |
| `--path` | `"//Product"` | XPath / JSON path for record selection (XML, JsonL) |
| `--xml-namespaces` | `"p=urn:orders"` | **(XML only)** Namespace prefixes used in `--path`, as `prefix=uri`, comma-separated |
| `--ora-fetch-size` | `1048576` | **(Oracle only)** Fetch size in bytes |
| `--throttle` | `100` | **(`generate:` only)** Rows per second, to stand in for a slow source |
| `--query` / `-q` | `"SELECT ..."` | SQL query executed by database readers (or a path to a `.sql` file) |
| `--table` / `-t` | `"users"` | Source table name — auto-builds `SELECT * FROM <table>` when no `--query` is given (database readers). A qualified name is split on the dot and each part quoted the way the source engine spells it: `eshop.customers` reads `"eshop"."customers"` on PostgreSQL, `` `eshop`.`customers` `` on MySQL, `[eshop].[customers]` on SQL Server. Spell the value yourself — `'"an.awkward.name"'` — to keep a dot inside a single identifier |
| `--duck-init` | `"LOAD httpfs"` | **(DuckDB only)** SQL executed after connection open. See [Value Resolution](#value-resolution) |

---

## Data Transformations

Transformers execute in left-to-right order. Consecutive flags of the same type are grouped
into one step; a different flag type starts a new step. An option applies to the whole step it
sits in, wherever it falls among the step's flags.

```
--fake A --fake B --fake-locale fr --format C --fake D
→  FakeTransformer(A, B, locale fr) → FormatTransformer(C) → FakeTransformer(D)
```

- **One step holds one value per option.** Giving the same option twice in a step is accepted when
  both values agree and refused when they differ. To run two `--fake` groups with different
  locales or seeds, put another transformer's flag between them, or use a separate branch.
- **A step with nothing to do is refused.** `--fake-seed 42` alone, or cut off from its `--fake` by
  another transformer's flag, makes a step that anonymizes nothing: the run stops before it reads,
  and so does `--drop ","` or an empty `--not-null ""`.
- **A step's mappings read the columns the step receives.** `--compute "b:1" --compute
  "c:row.b + 1"` fails with `Column 'b' not found`: both are one step, and `b` does not exist yet.
  Put the dependent mapping in a later step — another transformer's flag between the two, or a
  new branch (`--from`). `--fake`, `--format` and `--expand` mappings may use what an earlier
  mapping of the same step produced.
- **`--skip-null` belongs to `--fake` and to `--compute`.** It binds to the step it follows and is
  refused anywhere else, since both claim it.
- **A struct a script returns has the fields of its column**, at any depth. A field it leaves out is
  null, and a key that differs from a field's name by case alone is that field. A value no field
  holds (`{ ...row.address, zip: 1 }` over an address with no `zip`) or two keys of one field stop
  the run, naming `address.zip`: add the field in the query or in a SQL step.
- **A JavaScript script keeps nothing from one row to the next.** A `--compute`, `--filter`,
  `--expand` or `--window-script` script cannot write a global or a built-in (`globalThis.n = 1`,
  `Math.x = 1`, `Array.prototype.x = 1`): the run fails, naming the write
  (`Cannot assign to read only property 'n' of Object`). An object of the script's own gets a method
  such as `toString` in its literal, not by assignment. A write to `row` lasts for that row,
  `Object.setPrototypeOf(row, …)` included. `Object.preventExtensions`, `Object.seal` and
  `Object.freeze` on `row` fail the run. Each window gets a new `rows` array.

| Flag | Syntax | Description |
|:---|:---|:---|
| `--fake` | `"Col:dataset.method"` | Generate fake data via [Bogus](https://github.com/bchavez/Bogus). **A column that does not exist in the incoming rows is created**, so `--fake` both anonymizes what is there and synthesizes what is not. **A value that is not a known faker path is refused**, naming what the dataset has — `Col:firstName` is an error, `Col:name.firstName` is the path. So is a mapping that gives no value |
| `--fake-locale` | `fr` | Locale for fake data generation |
| `--fake-seed` | `12345` | Global seed for reproducible random fakes (also acts as a base offset for deterministic row/column faking) |
| `--fake-seed-column` | `"UserId"` or `"Region,Branch"` | Column(s) used as a deterministic seed (same input -> same output). Supports comma-separated columns for composite seeds. |
| `--fake-seed-row` | | Row-index based deterministic mode (row N always gets the same values) |
| `--skip-null` | | Skip fake generation when the source value is null. Also a `--compute` option: it binds to the step it follows |
| `--mask-skip-null`, `--overwrite-skip-null` | | Leave a null value null instead of masking or overwriting it |
| `--format-skip-null` | | Write null instead of the template when every column it reads is null |
| `--mask` | `"Phone:###-****"` | Partial masking (`#` keeps original char, any other replaces) of the value's text. Without a pattern (`--mask email`, `--mask "email:"`), every character is replaced by `*`. A pattern shorter than the value leaves the rest in clear: `Phone:###-****` hides nothing past the eighth character. A date is `2024-03-01`, a time of day `10:11:12.5`. A binary, struct or list value has no text form and is refused, naming the column. A column the incoming rows do not have is refused |
| `--null` | `"ColName"` | Force a column to NULL. A column the incoming rows do not have is refused |
| `--not-null` | `"Id,Email"` | Declare columns that never hold a null: the run stops on the first one, naming the column and the record, and the [contract](#the-schema-a-pipeline-produces-is-a-contract) says `nullable: false`. An empty text is not a null, and an empty cell of a CSV's text column reads as one: `--filter` drops it. The step judges the rows as they are where it stands: a script after it (`--compute` of the column, `--expand`, `--window-script`) makes the column nullable again. Batches written before the fault stay in the target, unless the writer commits at the end |
| `--overwrite` | `"Status:Active"` | Set a static value for every row in a column. `"Status:"`, or `Status: ''` in a job file, writes an empty text; a mapping with no `:` is refused. The value is text and the column becomes a string; for a typed constant use `--compute "Col:12345" --compute-types "Col:int32"` |
| `--format` | `"Display:{First} {Last}"` | [.NET Composite Format](https://learn.microsoft.com/en-us/dotnet/standard/base-types/composite-formatting) using column names as placeholders. With no format of its own, a date is written `2024-03-01`, a time of day `10:11:12.5` and a timestamp `2024-03-01 10:11:12.123456`. A binary, struct or list value has no text form and is refused, naming the column and the placeholder: render it to text first with `--compute`, or convert it in the SQL query |
| `--compute` | `"Col:row.A * 2"` | JS expression, returned as is; a body of statements needs `return`. A result of `undefined` is an error, `null` is an empty value |
| `--compute-types` | `"Col:int32"` | Declare the CLR type of a column a `--compute` beside it writes; any other column is refused. Same vocabulary as `--column-types` — see [Type hints](#type-hints) |
| `--filter` | `"row.Val > 100"` | Drop rows where the JS expression returns falsy. Columns are read off `row`; a name the schema does not carry is an error, not an empty result. Any other error of the script fails the run, except reading a property of a `null` value, which is no match |
| `--expand` | `"row.Tags.split(',').map(t => ({ ...row, Tag: t }))"` | Expand one row into multiple. Must return an array of **row objects**, `[]` for none: anything else is refused (`undefined`, `null`, a single object, a `Set`, an array of plain values), and so is an object that leaves a column `undefined`; `null` is an empty value |
| `--expand-types` | `"Tag:string"` | Declare a column `--expand` creates, which every row object then sets. Undeclared keys are not in the output schema and are dropped, with a warning. A key that differs from a column's name by case alone is that column, and a row that sets both (`{ ...row, ID: 9 }` over `id`) stops the run; `--window-script` reads its rows the same way |
| `--window-count` | `5` | Accumulate N rows, then run `--window-script` over them |
| `--window-key` | `"CustomerId"` | Run `--window-script` each time this column's value changes |
| `--window-script` | `"rows.map(...)"` | JavaScript over the accumulated rows (`rows`); must return an array of **row objects**, `[]` for none, and anything else is refused as for `--expand`. Each object sets every column: one left `undefined` is an error, `null` is an empty value. `{ ...rows[0], total: t }` keeps the columns it does not name. A key that is no column is dropped with a warning: `--compute` can add the column before the window |

#### Fake values

`--fake` takes its values from the data of Bogus (its lists of names, cities, words…); dtpipe
composes them itself (a company name, a job title, an address). At an equal seed, 1.19.0 produces
other values than the versions before it: tables masked before and after the upgrade no longer join
on a fake value.

#### Type hints

`--column-types`, `--compute-types` and `--expand-types` share one vocabulary. A hint that names no
type is **refused**, rather than leaving the column at whatever type it already had.

A column `--column-types` names is one the source has, or the run is refused. A CSV says its columns
in its header. JSONL and XML say them record by record, and a field that only some records have
reads as null in the others: a name is refused when none of the first `--max-sample` records has it
while they hold a value under a name that is not listed, which is how a misspelled or renamed field
looks. Each file of a glob is held to the names on its own. For a field that a whole file may lack,
set `--max-sample 0`, which takes the names as they are.

A `datetime` column is a wall clock and a `datetimeoffset` column an instant. On every machine, a
text with an offset under `datetime` reads as its UTC value, and a text with no offset under
`datetimeoffset` reads as UTC. Every reader gives a `datetimeoffset` in UTC, since Arrow keeps no
offset per value: `03:04:05+02:00` reads as `01:04:05+00:00`, the same instant. A `string` column
keeps the text as written.

A `decimal`, `double` or `float` column reads a text with `.` as its decimal point and no group
separator: `1,5` and `1,000` are refused, so a file written with `--csv-decimal-separator ,` reads
back only as `string`. A number past the range of a `double` or a `float` is refused too; the
spelled-out `NaN` and `Infinity` read as what they say.

A decimal reads at the scale its source declares, and with no trailing zeros when it declares none,
whichever way the pipeline goes: `4.2` in a `DECIMAL(10,2)` reads as `4.20`, and `10.50` under
`--column-types v:decimal`, which declares no width, as `10.5`. A column with no declared width
holds 18 decimals: a value with more is refused, and one with only zeros past them reads without
them. A `string` column keeps the text as written.

A value a script returns (`--compute`, `--expand`, `--window-script`) follows the same reading:
`'2.5'` under `decimal` is 2.5, `'1,5'` under `double` is refused, and `uuid` reads a canonical UUID
text, `6f9619ff-8b86-d011-b42d-00c04fc964ff`. A number is never rounded to fit: `2.5` under `int32`
is refused and `3` is written. A boolean under an integer column is 0 or 1, and a number under
`bool` is refused. A number under `decimal` is the decimal its shortest spelling writes, `0.1` for
`0.1`, held to the column's width. Under a `string` column a number, a boolean or a date is written
in one spelling, the shortest digits or ISO 8601. An object is refused there: return
`JSON.stringify(…)`.

A script reads a date or a time of day as an object with the members of the .NET value:
`row.d.Year`, `row.d.AddDays(1)`, `row.d.ToString('dd/MM/yyyy')`. Its text is `2024-03-01` or
`10:11:12.5`, from `row.d.ToString()` as from `String(row.d)`, so it compares to a text:
`row.d > '2024-01-01'`. A timestamp, a column declared `d:date` included, is a JavaScript `Date`,
which no text compares to: use `row.t > new Date('2024-01-01')`.

A value a script hands back as it came, copied by `{ ...row }` included, is the value it received,
digit for digit. A calculation follows JavaScript, whose numbers hold about 15 digits:

- A whole number past `Number.MAX_SAFE_INTEGER` (9007199254740991) is a `BigInt`. It compares to any
  number exactly. `row.id + 1` is refused, naming the column: `BigInt(row.id) + 1n` computes exactly
  on every row, `parseFloat(row.id) + 1` on the nearest number.
- A decimal with more digits than a number keeps, such as `12345678901234567.891`, gives its exact
  text and its exact JSON. A calculation or a comparison is refused, naming the column:
  `parseFloat(row.amount) > 100` takes the nearest number.
- A `Date` stops at the millisecond: a timestamp a script moves, or makes from another, has no
  microseconds.

`JSON.stringify({ ...row })` writes every digit of a number, and a timestamp to the millisecond.

`--fake` over a column that exists keeps the column's type and converts its value by these rules:
`random.number` under a `double` column writes the same number, `finance.amount` under `double` the
nearest double, `random.bool` under an integer 0 or 1, and a template's text reads as the column's
type. A value the column cannot take, such as a boolean under `double` or a UUID under `decimal`,
stops the run naming the column and the generator. A column `--fake` creates takes its generator's
type. A template (`--fake "Label:{First} {Birth}"`) writes the cells it reads as `--format` does,
and refuses a binary, a struct or a list the same way.

Inference applies one rule to a number on every text reader, over the whole sample. A column is a
`double` when a `double` writes each value back with the same digits. Otherwise it is a `decimal`
when each value is written as one, and a `string` when not, so a number is never rounded to fit: a
40-digit integer stays text. Declare `decimal` for a column that needs exact arithmetic, since
`4.29` is inferred as a `double`.

| Type | Accepted spellings |
|:---|:---|
| `string` | `string`, `str`, `text` |
| `int` | `int`, `int32`, `integer` |
| `long` | `long`, `int64` |
| `float` | `float`, `float32`, `single` |
| `double` | `double`, `float64`, `number` |
| `decimal` | `decimal`, `numeric`, `money` |
| `bool` | `bool`, `boolean` |
| `DateTime` | `datetime`, `date` |
| `DateTimeOffset` | `datetimeoffset`, `timestamp`, `datetimetz` |
| `Guid` | `guid`, `uuid` |

---

## Schema & Projection

| Flag | Syntax | Description |
|:---|:---|:---|
| `--rename` | `"OldName:NewName"` | Rename a column |
| `--project` | `"Id,Name,Email"` | Keep only these columns (whitelist) |
| `--drop` | `"InternalId"` | Remove a column (blacklist). A column the incoming rows do not have is refused |

### Collection columns

A PostgreSQL array (`int[]`, `text[]`) and a DuckDB `LIST` move like any other column. A NULL
list, an empty list and a NULL element inside a list stay distinct end to end.

| Target | Result |
|:---|:---|
| Parquet | a native Parquet `LIST`, `STRUCT` or `MAP` |
| Arrow | an Arrow `ListType` column |
| CSV, and any text target | the list rendered as JSON — `[10,20,30]` |
| A database column that is not itself a collection | the same JSON text |

A nested object — a JSONL record with an object in one of its fields, an Arrow struct — follows the
same rule wherever the target has no composite type of its own: it is written as JSON text
(`{"severity":"info"}`), in the target's own text column. The declared schema decides, and the
rendering never changes it: Parquet still writes a real `LIST`, `STRUCT` or `MAP` for a column typed
as one, and only falls back to JSON text for a shape it was given no element type for.

A PostgreSQL `json` or `jsonb` column already there takes that text. To land a nested object as a
typed column per field, name it in the pipeline rather than relying on the target:

```bash
dtpipe -i events.jsonl \
  --compute "severity:row.payload.severity" --compute-types "severity:string" --drop payload \
  -o "pg:Host=…" --table events
```

**Parquet writes a timestamp as a 64-bit integer, never as INT96**, and a time of day as it is, each
in the unit of its column (seconds, which Parquet has no unit for, go as milliseconds). A timestamp
with a time zone is an instant (`isAdjustedToUTC`); one without is a wall clock. A NULL binary stays
NULL. The pages are version 1, with plain integers and booleans, which every reader takes.
`--parquet-pages V2` (YAML: `pages`) writes version 2 pages, with delta-binary-packed integers and
run-length booleans, in files 25 to 30 % smaller at the same speed on the set measured: choose it
when every reader of the fleet is up to date. DuckDB, pyarrow, pandas, polars, Spark, delta-rs,
sling and ingestr read both. **A dtpipe up to 1.26 refuses a V2 file loudly** when it holds a
boolean, a timestamp, a date, a decimal of 18 digits or fewer, an 8-bit integer or a list. Under
both profiles it refuses a struct, a map or a list of text.

A **source** column whose type the reader cannot map at all — a PostgreSQL `point` — is refused
when the schema is built, rather than read as something else. Cast it in your query: `col::json`,
`array_to_json(col)::text`.

A DuckDB `STRUCT`, `MAP` or `LIST` read through `duck:` arrives as a real composite, like any other
source: the reader takes DuckDB's own Arrow columns. So a field is addressable in the query
(`SELECT payload.severity AS sev`), and the JSON rendering above applies only where it applies to
everything else — at a target with no composite type of its own. `duck:` has one that dtpipe does
not write, so it refuses the column instead of writing it as something else: see
[Types a writer cannot write](#types-a-writer-cannot-write). A `LIST` of scalars stays a `LIST` in
DuckDB.

---

## Target (Writer) Options

| Flag | Syntax | Description |
|:---|:---|:---|
| `--strategy` | `Append` | Write strategy. One of: `Append`, `Truncate`, `DeleteThenInsert`, `Recreate`, `Upsert`, `Ignore`. **Database targets, `delta:` and `iceberg:`** — a file or object writer replaces its target and refuses the flag rather than accepting one it cannot honour. A database table that does not exist is created from the source's columns, whatever the strategy, with the columns `--key` names as its primary key. Nothing guarantees the rows of a table that one run both reads and empties: the source may read it once emptied, and the run succeeds with no row |
| `--table` | `"users"` | Override target table name (default: `export`). A database writer reads `table` or `schema.table` in the database it is connected to, whose own name may come first (`mydb.public.users`; `main.users` on SQLite, which has no schema), and `duck:` up to `catalog.schema.table`. A name of another database is refused before anything is written, in `--dry-run` too. A part that holds a dot goes in quotes: `'"a.b"'` |
| `--csv-header` | `false` | **(CSV only)** Whether to write the header row (default: `true`). Takes `true` or `false`: see [Boolean flags](#boolean-flags) |
| `--csv-quote` | `"'"` | **(CSV only)** Quote character (default: `"`) |
| `--csv-null-value` | `"NULL"` | **(CSV only)** Text written for a null value (default: empty) |
| `--csv-date-format` | `"dd/MM/yyyy"` | **(CSV only)** Format of a date (default: `yyyy-MM-dd`) |
| `--csv-timestamp-format` | `"yyyy-MM-dd HH:mm:ss"` | **(CSV only)** Format of a timestamp (default: `yyyy-MM-dd HH:mm:ss.ffffff`) |
| `--arrow-compression` | `zstd` | **(Arrow only)** Buffer compression: `none` (default), `lz4` or `zstd` |
| `--key` | `"Id,Code"` | Primary key column(s) for `Upsert`/`Ignore`. Auto-detected from DB if omitted; required by `delta:`, whose tables declare none, and by `iceberg:`, which does not read the identifier fields of the table |
| `--insert-mode` | `Bulk` | `Standard` or `Bulk` (high-speed batch insert for PG, Oracle, MSSQL) |
| `--auto-migrate` | | `ALTER TABLE` to add missing columns automatically. See [Schema modes](#schema-modes) |
| `--strict-schema` | | Abort the run on any schema incompatibility. See [Schema modes](#schema-modes) |
| `--no-schema-validation` | | Skip target inspection entirely. See [Schema modes](#schema-modes) |
| `--pre-exec` | `"TRUNCATE ..."` | SQL script to run **before** the target is read: the run judges and writes what it leaves |
| `--post-exec` | `"ANALYZE ..."` | SQL script to run **after** a successful transfer |
| `--on-error-exec` | `"..."` | SQL script to run on pipeline error |
| `--finally-exec` | `"..."` | SQL script to run regardless of outcome |
| `--prefix` | `"staging_"` | Table name prefix applied to all DB writers |
| `--duck-init` | `"LOAD azure"` | **(DuckDB only)** SQL executed after connection open. See [Value Resolution](#value-resolution) |
| `--delta-wall-clock` | `ntz` | **(Delta only)** How a timestamp without a time zone is stored: `ntz` or `utc`. See [Delta Lake](#delta-lake) |
| `--delta-version` | `12` | **(Delta reader only)** Reads the table as this version left it. See [Delta Lake](#delta-lake) |
| `--parquet-pages` | `V1Plain` | **(Parquet and Delta writers)** The pages of the file: `V1Plain` (default), which every reader takes, or `V2`, smaller files a dtpipe up to 1.26 cannot read. See [Collection columns](#collection-columns) and [Delta Lake](#delta-lake) |
| `--iceberg-catalog` | `https://catalog.example.com` | **(Iceberg reader and writer)** The catalog that holds the table: a REST catalog's URI, or a local directory. Its other options: see [Apache Iceberg](#apache-iceberg) |

> `--pre-exec`, `--post-exec` etc. accept inline SQL or `@` and a file path (`@scripts/pre.sql`).
> `--duck-init` runs on the DuckDB connection before reads or writes (unlike `--pre-exec` which
> runs on the target DB after connection).
>
> From `--pre-exec` on, a run that stops keeps what the hook did and runs `--on-error-exec` and
> `--finally-exec`, a `--strict-schema` refusal included.

### Identifier casing

An identifier — the target table, and every column — is handed to the engine the way that engine
reads it **unquoted**, so the name it stores is the name any other tool can type. Quoting is
reserved for what actually needs it: a reserved word, or a character the parser would not accept.

| Engine | `--table stock_moves` creates | `--table StockMoves` creates |
|:---|:---|:---|
| Oracle | `STOCK_MOVES` | `STOCKMOVES` |
| PostgreSQL | `stock_moves` | `stockmoves` |
| MySQL, SQL Server, SQLite, DuckDB | `stock_moves` | `StockMoves` |

**To keep an exact spelling, quote the value yourself** — `--table '"StockMoves"'` creates
`StockMoves` on every engine, and it is then addressable only in quotes, from dtpipe and from
anything else.

### Types a writer cannot write

A writer writes each column under the type its target format has for it — a DuckDB `DATE` stays a
`DATE` in DuckDB, Parquet and PostgreSQL, an unsigned integer stays unsigned where the format has
one. A type the format does not carry is **refused, never converted** and never written as text:
PostgreSQL has no unsigned integer, MySQL no type for an instant, Oracle no time of day. The
refusal comes before the target is touched — no file is created, no table emptied — names every
column at once, and gives the step that casts each one to a type the writer accepts:

```unknown
The pg writer cannot write these 2 columns as they arrive, and nothing was written:
  'qty': uint16; accepted instead: int32.
  'total': uint64; accepted instead: decimal(20, 0).
Cast each column to an accepted type in a SQL step before the writer: give this branch --alias src, and write to the target from the step:
  --from src --sql "SELECT * REPLACE (CAST(qty AS INTEGER) AS qty, CAST(total AS DECIMAL(20,0)) AS total) FROM src" -o <target>
```

The cast is yours to choose: a wider type changes what the target holds. `--dry-run` refuses in
the same words.

Every writer that reads values answers from one list, so a type it does not name is refused before
the target, never failed at its first value: an interval and a union. Only `arrow:` writes them,
since it reads no value. Each of them refuses a struct two of whose fields share a name, case
ignored (`a` and `A`), rows or none, naming both: no cast keeps both, so rename one at the source.
Beyond that list, `duck:` refuses a `STRUCT`, a `MAP`, a duration and a list of anything but a
scalar, which its driver cannot append. `parquet:` refuses a column of nulls, a duration, two
columns of one name and a struct with no field; under a list, a struct or a map it also refuses a
bit string and a time with a zone. `delta:` and `iceberg:` refuse what their tables have no type
for: see [Delta Lake](#delta-lake) and [Apache Iceberg](#apache-iceberg). Each gives the cast that
brings the column to a type the writer accepts.

A decimal column created for a source that declared no width holds what such a column carries:

| Writer | Column |
|:---|:---|
| `pg:` | `NUMERIC` |
| `ora:` | `NUMBER` |
| `duck:`, `mysql:`, `mssql:` | `DECIMAL(38,18)`: 20 integer digits, 18 decimals. Past them, a value is refused |
| `parquet:`, `delta:`, `iceberg:` | `DECIMAL(38,18)`, like a declared one |
| `sqlite:` | `REAL`, which refuses a value a double would round: see [Values a type cannot hold](#values-a-type-cannot-hold) |

A table that already exists keeps its columns, and a value with more decimals than its column keeps
is refused rather than rounded: see [Values a type cannot hold](#values-a-type-cannot-hold).
`--no-schema-validation` does not inspect the target, so nothing checks the value there.

Read back, a column created `DECIMAL(38,18)` declares that width: `1.23456` written to it reads as
`1.234560000000000000`. A `--sql` step is the same, since DuckDB declares what it returns.

A DuckDB 128-bit integer (`HUGEINT`, which `sum()` of integers gives, and `UHUGEINT`) is read as a
`decimal(38,0)`, so every writer that takes a decimal takes it, and a table created from one has a
`DECIMAL(38,0)`. An integer of 39 digits is refused: select it as `CAST(col AS VARCHAR)`. An
existing `HUGEINT` or `UHUGEINT` column takes the values back.

### Types a reader cannot read

A reader reads natively each type it knows and **refuses the rest when it opens**, before the first
row, naming every such column at once with its type and the expression, in the source's own SQL,
that reads it. It never decodes a type it does not know as text. The PostgreSQL reader refuses
`timetz`, `interval`, the network, geometric, range and text-search types, `money`, `oid` and the
`reg*` types, composites, and arrays of any of them:

```
The pg reader cannot read these 2 columns, and nothing was read:
  'ip': inet; select it as: ip::text AS ip
  'price': money; select it as: price::numeric AS price
Write each expression in the query where the column is selected.
```

**A column of a query has a name, or the reader refuses it when it opens.** SQL Server names no
expression and MySQL no empty text, so `SELECT COUNT(*) FROM orders` stops there on SQL Server;
write `SELECT COUNT(*) AS total FROM orders`. The message gives the rank of every such column:

```
The query gives no name to columns 1, 3 of its result, and nothing was read. Name each one in the query with AS, for example: SELECT COUNT(*) AS total.
```

**Two columns of one name are refused where one of them would be lost.** The `SELECT *` of a join
often gives such a pair, and so do two unnamed expressions on PostgreSQL, which names both
`?column?`. What keeps a place for each takes them: `csv:`, `arrow:`, `--merge`. What holds one
value per name refuses them, in a sample too: `jsonl:`, `parquet:`, `--sql`, a table that has such a
column or that the run creates, before `Truncate` empties it. A database, a `delta:` and an
`iceberg:` table take `a` and `A` for one name; `jsonl:` and `parquet:` tell them apart. A table
that lacks the column takes neither, as it takes no other column it lacks. Among the steps:

- those that act on every column of a name take the pair: `--drop`, `--mask`, `--null`,
  `--not-null`, `--overwrite`, and `--format` or `--fake` for the column it writes;
- those that read or write one column refuse it: `--project`, `--rename`, `--compute`,
  `--window-key`, `--expand-types`, `--fake-seed-column`, a column in a `--format` or `--fake`
  template, and a script that reads it (`row.a`, or a whole row: `{ ...row }`, `[row]`).

Give each one a name of its own in the query: `SELECT o.id AS order_id, c.id AS customer_id`. Where
only the case differs, a step reads the column spelled as you write it, so `--rename "A:b"` parts
`a` from `A`.

**Each type travels in one form, whichever encoding its source uses.** A source that holds Arrow or
Parquet (`duck:`, `--sql`, `arrow:`, `parquet:`, `delta:`) may write one type several ways; its
reader brings the column, at any depth, to the form every step and every writer knows:

| The source holds | It reads as |
|:---|:---|
| A text or a binary under 64-bit offsets or as views (what Polars writes) | A text, a binary |
| A list under 64-bit offsets, as a view, or of a fixed size | A list |
| A dictionary (a DuckDB `ENUM`), run-length encoded values | Its values |
| A date in milliseconds | A date. One that carries a time of day is refused |
| A timestamp in seconds, milliseconds or nanoseconds | A timestamp in microseconds. One with digits below them, or outside the years they count, is refused |
| A time of day in seconds, milliseconds or nanoseconds | A time of day in microseconds. One with digits below them is refused |
| A duration in seconds, milliseconds or nanoseconds | A duration in microseconds. One with digits below them, or past what they count, is refused |
| A decimal on 32, 64 or 256 bits | The same decimal on 128 bits |
| A decimal declared past 38 digits | A decimal with no declared width: `decimal(38,18)`, where a value that does not fit is refused |
| A half-precision float | A 32-bit float |
| A 128-bit integer of DuckDB | A `decimal(38,0)` |

So `arrow: → arrow:` keeps the values and not the encoding. An interval and a union have no such
form: `arrow: → arrow:` carries them as they are, and a step that has to read a value of one stops
there, naming the column.

The database readers follow the same rule: a `datetime2(7)`, a `datetimeoffset(7)`, a `time(7)`
or an Oracle `TIMESTAMP(9)` whose value has digits below the microsecond is refused, never cut. Cast
it in the source query: `CAST(seen AS datetime2(6))`, `CAST(seen AS TIMESTAMP(6))`.

`parquet:` decodes and announces each column itself, and reads a struct, a map and a list of any
element as the composite it is, and a UUID as one at every depth. An INT96 timestamp is read at the
microsecond, whatever its year, and refused when it has digits below it. It refuses when it opens,
naming the column: an interval, a union, a variant and a decimal of more than 76 digits. Parquet is
read from its end, so `parquet:-` is refused: write the stream to a file first, or pass `arrow:-`.

`--dry-run` refuses in the same words.

### Values a type cannot hold

A column's type can be readable and one of its values not. That value **stops the run with code 1**,
naming where it stands, the column, its type and the way out. Nothing replaces it, and the refusal
never quotes it:

```
Record 12: column 'valid_to' (timestamp) holds infinity, which no date or time type here can hold. Select it as: valid_to::text AS valid_to
```

| Value | Where | Way out |
|:---|:---|:---|
| `infinity` or `-infinity` under `date`, `timestamp`, `timestamptz`, in an array too; a year outside 1 to 9999 | `pg:` reader | `col::text` |
| `NaN` or more digits than a `decimal` holds under `numeric`; a `text[]` of two dimensions | `pg:` reader | `col::text` |
| A decimal past the width it reads under | The database readers | A cast in the source query |
| A decimal with more than 28 decimals, or more significant digits than a `decimal` keeps (28, or 29 under 7.9 · 10²⁸) | A script that reads the column, `csv:`, `jsonl:` and `pg:`, and `duck:` into a column of another type, from `duck:`, `arrow:`, `parquet:` or a `--sql` step | A cast in the source query or the SQL step, to a float or to text |
| A timestamp, a time of day or a duration with digits below the microsecond: a `TIMESTAMP_NS`, a `TIME_NS`, a `datetime2(7)`, a `time(7)`, an Oracle `TIMESTAMP(9)`, a Parquet INT96 | `duck:`, `--sql`, `arrow:`, `parquet:`, `delta:`, `mssql:`, `ora:` | A cast to six digits in the source query |
| A value past the width of its Arrow type | Any reader | A cast in the source query, or a `string` column |
| A text that does not read as the declared or inferred type: `1,5` under `decimal`, more digits than a `decimal` holds, or more decimals than its column's width; a moment with digits below the microsecond | `csv:`, `jsonl:`, `xml:` | Correct the cell, or a `string` column |
| A value of another kind than its `list` or `struct` column | `jsonl:` | A `string` column, which keeps its JSON text |
| A key written twice in one object, at any depth, each time with a value, the same one included: `{"a":1,"a":2}` | `jsonl:` | Rename one at the source, leave the column out with `--column-types`, or a `string` column for the object that holds them |
| `NaN`, `Infinity`, `-Infinity`: JSON has no number for them | `jsonl:` writer | Filter it out, or read the column as text |
| `NaN`: SQLite stores it as NULL | `sqlite:` writer | Filter it out, or read the column as text |
| A decimal a double would round, under a `REAL` column | `sqlite:` writer | A `string` column |
| A value the existing column does not give back: a decimal `2.5` into an `INTEGER`, `70000` into a `SMALLINT`, `5` into a `BOOLEAN`, 22:30 into a `DATE`, an integer past 2⁵³ a `DOUBLE` rounds | The database writers but `sqlite:`, with or without a step | A rounding or a cast in the source query or a SQL step, or a wider column |
| A time or a timestamp with more digits of a second than the existing column keeps: `10:11:12.5` into an Oracle `DATE`, a MySQL `DATETIME`, a SQL Server `datetime2(0)`, a PostgreSQL `timestamp(0)` | The database writers but `sqlite:`, with or without a step | Cut it in the source query or a SQL step, `date_trunc('second', seen)`, or a column that keeps the fraction |
| A value the existing column would move, round or cut by a rule of its own: a time between two steps of a `datetime`, seconds into a `smalldatetime`, more than 4 decimals into a `smallmoney`, a number under 100 into a MySQL `YEAR`, more decimals than a MySQL `DOUBLE(10,2)` declares, `1250` into a `NUMERIC(5,-2)`, which keeps the hundreds, and, under `--insert-mode Bulk`, a text or bytes longer than the Oracle column | `mssql:`, `mysql:`, `ora:`, `pg:` writers | Round or cut it in the source query or a SQL step, or a wider column |
| A value of a type the existing column has no conversion for: a binary into a text, a number into a time, a binary or a UUID, a time of day into a date | The database writers but `sqlite:` | A cast in the source query or a SQL step |
| Any value into an existing column whose type takes no text: `money`, `oid`, a network, geometric or range type, an array | `pg:` writer | A `text` column, cast in the database |
| A text the existing column would round or cut, or that does not read as its type: `12.345` into a `numeric(10,2)`, `2.5` into an `INTEGER`, `1,5` into a `DOUBLE`, more digits than a `DOUBLE` gives back, digits past the microsecond into a `TIMESTAMP`, a time of day into a `DATE` | The database writers, with or without a step | A rounding or a cast in the source query or a SQL step |
| A double whose 15 significant digits are more decimals than the existing column keeps: `1.23456` into a `DECIMAL(18,3)`, `2.5` into an `INTEGER`. `0.30000000000000004` into a `DECIMAL(18,2)` is written `0.30` | The database writers but `sqlite:` | A rounding in the source query or a SQL step |
| A text a column of numeric affinity would store as a `REAL` that rounds it | `sqlite:` writer | A `TEXT` column |
| A decimal with more decimals than the existing column it goes to keeps: `1.23456` into a `DECIMAL(18,3)` | The database writers, under a strategy that keeps the table | Round it in a SQL step, or widen the column |

Into an existing column of another type, a database writer but `sqlite:` writes a value the column
gives back, and refuses any other, the same on every engine. A number goes into any number that
holds it; a decimal or a `double` into a floating-point column takes the nearest number that column
has. A boolean is the number 0 or 1; `TINYINT(1)` and `BIT(n)` of MySQL take the integer they hold.
A date goes into a timestamp at midnight, and a date or a timestamp with no zone goes into a column
with a zone in UTC, whatever the machine. Into a text column a date is written `2024-03-01`, a time
of day `10:11:12.5`, a timestamp `2024-03-01 10:11:12.123456`, an instant the same followed by
`+00:00`, a boolean `True` or `False`. A null always passes, so a refusal waits for the first value.

A database decimal that declares no width, an Oracle `NUMBER` or a PostgreSQL `numeric`, reads as
`decimal(38,18)`: 20 integer digits and 18 decimals. A value past either bound is refused, never
rounded: cast it in the source query, to a float (approximate) or to text (exact). A decimal that
declares a width reads at it, a PostgreSQL `numeric(10,0)` or `numeric(10)` included, so a table
created from one has a `DECIMAL(10,0)`.

In a sample that holds a scalar beside an object, the column is a `struct` with a `_value` field,
and the scalar is that field's value: it is read, not refused.

### Schema modes

Before writing to a database target, dtpipe compares the source schema with the target's and acts
on the difference. Three flags describe four modes and an off switch.

| Flags | Regime | A column the target does not have | A type mismatch |
|:---|:---|:---|:---|
| *(none)* | **discard** | reported, then skipped — the run continues | reported, the run continues |
| `--strict-schema` | **freeze** | aborts the run | aborts the run |
| `--auto-migrate` | **evolve** | `ALTER TABLE ADD COLUMN`, then written | reported, the run continues |
| `--auto-migrate --strict-schema` | **evolve, with a net** | added, then the target is re-inspected | aborts, unless migrating resolved it |
| `--no-schema-validation` | **off** | the target is never inspected — neither question is asked | |

`--no-schema-validation` cannot be combined with either of the other two, since both need the
inspection it skips; the combination is refused.

**Two types that differ are no mismatch when the writer converts one into the other.** A column that
keeps every value of the source's type is compatible: a date into a text column, a table dtpipe
created. One that keeps only some of them is reported as `converted value by value`: a value the
column would not give back stops the run, naming the column. `--strict-schema` aborts on it before
the first row. A mismatch is a pair the writer has no conversion for, such as a UUID into an
integer.

A column the source lacks is reported. It is an incompatibility when it is `NOT NULL` and the
database does not fill it: a default, an identity and a generated column are filled.

A table that has none of the source's columns is refused, whatever the regime: nothing of a record
would be written.

Each run states the regime it validated under, in one line, whatever the outcome:

```
Schema mode: freeze (--strict-schema) - any incompatibility aborts the run.
```

**The regime applies only where the target is inspected.** A file or object target is replaced
wholesale, and `--strategy Recreate` drops and rebuilds the table from the source schema, so there
is nothing to compare and no mode line is printed. `Recreate` still looks at the table it replaces,
once, to warn when that table has columns the source lacks or a primary key the run does not
recreate. The key of the new table is the one `--key` names, never the old table's; indexes,
defaults and storage settings of the old table are not carried over.

### Writing over a local file

`csv:`, `jsonl:` and `parquet:` replace a file that holds data by a complete one only. The run
writes beside it, in a file of the same name followed by `.dtpipe-partial`, and gives it the name
when it ends: a run that fails or is cancelled leaves the file as it was, and a SQL query may read
the file its own run writes. The folder must be writable and have room for both files. A new file,
an empty one, a device and a pipe are written in place, so a run that fails leaves there what it
wrote.

### File globs

A local input whose **file name** carries `*` or `?` is read as one stream over every file it
matches, in ordinal path order:

```bash
dtpipe -i "daily/*.csv" -o events.parquet
dtpipe -i "exports/part-?.jsonl" -o "pg:Host=…" --table events
```

- **The schema is the first file's, types included.** A later file with different columns, or the
  same columns read as other types, stops the run and names it, rather than dropping, misaligning
  or reinterpreting them. For a text format, `--column-types` fixes the types of every file.
- **Every column is nullable**, whatever the files declare and even when only one matches: the first
  file cannot say what the next one holds. `--not-null "id"` declares a column never null again.
- **Matching nothing is an error**, not an empty read.
- **The wildcard stays in the file name.** A pattern spanning directories is not supported; object
  storage supports one (`s3://bucket/dt=*/part-*.parquet`, `az://container/dt=*/part-*.parquet`).
- Every file adapter gets this — CSV, JSONL, Parquet, XML — and the reader keeps its own options
  and its columnar path where it has one.

### Object storage (`s3://`, `azure://`)

Object-storage locations are first-class inputs and outputs. An S3 or Azure Blob location is read
and written by the same readers and writers as a local file of its extension, so its types,
refusals and options are those of the local adapters. Reads fetch byte ranges, with no temporary
download. Writes upload in parts and publish the object once, when the pipeline completes.

```bash
dtpipe -i s3://bucket/events/2026-08-*.parquet --s3-region eu-west-1 -o events.csv
dtpipe -i sales.csv -o azure://reports/sales.parquet --azure-connection-string "${{keyring://azure-conn}}"
dtpipe -i sales.parquet -o az://my-workspace/MyLakehouse.Lakehouse/Files/LandingZone/sales/part-0.parquet \
  --azure-endpoint https://onelake.blob.fabric.microsoft.com
```

| Provider | Schemes | Options |
|:---|:---|:---|
| `s3` | `s3://`, `s3a://` | `--s3-endpoint`, `--s3-region`, `--s3-access-key`, `--s3-secret-key`, `--s3-session-token`, `--s3-url-style` |
| `azure` | `azure://`, `az://`, `abfss://` | `--azure-connection-string`, `--azure-account-name`, `--azure-account-key`, `--azure-sas`, `--azure-endpoint` |

- **`abfss://`**: accepts `abfss://<filesystem>@<host>/<path>` on both read and write and
  replaces the `dfs` host label with `blob` to target the Blob service endpoint (for example
  `<account>.dfs.core.windows.net` → `<account>.blob.core.windows.net`). Hosts without a `dfs`
  label and combining `abfss://` with `--azure-endpoint` are refused.
- **Format** comes from the extension, through a closed map: `.parquet`, `.csv`, `.tsv`, `.json`,
  `.jsonl`, `.ndjson`. Anything else is an error naming the supported set — no content sniffing.
  `.json` is read as JSON Lines, one object per line: a file holding one array is not read.
  For a format outside that map, use `--duck-init` + `--query` with the matching DuckDB function.
  A location accepts the reader or writer options of its resolved format (for example
  `--csv-separator` or `--column-types` on `.csv`/`.tsv`, `--path` or `--max-sample` on
  `.jsonl`/`.json`, both on the CLI and under `provider-options` → `s3` / `s3-reader` /
  `s3-writer`, or `azure` / `azure-reader` / `azure-writer`). `.tsv` defaults to tab-separated
  values. A CSV column is text unless `--auto-column-types` or `--column-types` says otherwise,
  and Parquet refuses what the local Parquet writer refuses (all-null columns and durations).
- **Credentials** accept the usual value forms (`${{keyring://alias}}`, `${{ENV_VAR}}`, `@file`).
  Secrets are scoped per stage, so a read and a write in the same pipeline can use different
  credentials.
- **S3 credentials**: `--s3-access-key` and `--s3-secret-key`, with an optional
  `--s3-session-token`, are used as given, and one without the other is refused. Without them the
  AWS credential chain applies: `AWS_*` environment variables, shared config and credentials
  files, web identity, SSO, container and instance roles.
- **S3 addressing**: an `--s3-endpoint` without a scheme is reached over https, and selects
  path-style addressing unless `--s3-url-style vhost` says otherwise. Without `--s3-region`, the
  region is `AWS_REGION` or the shared config (when no endpoint is given), else `us-east-1`.
- **Azure credentials** resolve in order: `--azure-connection-string`, `--azure-sas`,
  `--azure-account-name` + `--azure-account-key`, then `DefaultAzureCredential` (using standard
  `AZURE_*` environment variables such as `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`,
  `AZURE_CLIENT_SECRET`, or managed identity). `--azure-connection-string` carries its own endpoints
  and overrides `--azure-endpoint`. `--azure-endpoint` applies in all other credential modes
  (Azurite, sovereign clouds, OneLake) on both read and write.
- **Writes replace the target key.** Object storage has no append or upsert, so `--strategy` is
  refused rather than ignored. The object is committed once when the pipeline completes: a run
  that fails or is cancelled before that leaves the existing object untouched. A failure during
  the commit itself can leave its outcome unknown.
- **S3 uploads**: a run that fails or is cancelled aborts its multipart upload. A process killed
  outright cannot, and a store that has stopped answering does not take the abort. The upload then
  stays, invisible and billed: give the bucket a lifecycle rule that removes incomplete uploads
  (`AbortIncompleteMultipartUpload`). One object holds at most 10,000 parts of 8 MiB, about 78 GiB.
- **An S3 store that stops answering** while its connections stay open: a request waits 5 minutes
  for its answer and is tried three times, so the run fails after 15 minutes. The bytes of an object
  being read get three tries of 100 seconds, so that read fails after 5 minutes. The abort of an
  upload gets 30 seconds, which is how long a run cancelled with Ctrl-C may still take.
- **Reads glob natively**: `s3://bucket/dt=*/part-*.parquet` and
  `az://container/dt=*/part-*.parquet` read every match in key order, and matching nothing is an
  error. The locations of a glob must share column names and types, as in
  [File globs](#file-globs), which also covers a local path. An object replaced while it is read
  fails the run. A folder named like `dt=2026-01-01` does not become a `dt` column.
- `https://`, `gs://` and other schemes are **not** claimed by any provider. Reach them through
  the DuckDB engine (`--duck-init "INSTALL httpfs; …"` + `read_parquet(…)` / `COPY … TO …`).
- Object-storage connection strings count as network access for the SQL safety policy: a job using
  one needs the `allowNetwork` argument of `execute-yaml-job` (see
  [MCP Guardrails](#mcp-guardrails-isqlsafetypolicy--iapprovalgate)).

---

## Execution & Statistics

| Flag | Syntax | Description |
|:---|:---|:---|
| `--limit` | `1000` | Read at most N rows from the source, then stop reading. Bounds the **read**, so a filter downstream yields fewer than N rather than topping the count back up |
| `--sampling-rate`, `--sample-rate` | `0.1` | Row inclusion probability (0.0–1.0) |
| `--sampling-seed`, `--sample-seed` | `12345` | Fixed seed for deterministic, reproducible sampling |
| `--batch-size` | `50000` | Rows per batch (default: 32,768) |
| `--max-batch-bytes` | `268435456` | Soft byte cap per read batch: a batch flushes when either `--batch-size` rows **or** this many bytes accumulate, whichever comes first. `0` (default) disables the byte cap. Bounds memory when rows carry large text/blob columns. Estimate is approximate — the row that crosses the bound is kept. Applies to the wire-decode readers (PostgreSQL `COPY`, and the ADO readers: MySQL, Oracle, SQL Server, SQLite) and the row→columnar bridge. |
| `--no-stats` | | Suppress progress bars and transfer statistics |
| `--metrics-path` | `metrics.json` | Write structured execution results to a JSON file. The file tells of one branch: a run whose several branches would each write one is refused before it starts, on the command line and with `--job`. In a job file, `metrics-path` on one branch alone measures that branch |
| `--log` | `pipeline.log` | Write log output to a file. The log belongs to the process, so a job file has no key for it |
| `--strict-bindings` | | Non-zero exit on the two binding faults that are otherwise tolerated: a flag nothing declares that consumes no value, wherever it stands on the line and beside `--job` too (one followed by a value is refused by the parser either way), and a job file's unrecognized `provider-options` or transformer `options` key (a warning otherwise). A flag that exists but is not an option of the branch's component is refused with or without it |
| `--dry-run` | `10` | Run the pipeline over N source rows with the writer neutralised — see [Sample Mode](#sample-mode-and-materialisation) |
| `--ignore-nulls` | | Skip transformations when the input cell is NULL |
| `--session` | `mission-7` | Name the session materialised artefacts belong to |
| `--checkpoint` | `stage1` | Materialise this branch's output in the session store |
| `--from-checkpoint` | `<key>` | Resume this branch from a stored checkpoint instead of its input |
| `--contract-save` | `orders.json` | Write the schema this branch produces to a contract file — see [Contracts](#the-schema-a-pipeline-produces-is-a-contract) |
| `--from-contract` | `orders.json` | Take this branch's source schema from a contract, with no rows — see [Contracts](#the-schema-a-pipeline-produces-is-a-contract) |
| `--schema-load` | `orders-source.json` | Declare the schema of this branch's source, whatever the source: the run is refused before its first row when the source gives another — see [Declaring the schema of a source](#declaring-the-schema-of-a-source) |
| `--schema-load-mode` | `same` | How far the source may differ from `--schema-load`: `compatible` (default) or `same` |

**Beside `--job`**, a command line gives no branch: `-i`, `-o`, `--from`, `--alias`, a transformer
or a provider option is refused, naming the flag, since the file holds the branches and the flag
would change nothing. The flags that apply to every branch of the loaded job are `--limit`,
`--batch-size`, `--max-batch-bytes`, `--sampling-rate`, `--sampling-seed`, `--prefix`, `--cursor`,
`--state`, `--metrics-path`, `--dry-run`, `--session`, `--bind-compression`,
`--bind-compression-level` and `--edges-only`; `--checkpoint`, `--from-checkpoint`,
`--contract-save`, `--from-contract`, `--schema-load` and `--schema-load-mode` are keys of the file,
not overrides. The flags of the whole command line (`--no-stats`, `--log`, `--strict-bindings`,
`--export-job`, `--cursor-from`, `--bind-input`, `--bind-output`, `--schema-refusal`) are given
beside it as anywhere.

---

## DAG Syntax

### Options

| Option | Description |
|:---|:---|
| `--alias NAME` | Name the current branch for downstream reference |
| `--from ALIAS[,ALIAS...]` | Streaming source(s). Fan-out uses a single alias; multi-stream processors use comma-separated aliases |
| `--ref ALIAS[,ALIAS...]` | Materialized reference source(s) — fully preloaded before query execution. Use for JOIN lookups |
| `--sql "QUERY"` | Inline SQL executed by the internal DuckDB engine (standard SQL, window functions, CTEs, JSON) |
| `--duck-init "SQL"` | SQL to run on the DuckDB SQL processor connection after open (e.g. `LOAD httpfs`). See [Value Resolution](#value-resolution) |
| `--merge` | UNION ALL of all `--from` sources. Requires at least 2 streaming sources that share one schema: same columns, names and types of value (a timestamp's unit or zone and a decimal's width aside); a source that differs is refused, naming the column, before any of its rows moves. Each batch keeps the type its branch sent |

> **`--ref` is read in full into memory** before the query runs; only the `--from` source streams.
> Filter a large lookup upstream first. A query may name a `--ref` as often as it needs (a
> self-join); it may read the `--from` source only once, and one that reads it twice is refused:
> read it once in a CTE and select from that.

> **A SQL step reads a column by the type of the first batch its branch sends.** A branch that sends
> a column in more than one type, such as a `--merge` of branches that send it in two units or two
> decimal widths, stops the run at the first batch of the other type, naming the column: cast it to
> one type in each branch.

> **A writer that types its columns types them by the first branch of a `--merge`.** A value of
> another branch that its column does not keep exactly (more decimals or integer digits, digits
> below its time unit) stops the run at that value, naming the column and both types; a value the
> column keeps is written. What stays depends on the target: SQLite keeps the rows already written,
> DuckDB none (a run there writes all or nothing), and a Parquet file is left incomplete and
> unreadable. Cast the column to one type in each branch.

> **An alias list is comma-separated; repeating a flag never adds to it.** Repetition has one
> meaning in this grammar — `-i` and `--from` open a new branch — so `--from a --from b`
> declares two branches, not one branch reading two sources. Write `--ref a,b`; `--ref a --ref b`
> is refused.

> **How many aliases `--from` accepts depends on the processor.** `--merge` takes several;
> `--sql` streams exactly one and materializes the rest through `--ref`, so `--from a,b --sql`
> is refused with the rewrite to apply.

> **A branch is readable only while it has no output of its own.** A branch publishes its stream to
> the other branches exactly when it declares no `output:`; one that writes to a target publishes
> nothing, and naming it in `from`/`ref` is refused at validation. So a table that must be both
> written *and* joined on takes two branches — one that produces it, one that writes it — plus the
> branch that joins. See [DAG pipelines](./docs/guides/dag.md).

> **A step reads a branch once, whatever the branches in between.** `--from s,s`, `--from s --ref s`
> and a step two of whose inputs both come from `s` are refused before anything is read, naming the
> step, `s` and the two inputs: one reading can wait for the other, and the run would never end.
> Open the source again in a branch of its own, or do both readings in one `--sql` step over `s`,
> through a CTE. Several branches may read `s`, as long as no step reads two of them. The
> coordinator refuses the plan of such a pipeline too, whatever nodes the two inputs run on.

#### Binding a fragment's boundary

| Option | Description |
|:---|:---|
| `--bind-input ALIAS=LOCATION[,ALIAS=LOCATION...]` | Wire a real location into a branch's `arrow:-` input |
| `--bind-output ALIAS=LOCATION[,ALIAS=LOCATION...]` | Wire a real location into a branch's `arrow:-` output |
| `--bind-compression none\|lz4\|zstd` | Compress the Arrow IPC stream of every `arrow:-` output |
| `--bind-compression-level N` | Level of that codec; needs `--bind-compression`. Default: the codec's own |
| `--edges-only` | Refuse every reader and writer that is not an `arrow:-` edge, and run `--sql` without external access |
| `--schema-refusal FILE` | When a source is refused for its `schema-load`, write how it differs to `FILE` |

A fragment keeps the boundary its text names — a branch whose input or output is exactly
`arrow:-` — and a single shell pipe wires a two-process chain without either flag. Beyond one
edge per direction (a fragment with two links, or two producers feeding a join), name where each
`arrow:-` actually is for this run:

```
dtpipe --job anonymiser.yaml --bind-input anonymiser=/run/42/in --bind-output anonymiser=/run/42/out
dtpipe --job join.yaml --bind-input orders=/run/42/orders,customers=/run/42/customers
```

Each value is a comma-separated `alias=location` list — a path, or `pipe://<name>` for a
named pipe (`arrow:` connects to it as a client only; something else, such as a distributed
pipeline node, must already be serving it) — never an adapter prefix: the boundary stays an Arrow
IPC stream. A location ending in `.arrow` or `.arrowfile` is refused, since the `arrow:` reader and
writer would read that extension as a request for file format instead. Binding a branch whose input
or output is not exactly `arrow:-`, an unknown alias, or the same `(branch, direction)` pair twice
are refused by name; combining either flag with `--export-job` is refused, since a binding names a
location specific to this run.

`--bind-compression` and `--bind-compression-level` apply to the outputs written `arrow:-`, whether
`--bind-output` binds them or they stay on stdout, and to no other output; a branch's own
`compression` option, when its text sets one, wins. A reader detects compression by itself, so
nothing is given on the reading side. The two flags never enter a job's text. An unknown codec or
a level that is not an integer is refused before the run starts. The `arrow` writer's `compression`
option takes the same three values and is refused at build time when it holds anything else.

`--schema-refusal` is for the program that starts the run. The error stays the same, and the file
says it as JSON: the `branch` and its `differences`, a `column` and a `detail` each, never a value.
No file is written when no source is refused.

`--edges-only` is what a pipeline node gives a runner's fragment, whose host the fragments of every
run share. The job's text may name `arrow:-` as an input or an output and nothing else; a location
bound by `--bind-input` or `--bind-output` must be `-`, `pipe://<name>` or a file of the working
directory named bare, which may also hold a branch's `contract-save`. A branch that sets
`checkpoint`, `from-checkpoint`, `from-contract`, `schema-load`, `metrics-path`, `cursor` or `state`
is refused too, each by its branch, before any row moves. Transformers and processors stay: `--sql`
reads the branches it names in `--from` and `--ref` and nothing else, with DuckDB's
`enable_external_access` off, its threads and memory taken from the process's limits (a container's,
not the host's), and its configuration locked, so a file, `ATTACH`, an extension or a `SET` is
refused, and `--duck-init` is refused outright. An `@file` value (a `--compute`, `--filter` or
`--expand` script read from a file) and a `${{cursor://<file>}}` are refused as well, and so is a
`${{NAME}}` that is not a value the launch gives: the step reads no file, no variable and no keyring
entry of its host. DuckDB spills to a dedicated temporary directory under the run directory (cleaned
up on exit), and its `memory_limit` is divided by the node's `MaxRuns` (`DTPIPE_MAX_RUNS`).

#### Implicit branch-split rules

Branches are separated while the arguments are read. A new branch starts at:

| Token | Splits when |
|:---|:---|
| `-i` / `--input` | an input was already seen in the current branch |
| `--from` | a `--from` or `--input` was already seen — the first `--from` in a fresh branch stays in the current branch |
| *positional SQL text* | a bare (non-flag) token starts a new branch that becomes the `--sql` processor branch |

Neither `--sql` nor boolean processor flags (e.g. `--merge`) trigger a split, and neither does
`--job`: it is given once per command line, `-j` being the same flag, and a second one is refused
with both files named. A job file holds as many branches as it declares.

#### A setting belongs to its branch

A flag applies to the branch it is written on and to no other: after the last `-o`, `--limit 1`
limits that branch, not the source it reads. Written before the first `-i`, the engine controls
`--limit`, `--batch-size`, `--max-batch-bytes`, `--sampling-rate`, `--sampling-seed` and `--prefix`
apply to every branch, and a later branch may give its own:

```bash
# Counts 100 rows and writes one
dtpipe -i generate:100 --alias a --from a --sql "SELECT count(*) AS c FROM a" -o out.csv --limit 1

# Reads two rows of each source
dtpipe --limit 2 -i generate:10 -o a.csv -i generate:10 -o b.csv
```

#### Duplicate flags are an error

A flag of the branch itself — the DAG flags (`--alias`, `--ref`, `-o`) and the engine controls
(`--limit`, `--batch-size`, `--cursor`, `--checkpoint`, …) — may appear **at most once per
branch**, whichever stage it is written in: `-o` opens the writer stage, not a new branch. Any
other non-repeatable flag may appear **at most once per stage** — stages being reader (before the
first transformer), pipeline (transformer scope) and writer (after `-o`) — so a flag both the
reader and the writer take binds each side. A repeated flag is a hard error that names both
values, not a silent last-wins:

```
# ERROR: --alias given twice in one branch: 'orders' and 'report'
dtpipe -i src.csv --alias orders -o out.csv --alias report

# ERROR: --sql provided twice in the same branch
dtpipe -i src.csv --alias s --from s --sql "SELECT * FROM s" --sql "SELECT count(*) FROM s" -o out.csv

# OK: a reader flag and a writer flag of the same name = two independent bindings
dtpipe -i in.csv --csv-separator ";" -o out.csv --csv-separator "|"
```

#### Boolean flags

An option that is **off** by default is a switch: write the flag alone to turn it on (`--no-stats`,
`--merge`). An option that is **on** by default takes a value, because the flag alone would change
nothing: `--csv-header false`, `--csv-has-header false`. The value is `true` or `false`, after a
space. `--csv-header=false` is refused, a value other than `true`/`false` is refused at the flag,
and so is a `true` or `false` written after a switch. The help marks the first kind `<true|false>`.

Global scalar flags (`--log`, `--metrics-path`, …) may appear only once per command line.
The SQL query of a branch must come from exactly one source: an explicit `--sql "<query>"`
**or** one positional query — combining both is an error.

Transformer options are the exception: consecutive flags of one transformer form one step, so
an option may repeat inside it (`--fake A --fake-seed-row --fake B --fake-seed-row`) as long as
every occurrence carries the same value. Different values are refused — see
[Data Transformations](#data-transformations).

`--sql` runs on DuckDB, with all its functions; `--duck-init` loads extensions (see
[DuckDB](#duckdb)).

### Canonical topologies

The shapes that work, with their patterns: [DAG pipelines](./docs/guides/dag.md#shapes-that-work).

---

## YAML Job File Schema

### Minimal example

```yaml
main:
  input: "pg:Host=localhost;Database=prod;Username=postgres"
  output: "output.parquet"
  provider-options:
    pg-reader:
      query: "SELECT * FROM users"
```

### Full structure

```yaml
branch-name:
  # I/O
  input: "..."
  output: "..."

  # Engine controls (all optional — defaults shown)
  batch-size: 50000
  limit: 0
  sampling-rate: 1.0
  sampling-seed: null
  dry-run-count: 0
  metrics-path: null
  prefix: null

  # DAG routing (optional)
  from: "upstream-alias"
  ref:
    - "ref-alias"

  # Transformer pipeline (optional)
  transformers:
    - type: fake
      mappings:
        name: name.fullName
        email: internet.email
      options:
        locale: fr
        seed: 12345
        seed-column: id
        skip-null: true
    - type: "null"
      mappings:
        phone: ~
    - type: compute
      mappings:
        FullName: "row.Name + ' ' + row.Surname"
    - type: filter
      mappings:
        "row.Active": ""
    - type: project
      mappings:
        id: ~
        name: ~
        email: ~

  # Provider-specific options (keyed by component name)
  provider-options:
    pg:                      # applies to pg reader
      query: "SELECT * FROM users"
    csv-writer:              # applies to csv writer only (suffix -writer or -reader)
      separator: ";"
      quote: "'"
```

### Transformer YAML reference

Each step is an entry of `transformers:` that names its `type` and what it does, under `mappings:`
or in its `options:`. One that lacks either is refused before the run: skipped, it would let out as
it came the value it was written to hide.

| Transformer | YAML key structure | Notes |
|:---|:---|:---|
| `fake` | `mappings: {col: dataset.method}` + `options: {locale, seed, seed-column, seed-row, skip-null}` | A mapped column that the incoming rows do not have is **created**; a value that is not a known faker path is **refused** |
| `null` | `mappings: {col: ~}` | Value is ignored; a column the incoming rows do not have is refused |
| `not-null` | `mappings: {col: ~}` | Value is ignored; a column the incoming rows do not have is refused |
| `overwrite` | `mappings: {col: value}` | A mapped column the incoming rows do not carry is **created** (string, appended); `skip-null` has nothing to skip on one; an empty value writes an empty text |
| `mask` | `mappings: {col: pattern}` | `#` keeps, any other char replaces, what is past the pattern stays in clear; an empty pattern covers the whole value; a column the incoming rows do not have is refused |
| `format` | `mappings: {col: "{A} {B}"}` | .NET composite format |
| `compute` | `mappings: {col: expression}` | JS expression per column |
| `filter` | `mappings: {expression: ~}` | JS boolean expression, carried by the key |
| `expand` | `mappings: {expression: ~}` | Carried by the key; must return an array of objects |
| `window` | `options: {count: N, script: "..."}` | Mapping values are taken as script lines when no `script` option is set |
| `project` | `options: {project: "a,b", drop: "c", rename: "Old:New"}` | One transformer covers all three; `--export-job` emits this shape; a column to keep or to drop the incoming rows do not have is refused |

An `options:` key is the **property name**, which is not always the command-line flag: the compute
output type is `--compute-types` on the command line and `compute-types` in YAML, but DuckDB's init
SQL is `--duck-init` and `init-sql`. A key that matches no property gets a warning that lists the
valid keys, and fails the run under `--strict-bindings`. `--export-job` is the authority on any
shape this table leaves open.

A key written twice in one mapping is refused, naming the key and the line of its first
occurrence: two `provider-options` blocks in a branch are one block to write.

### Environment variable and secret interpolation

Environment variables and secrets use the `${{...}}` syntax. See
[Value Resolution](#value-resolution) for the full compatibility matrix and CLI/YAML differences.

What stands between the braces is a variable name (letters, digits and underscores, not starting
with a digit) or a reference (`scheme://…`). Any other expression is refused, so a name the
environment holds under another spelling is never silently left as written.

---

## Provider-Specific Options

### DuckDB

DuckDB serves a dual role in dtpipe: it is both a standard read/write **provider** (`duck:`) and the
**internal SQL engine** powering `--sql` branches. The `--duck-init` flag applies to all three
integration points:

| Component | Flag | When it runs |
|:---|:---|:---|
| Reader (`duck:`) | `--duck-init` | After connection open, before query |
| Writer (`duck:`) | `--duck-init` | After connection open, before schema initialization |
| SQL processor (`--sql`) | `--duck-init` | After connection open and built-in `SET` statements, before Arrow stream registration |

> `--pre-exec` / `--post-exec` run SQL **on the target database after writes**; `--duck-init` runs
> **on the DuckDB connection before reads or queries**. They serve different purposes and can be
> combined.

In YAML job files, use the `provider-options` block keyed by component name:

```yaml
provider-options:
  duck:           # reader
    duck-init: "LOAD httpfs; SET s3_region='eu-west-1';"
  duck-writer:    # writer
    duck-init: "keyring://azure-init"
```

For a `--sql` branch, pass `--duck-init` alongside `--from` and `--sql` on the same branch:

```bash
dtpipe -i events.parquet --alias ev \
  --from ev \
  --duck-init "LOAD httpfs; SET s3_region='${{keyring://s3-region}}';" \
  --sql "SELECT * FROM ev JOIN read_parquet('s3://bucket/ref.parquet') r ON ev.id = r.id" \
  -o result.parquet
```

In a YAML job, the same branch nests both under `provider-options.sql` (not `provider-options.duck`
— that key belongs to the reader/writer):

```yaml
ev:
  input: "events.parquet"
enrich:
  from: "ev"
  provider-options:
    sql:
      query: "SELECT * FROM ev JOIN read_parquet('s3://bucket/ref.parquet') r ON ev.id = r.id"
      duck-init: "LOAD httpfs; SET s3_region='${{keyring://s3-region}}';"
  output: "result.parquet"
```

### Delta Lake

`delta:<directory>` reads and writes a Delta Lake table in a local directory or an Azure Blob
location (`az://`, `azure://`, `abfss://`): Parquet data files, and the commits of `_delta_log/`
that name them. A directory that holds a `_delta_log` is recognised without the prefix, by the
reader and the writer; an Azure location always needs it. An Azure location takes the `--azure-*`
credential options of the [Azure Blob](#object-storage-s3-azure) provider, and a `s3://` location
is refused: it is not supported yet. Delta Lake support is **experimental**: its options and
its behaviour may change between releases.

**Reading.** `-i delta:<directory>` reads the table's latest version; `--delta-version <n>` (YAML:
`version`) reads version `n`. A version the table never had, or whose commits its log retention
deleted, is refused, naming it; a version whose files a `VACUUM` deleted fails at the first missing
file. There is no reading by timestamp. The reader replays the log from the last checkpoint up to
that version (classic, multi-part, or V2 with its sidecar files), then reads the active files one
after the other, in the order they were written. It writes nothing under the table, and
`--dry-run N` reads `N` rows at most.

- A row a deletion vector deletes (inline, or in a file of the table) is not read. A deletion
  vector whose size, checksum or row count disagrees with the log stops the read.
- The table's schema decides each column's type, never a file: `timestamp` reads as an instant in
  UTC, `timestamp_ntz` as a wall clock, `decimal(p,s)` at its width, and a Spark INT96 as an
  instant. A column a file lacks reads as null; a column of a file the schema lacks is not read.
- A partition column takes its file's value, typed as its column, and null when empty. A
  `timestamp` partition value written without a time zone stops the read at its file.
- Column mapping by name gives each column its name in the table. Column mapping by id is refused.
- Refused before a row is read, naming it, at `--dry-run` as at the run: a feature a reader must
  honour that dtpipe does not (type widening, variant columns, a catalog-managed table, any feature
  the protocol does not name), a reader version above 3, and a struct or a map. Each refusal gives
  the way out, DuckDB's `delta` extension: `-i duck::memory: --duck-init
  "INSTALL delta; LOAD delta" --query "SELECT * FROM delta_scan('<directory>')"`; for Azure, see
  [Delta Lake](docs/connections/delta.md#a-table-dtpipe-refuses-to-read).

**Writing.** `-o delta:<directory>` writes Parquet data files, then one commit.

| `--strategy` | Into an existing table | Where there is none |
|:---|:---|:---|
| `Append` (default) | Adds the rows | Creates the table from the source's columns |
| `Truncate` | Removes every file, keeps the columns, adds the rows | Creates the table |
| `DeleteThenInsert` | The same version as a `Truncate` | Creates the table |
| `Recreate` | Removes every file and gives the table the source's columns, then adds the rows. The table keeps its identity, its properties and its history | Creates the table |
| `Upsert` | Replaces the rows whose `--key` matches a row of the source, every one of a key the table holds twice, and adds the others | Creates the table, unless the run has no row |
| `Ignore` | Adds the rows whose `--key` the table lacks; changes no row of the table | Creates the table, unless the run has no row |

Hooks (`--pre-exec` and the others) are refused.

**Upsert and Ignore.** `--key` names the columns, comma-separated, that the source and the table
both hold; a list column cannot be one. The source's keys are held in memory, up to 512 MB: a null
key, a key the source gives twice and a source past that bound stop the run, which commits nothing.
The run reads each file of the table whose statistics may hold a key of the source: a key of
numbers, dates or timestamps skips a file its bounds exclude, a key of text reads every file. An
`Upsert` rewrites each file that holds a replaced row without it, with statistics of its own,
removes it in the version that adds the rewrite and the source's rows, and commits a `MERGE`. An
`Ignore` never rewrites a file of the table. `--dry-run` sees the refusals of the table and the
key's columns; a null key, a repeated key and the memory bound are the run's alone.

**One version per run.** A run commits at its end, once: the next version of the log is created
only if no other writer created it first. A run that fails or is cancelled commits nothing, and
deletes the data files it wrote as best it can; one left behind is never read, since no commit
names it. A run with no row commits a version all the same, except an `Append`, an `Upsert` or an
`Ignore` into a table that exists: the first run creates version `0` with no file, and a `Truncate`
empties the table. An `Upsert` or an `Ignore` with no row creates no table, and an `Ignore` whose
every key the table holds commits nothing.

**Two runs at once.** An `Append` that another writer beat to its version reads the versions in
between and commits the next one, up to 10 times, unless one of them changed the table's columns or
protocol. Any other strategy and a run that creates the table fail instead, naming the version that
won, and commit nothing: an `Upsert` and an `Ignore` chose their rows from the version they read.

**A commit whose answer is lost.** When the store fails on the commit, or finds its version taken,
the run reads that version back. One that holds the run's own commit ends the run as a success. If
the run cannot tell whether its commit was made, it exits `1`, says that its rows may be in the
table or not, and leaves its files: look at the table's versions before you run it again.

**Into an existing table**, every strategy but `Recreate` writes every column of the table under
the same name and type. A column missing, added or of another type is refused, each one named: the
columns do not evolve, and a decimal of another width is refused rather than rounded. These
refusals, those of a table and of a key, and that of a timestamp without a time zone come before
anything is written, and `--dry-run` gives them in the same words.

| Column | Delta type |
|:---|:---|
| boolean | `boolean` |
| 8, 16, 32 and 64-bit integer | `byte`, `short`, `integer`, `long` |
| float, double | `float`, `double` |
| decimal of 38 digits or fewer | `decimal(p,s)` at the width it arrives with, `decimal(38,18)` when it declares none |
| text | `string` |
| binary | `binary` |
| date | `date` |
| timestamp with a time zone (an instant) | `timestamp`, stored in UTC |
| timestamp without a time zone (a wall clock) | as `--delta-wall-clock` says, below |
| list of a number, a boolean, a text or a binary | `array<…>` |

Refused, each with the cast that brings it to a type the table takes: an unsigned integer, a UUID, a
time of day, a duration, an interval, a struct, a map, and a list of anything else.

`--delta-wall-clock` (YAML: `wall-clock`) says how a timestamp without a time zone is stored. With
no option, a column the run creates is refused, naming it:

| Option | A column the run creates | An existing `timestamp_ntz` column | An existing `timestamp` column |
|:---|:---|:---|:---|
| none | Refused | Written as it is | Refused |
| `ntz` | `timestamp_ntz`, under reader version 3 and writer version 7 with the `timestampNtz` feature. Some readers do not read it | Written as it is | Refused: the column holds instants |
| `utc` | `timestamp`: the same digits, read as UTC. A reinterpretation: `09:00` is stored as `09:00 UTC`, whatever zone the source meant | Refused: the column holds wall clocks | Written as UTC |

An instant into an existing `timestamp_ntz` column is refused.

`--parquet-pages` (YAML: `pages`) says how the data files are encoded: `V1Plain`, the default,
writes version 1 pages with plain integers and booleans, which every reader takes; `V2` writes
version 2 pages, in files 25 to 30 % smaller at the same speed on the set measured, for a fleet
whose readers are all up to date. A dtpipe up to 1.26 refuses a V2 file, with an error, when it
holds a boolean, a timestamp, a date, a decimal of 18 digits or fewer, an 8-bit integer or a list. A
checkpoint is always version 1 with plain encodings, whatever the option.

**Names and features.** Without column mapping, a column name holds none of the characters
space `,` `;` `{` `}` `(` `)` `=`, tab and newline, and two names that differ only by case are
refused. A table is judged before anything is written: one that uses a feature dtpipe does not
honour in a write (column mapping, V2 checkpoints, CHECK constraints, generated or identity
columns, row tracking, among others) is refused, naming each, and so is one above reader version 3
or writer version 7.
`appendOnly` refuses a `Truncate`, a `DeleteThenInsert`, a `Recreate` and an `Upsert`, and a change
data feed refuses an `Upsert`, whose change data files dtpipe does not write. A file that carries a
deletion vector refuses an `Upsert` and an `Ignore`, which read the table's files without it. A
partitioned table refuses every strategy but `Recreate`, which makes it unpartitioned.

**Files.** Every timestamp is written as 64-bit microseconds, never INT96. A row group closes at one
million rows or about 8 MB of encoded data, and a file at about 512 MB. Each file's statistics
carry its row count, its null counts and the bounds of its numbers, dates and timestamps. A file
system without hard links creates a commit under its name, then writes it: a reader that comes
meanwhile may read part of it.

In YAML, `provider-options` → `delta` (or `delta-writer`) takes `strategy`, `key` and `wall-clock`;
`delta` (or `delta-reader`) takes `version` for a read. The credentials of an Azure location
(`account-name`, `sas-token` and the others) go in `azure` (or `azure-writer`, `azure-reader`), or
in the Delta block itself, which wins a key both carry. Between an `az://` reader and a Delta table
in Azure, a plain `azure` block belongs to neither side: suffix it.

A run that commits a version that is a multiple of the table's `delta.checkpointInterval` (10 when
unset) also writes the checkpoint of that version and `_delta_log/_last_checkpoint`. A checkpoint
that cannot be written is a warning, and the run exits `0`. An `OPTIMIZE` or a `VACUUM` by another
engine during a run: see [Delta Lake](docs/connections/delta.md#maintenance-by-another-engine).

### Apache Iceberg

`iceberg:<namespace>.<table>` reads and writes a table of an Iceberg catalog. The last part is the
table, what comes before it the namespace, of one or several levels. The prefix is always needed.
Iceberg support is **experimental**: its options and its behaviour may change between releases.

| Flag | YAML | Description |
|:---|:---|:---|
| `--iceberg-catalog` | `catalog` | Required. The `http(s)://` URI of an Iceberg REST catalog, or a local directory whose tables stand at `<namespace>/<table>`, the layout of a Hadoop catalog |
| `--iceberg-warehouse` | `warehouse` | The warehouse the REST catalog opens, by the name or the location the server knows it under |
| `--iceberg-credential` | `credential` | OAuth2 client credentials of the REST catalog, `<client-id>:<client-secret>` |
| `--iceberg-token` | `token` | A bearer token, instead of `--iceberg-credential` |
| `--iceberg-oauth-uri` | `oauth-uri` | Where the credential is exchanged for a token, when the catalog does not issue it itself. It wins over the server the catalog's configuration names |
| `--iceberg-oauth-scope` | `oauth-scope` | The scope the credential asks for; `catalog` by default |
| `--iceberg-snapshot` | `snapshot` | Reader only. Reads the table as this snapshot left it |

The options of the REST catalog are refused with a directory, and so is user information in its
URI. A credential stands for what it names: `${{NAME}}`, `${{keyring://alias}}`, `@file`.

The files of a table of a REST catalog are read and written in S3 or a compatible store (`s3://`),
or in Azure Data Lake Storage (`abfss://<container>@<account>.dfs.core.windows.net/…`). A table
stored elsewhere is refused. The keys of the store come from the first of these that gives any:

1. The options of the [S3 or Azure](#object-storage-s3-azure) provider: `--s3-access-key` and
   `--s3-secret-key`; or `--azure-connection-string`, `--azure-sas-token`, or `--azure-account-name`
   and `--azure-account-key`.
2. The catalog. dtpipe asks it for temporary keys
   (`X-Iceberg-Access-Delegation: vended-credentials`), S3 keys or an Azure SAS, and asks again
   before they end, for as long as the run lasts.
3. The AWS credential chain, or the default Azure one.

With S3 keys, a catalog also gives the endpoint, the region and the address style of the store;
`--s3-endpoint`, `--s3-region` and `--s3-url-style` win over what it says. With a SAS, it may give
the account's endpoint (`adls.connection-string.<account host>`, as a URL). Given an S3 access key,
or an Azure connection string, SAS token or account key, dtpipe asks the catalog for nothing and
reads none of this.

An S3-compatible store must support conditional writes (`If-None-Match: *`): the data files of a
table are created with that header. Each has a name of its own, and the REST catalog, not the store,
decides which commit stands.

For a table in Azure, `--azure-endpoint` is refused, since the location says the endpoint, and so is
a connection string for another account than the location's. A SAS or an account key you give, and
the default Azure credential, are sent to Azure's storage domains only (`core.windows.net` and
`storage.azure.net`, `core.usgovcloudapi.net`, `core.chinacloudapi.cn`, `fabric.microsoft.com`). A
location at any other host is refused unless `--azure-connection-string` gives its `BlobEndpoint`.
**Writing to Azure is not validated**: it is tested on the Azurite emulator only, and no engine has
read back a table written to a real storage account.

A run creates the namespace it lacks. When the catalog lets no client create one, the run fails and
names it: create it in the catalog first.

**Reading.** `-i iceberg:<namespace>.<table>` reads the table's current snapshot, or the one
`--iceberg-snapshot` names; a snapshot the table does not have is refused, naming the current one.
Tables of format versions 1, 2 and 3 are read, with data files in Parquet, Avro or ORC. A row that
a delete file or a deletion vector deletes is not read. Columns are matched by the field ids of the
schema: a column renamed, reordered, widened or added since a file was written reads as the schema
says. A `variant`, `geometry`, `geography` or `unknown` column is refused before a row is read, at
`--dry-run` as at the run.

**Writing.** `-o iceberg:<namespace>.<table>` writes Parquet data files, then one commit.

| `--strategy` | Into an existing table | Where there is none |
|:---|:---|:---|
| `Append` (default) | Adds the rows | Creates the table from the source's columns |
| `Truncate` | Removes every row, keeps the columns, adds the source's | Creates the table |
| `DeleteThenInsert` | The same snapshot as a `Truncate` | Creates the table |
| `Recreate` | Removes every row and gives the table the source's columns, without partition or sort order. The table keeps its identity, its properties and its history | Creates the table |
| `Upsert` | Replaces the rows whose `--key` matches a row of the source, every one of a key the table holds twice, and adds the others | Creates the table, unless the run has no row |
| `Ignore` | Adds the rows whose `--key` the table lacks; changes no row of the table | Creates the table, unless the run has no row |

A `Recreate` that brings the columns the table has, into a table without partition or sort order,
changes the rows alone, as `Truncate` does.

Hooks (`--pre-exec` and the others) are refused.

**One snapshot per run.** A run commits at its end, once. A run that fails or is cancelled before
that commits nothing and deletes the data files it wrote, and so does one whose commit the catalog
refuses. A missing namespace and a missing table are created when the first row arrives, or at the
end of a run with none, and stay when the run then fails. An `Append`, an `Upsert` or an `Ignore`
with no row commits nothing into a table that exists, and neither does an `Ignore` whose every key
the table holds.

**A commit without an answer.** A request to a REST catalog is given up after 30 seconds. When the
answer to the commit is lost or does not come, the run fails, says that its rows may be in the
table, and leaves its files. A run cancelled during its commit waits 5 seconds more for the answer,
then exits `130` with the same warning.

**A store that stops answering.** A request to S3 is given up after
[15 minutes](#object-storage-s3-azure), and so is each request of the clean-up that follows: one to
abort an upload in progress, one to delete each data file the run began, one after the other. A read
fails after 15 minutes, a write into one data file after 30 to 45, and each further file adds 15.
Ctrl-C ends a read at once. It ends the work of a write, not its clean-up: the run exits `130` after
15 minutes for each file, and 15 more when an upload was in progress. A second Ctrl-C changes
nothing. A `SIGTERM` (`kill <pid>`) ends the process at once, without the clean-up.

What such a run leaves is in no snapshot, so no reader sees it, and the run does not list it. The
bucket's lifecycle rule for incomplete uploads removes the upload. The data files already written
stay until an engine removes the table's orphan files, as Spark's `remove_orphan_files` does. Never
expire a table's objects by age: such a rule deletes the files its snapshots name.

**Two runs at once.** An `Append` that another writer beat tries again on the new snapshot, as often
as the table's `commit.retry.*` properties allow. It fails and commits nothing when that writer
changed the table's columns, or dropped the table and created it again: its files were written for
the columns it read. Any other strategy fails and commits nothing whatever the other writer did: it
chose the rows it removes, replaces or leaves out from the snapshot it read.

**Into an existing table**, every strategy but `Recreate` writes every column of the table under
the same name and type, in any order. A column missing, added or of another type is refused, each
one named: the columns do not evolve. The table's partitions, format version and write properties
are honoured, except `write.merge.mode`: an `Upsert` writes a changed file again. An encrypted table
is refused.

**Upsert and Ignore.** `--key` names columns the source and the table both hold; a nested column
cannot be one. The rows go to data files as they come, and only the source's keys are held in
memory, up to 512 MB: a null key, a key the source gives twice and more keys than that stop the run,
which commits nothing. The run then reads the key's columns of each file whose partition or bounds
may hold a key of the source: a key of whole numbers, dates, timestamps or text skips the others. An
`Upsert` writes each file that holds a replaced row again, without it. An `Ignore` writes its own
files again, before its commit, without the rows whose key the table holds.

| Column | Iceberg type |
|:---|:---|
| boolean | `boolean` |
| 8, 16 and 32-bit integer, unsigned 8 and 16-bit integer | `int` |
| 64-bit integer, unsigned 32-bit integer | `long` |
| float, double | `float`, `double` |
| decimal of 38 digits or fewer | `decimal(p,s)` at the width it arrives with, `decimal(38,18)` when it declares none |
| text | `string` |
| binary, binary of a fixed size | `binary`, `fixed(n)` |
| UUID | `uuid` |
| date | `date` |
| time of day | `time`, in microseconds |
| timestamp with a time zone (an instant) | `timestamptz`, stored in UTC |
| timestamp without a time zone (a wall clock) | `timestamp` |
| list, struct, map | `list`, `struct`, `map` of the types above |

Refused, each with the cast that brings it to a type the table takes: an unsigned 64-bit integer, a
duration, an interval. Two names that differ only by case are refused too.

**Files.** A row group closes at about 8 MB of encoded data unless the table's
`write.parquet.row-group-size-bytes` says otherwise, and a file at its
`write.target-file-size-bytes`, 512 MB by default. Spark with Iceberg before 1.11 reads the text
and binary columns of these files only without vectorized reads: a table a run creates has
`read.parquet.vectorization.enabled` set to `false`, and a run into another table that lacks it
warns. Spark reads no table that has a `time` column.

In YAML, `provider-options` → `iceberg` (or `iceberg-writer`) also takes `strategy` and `key`. The
options of the store go in `s3` or `azure` (or `s3-writer`, `azure-reader` and the like), or in the
Iceberg block itself, which wins a key both carry; an `endpoint` there is S3's. Between an `s3://`
reader and an Iceberg table, or the reverse, a plain `s3` block belongs to neither side: suffix it.

### MySQL

The `mysql:` prefix is **required**, as for every database: `Server=host;Database=db` is also a
valid SQL Server connection string.

```bash
dtpipe -i "pg:Host=localhost;Database=prod;Username=postgres;Password=pass" \
       --query "SELECT * FROM orders" \
       -o "mysql:Server=localhost;Port=3306;Database=analytics;User ID=root;Password=pass" \
       --table orders --strategy Upsert --key order_id
```

#### Insert modes

| `--insert-mode` | Mechanism | Requirement |
|:---|:---|:---|
| `Bulk` (default) | `MySqlBulkCopy` | `local_infile=ON` on the server |
| `Standard` | Batched multi-row `INSERT` | none |

`MySqlBulkCopy` is built on `LOAD DATA LOCAL INFILE`, which needs two independent switches: the
client flag (dtpipe sets it for you) **and** the server's `local_infile`, which is **OFF by
default since MySQL 8** and requires `SUPER` to change. dtpipe probes `@@GLOBAL.local_infile`
once per run; when it is off, it warns and falls back to batched `INSERT` rather than failing
mid-stream. To enable the fast path:

```sql
SET GLOBAL local_infile = 1;   -- or local_infile=ON in my.cnf, to survive a restart
```

#### Upsert and the unique-index requirement

`--strategy Upsert` and `--strategy Ignore` generate `INSERT … ON DUPLICATE KEY UPDATE`. MySQL
fires that clause on **the table's own PRIMARY KEY or UNIQUE indexes** — there is no way to name
a conflict target as `ON CONFLICT (…)` does in PostgreSQL. Two consequences worth knowing:

* **No matching index, no upsert.** If no unique index covers exactly the key columns, the clause
  degenerates into a plain `INSERT` and duplicates accumulate silently. dtpipe checks for such an
  index and, when it is missing, warns and falls back to an explicit `DELETE`+`INSERT` that
  produces the correct result more slowly. Add the index to get the fast path.
* **Other unique indexes also fire.** A row conflicting on an unrelated `UNIQUE` column is updated
  too. That is MySQL's semantics, not dtpipe's; it has no equivalent in the other providers.

`--key` may be omitted: the writer reads the target's primary key from `information_schema` and
uses it. Pass `--key` explicitly when the target has several unique indexes and you need a
specific one, or when the table does not exist yet and dtpipe must generate the `PRIMARY KEY`.

#### Type mapping notes

| Source CLR type | MySQL type | Note |
|:---|:---|:---|
| `Guid` | `CHAR(36)` | MySQL has no UUID type; `CHAR(36)` is what round-trips back to `Guid` |
| `bool` | `TINYINT(1)` | a bare `TINYINT` would come back as a number |
| `decimal` | `DECIMAL(p,s)` as the source declares it, else `DECIMAL(38,18)` | MySQL's ceiling is `DECIMAL(65,30)` |
| `DateTime` | `DATETIME(6)` | |
| `DateTimeOffset` | `DATETIME(6)` | **the zone offset is not preserved** — MySQL has no offset-carrying type |
| `string` | `LONGTEXT`, or `VARCHAR(255)` when part of the key | `LONGTEXT` cannot be indexed without a prefix length |

## Incremental Loading

DtPipe supports cursor-driven incremental loading to transfer only new or updated records since the
last successful run.

### Overview

Incremental loading uses two key mechanisms:
1. **State Persistence**: The CLI tracks the maximum value observed in a designated cursor column
   and writes it to a JSON state file after a successful execution.
2. **Query Interpolation**: The SQL query uses the `${{cursor://path|default}}` resolver to filter
   for records greater than (or equal to) the last saved value.

`path` is the file `--state` names, and `default` is where the run starts while that file keeps no
value: `0`, or `1970-01-01T00:00:00.000`. A token with no `|default` stops such a run with exit code
`1`, naming the file, since an empty text in its place selects no row, and a run that reads no row
saves no value. To start from an empty text all the same, write the `|` with nothing after it.

### CLI Flags

- `--cursor COLUMN` — Specifies the column to observe for tracking the maximum value (e.g.
  `updated_at` or `id`), as the steps leave it: the one spelled so, else the one that differs by
  case alone. A name no column has, or that several have (two columns `id`, or `Id` over `id` and
  `ID`), stops the run, and a `--dry-run`, before the target is touched.
- `--state PATH` — Specifies the path to the state file where the cursor metadata will be saved.
- `--cursor-from VALUE` — Global override to temporarily force a starting cursor value for the
  current run, ignoring the state file.

In a distributed pipeline the coordinator keeps the cursor instead of a state file:
[Incremental loading in a distributed pipeline](#incremental-loading-in-a-distributed-pipeline).

### State File Format

The state file is stored as a simple, human-readable JSON file:
```json
{
  "version": 1,
  "cursor": {
    "column": "updated_at",
    "value": "2026-06-15T23:59:59.654321",
    "type": "datetime"
  },
  "last_run": {
    "started_at": "2026-06-16T02:00:00Z",
    "completed_at": "2026-06-16T02:03:42Z",
    "rows_transferred": 1234,
    "status": "success"
  },
  "parameters": { "region": "EU" }
}
```

`parameters` holds the values the cursor was kept with, for the
[parameters](#parameters-of-a-branch) declared by the branch that keeps the file and by the branches
linked to it, by `from`, `ref` or a `${{cursor://…}}` that reads the file, and with no `cursor` key.
It is absent when there are none.

A parameter declared `cursor: per-value` keys the cursor instead: the file keeps one entry per
combination of those values, a default counting as a value. The entry written last is the top of the
file, with a `key` that names its values; `entries` lists the others, each with its own `key`,
`cursor` and `last_run`, and with `parameters` when it has some:

```json
{
  "version": 1,
  "key": { "region": "US" },
  "cursor": { "column": "id", "value": "4", "type": "integer" },
  "last_run": { "started_at": "2026-06-16T02:00:00Z", "completed_at": "2026-06-16T02:00:01Z",
                "rows_transferred": 2, "status": "success" },
  "entries": [
    {
      "key": { "region": "EU" },
      "cursor": { "column": "id", "value": "5", "type": "integer" },
      "last_run": { "started_at": "2026-06-16T01:00:00Z", "completed_at": "2026-06-16T01:00:02Z",
                    "rows_transferred": 3, "status": "success" }
    }
  ]
}
```

A file with no `key` at its top and no `entries` is the entry of the empty key, the form a cursor
that no parameter keys is written in. A value declared `cursor: shared` is neither kept nor
compared.

A run reads the entry of its own key, writes it at the top and keeps the others. A key with no entry
starts from the token's default. Two cases stop the run before it reads or writes, with exit code 1;
each message gives the way out, `--cursor-from VALUE` to start from a value, or deleting the file:

```text
The cursor of 'state.json' for region=EU was kept with since=2026-01-01, and this run takes since=2026-02-01: give --cursor-from VALUE to start from a value, or delete the file to start from the default.
The cursor of 'state.json' has no entry of the empty key, the key of this run, and keeps one for region=US, kept when region keyed it where no parameter keys this run: give --cursor-from VALUE to start from a value, or delete the file to start from the default.
```

The first is an entry kept with other values than the run takes for the parameters with no `cursor`
key, a name added or removed included (`for region=EU` is left out when the key is empty). The
second is a key with no entry beside an entry keyed by other names, a `per-value` marker added or
removed since. `--cursor-from` judges nothing and writes only the entry of its run. Two processes
that write one file at once lose an entry: nothing locks it.

### DAG Validation

To prevent concurrent writes or corrupted cursor states, DtPipe enforces that **no two writers may
share the same state file**. If the DAG validator detects duplicate state files across branches,
pipeline execution will fail immediately.

---

## Sample Mode and Materialisation

### `--dry-run N` runs the pipeline

`--dry-run N` runs the real pipeline over the first N **source** rows with the writer neutralised:
same reader, same steps. A step that expands or aggregates shows a
different row count from its neighbour (`10 → 3 rows`). A column type the writer refuses fails the
preview with the same message as the run, and so does a value a column of an existing database table
would not keep; what only writing finds (a constraint, a value too wide, a row past N) is not seen.

```bash
dtpipe -i pg:"Host=db;Database=app" --query "SELECT * FROM orders" \
       --window-key customer_id --window-script "…" \
       -o parquet:out.parquet --dry-run 10
```

| | During a sample run |
|:---|:---|
| The writer | Never initialised, written to or completed: no file is created, no table created or migrated. The target is inspected for the compatibility report |
| Hooks | None of `--pre-exec`, `--post-exec`, `--on-error-exec`, `--finally-exec` runs, so a target `--pre-exec` would create or alter is judged as it stands |
| Column types | Asked of the writer as the run asks; a refusal names every column and the cast that fixes it |
| Cursor, metrics | Not advanced, not written |
| The source | A query or an init script carrying `DELETE`, `UPDATE`, `DROP`, `TRUNCATE`, `ALTER`, `INSERT` or `ATTACH` is refused, a SQL step's own included. An `@file`, `${{NAME}}` or `keyring://` value is read to be judged by what it holds, just before the source would read it. The PostgreSQL and SQLite readers also open their session read-only, in a run as in a sample; for every other source the verb scan is the only guarantee |

The run reports the verb scan, which cannot prove a query read-only (`SELECT my_function()` passes
it).

### Materialising a point in the pipeline

| Flag | |
|:---|:---|
| `--checkpoint <name>` | Store this branch's output, after its last step, in the session store |
| `--from-checkpoint <key>` | Read a stored checkpoint in place of the branch's source |

```bash
dtpipe -i oracle:"…" --query "SELECT * FROM big_table" --mask email --checkpoint stage1 -o null:
dtpipe --from-checkpoint <key> --compute "total=price*qty" -o csv:out.csv
```

- The key is a hash of what produces the rows: the source and its connection (credentials
  stripped), the query, every step and its configuration in order, a processor's options, the row
  limit, the sampling parameters, the definition of a branch it reads, and the content of a file a
  step reads with `@file`. The alias, the checkpoint name and the writer's options are not part of
  it. A sample never shares a key with the full run.
- A checkpoint holds the Arrow batches the writer receives, ahead of the rows a writer of rows
  takes from them.
- A checkpoint is a snapshot: nothing detects that its source changed.

### The schema a pipeline produces is a contract

`--contract-save <path>` writes the schema a branch delivers to its writer, after every step, with
a hash. A sample run and a real run produce the same contract.

```bash
dtpipe -i pg:"Host=db;Database=app" --query "SELECT id, email, total FROM orders" \
       --mask email -o parquet:orders.parquet \
       --dry-run 100 --contract-save contracts/orders.json
```

| Field | Meaning |
|:---|:---|
| `hash` | SHA-256 of the canonical schema. An unchanged pipeline keeps it |
| `schemaSource` | `batch` when taken from real rows; `columns` when the run produced none: the schema the branch announced, which is the one its rows would give. A column a step may write a null into (`--null`, `--compute`, `--expand`, `--window-script`, `--format-skip-null`) is nullable in both, until [`--not-null`](#data-transformations) says otherwise |
| `enforcement` | What a sample run could guarantee about not writing to its source; empty for a real run |
| `producer`, `branchAlias` | The build that captured it, and the branch it describes |

Commit the file next to the pipeline, not under `.dtpipe/`. Each branch needs its own path; two
branches naming one file are refused. A contract fixes columns and types only, not the rules a
receiving application enforces in its own code.

#### Checking a consumer against a contract

```bash
dtpipe contract check --job consumer.yaml --contract contracts/orders.json
```

A sample run whose source is the contract's schema and no rows. Exit `0` when the consumer's target
accepts it, `1` when it does not or when the consumer cannot start (a projected column the contract
lacks). A column converted value by value is accepted and shown, since only a value decides. A
target the consumer overwrites is judged as one that does not exist yet. `--branch
<alias>` names the branch the contract feeds when the job has several sources; `dtpipe contract
show <path>` prints a contract. A step that fails only on a value is not caught.

#### Comparing two versions of a contract

```bash
dtpipe contract diff contracts/orders.json contracts/orders.new.json
dtpipe contract diff --json old.json new.json     # for a CI step
```

Exit `0` when the new contract still satisfies a consumer the old one satisfied, `1` when not.

| Change | Verdict |
|:---|:---|
| Column added | compatible |
| Column removed, or renamed | **breaks** |
| Number widened (`int32` → `int64`) | compatible |
| Number narrowed, or family changed | **breaks** |
| Decimal precision or scale reduced | **breaks** |
| `nullable: false` → `true` | **breaks** |
| `nullable: true` → `false` | compatible |
| A timestamp's time zone changed or dropped | **breaks** |
| Extension metadata dropped (`arrow.uuid` → raw binary) | **breaks** |
| Column order | indifferent |
| A field inside a `struct`, a list or a map | by the rules above, at any depth |
| The type of a column whose type comes from the rows, and one side had none | indifferent |

A nested field is named by its path: `address.city` for a field of a `struct`, `tags[]` for the
element of a list, `labels[key]` and `labels[value]` for a map, `orders[].amount` when they nest.
The name a file gives a list's element is not compared.

Some sources only learn a column's type from their rows: a CSV read with `--auto-column-types`, an
expression or a `DECIMAL`, `BOOLEAN` or `DATE` column in SQLite. With no row, the contract marks the
column `DtPipe:unseen-type`, and it is compared by its name and its nullability alone.

A decimal with no declared width is written as `decimal128:38:18` with the field metadata
`Apache.Arrow.Serialization:decimal-width = undeclared`.

#### Declaring the schema of a source

`--schema-load <file>` (`schema-load` in a job file) says what a branch expects of its source,
before any step. Capture it with a command that has no step, then name it on the run:

```bash
dtpipe -i pg:"Host=db;Database=app" --query "SELECT id, email, total FROM orders" \
       -o null: --dry-run 100 --contract-save contracts/orders-source.json

dtpipe -i pg:"Host=db;Database=app" --query "SELECT id, email, total FROM orders" \
       --schema-load contracts/orders-source.json --mask email -o parquet:orders.parquet
```

When the source gives another schema, the run and a `--dry-run` alike exit `1` before the first row
and before the target is touched, naming each column. A value is never converted to fit.

| `--schema-load-mode` | Accepts |
|:---|:---|
| `compatible` (default) | The changes the table above calls compatible |
| `same` | No change, the order of the columns aside |

The file is a contract. A `.dtschema` file is read as well, by its path or by its name under
`.dtpipe/schemas/`.

- **CSV, JSONL and XML are read under the schema**, which replaces inference: each column takes its
  declared type, and a missing value in one declared `nullable: false` stops the run, naming the
  record. A type no text is read in (a binary, a 16-bit integer) is refused.
- **JSONL and XML** give a null for a key the record lacks, so a column missing from the whole file
  is refused only when it is declared `nullable: false`. A key, an element, an attribute or a text
  (`_value`) the schema does not name stops the run, naming it. One that differs from a column's
  name by case alone is that column, unless the schema declares both. A field inside a `struct` or a
  list is not held to `nullable: false`: a schema that declares one so is refused.
- `--column-types` and `--auto-column-types` give the types again and are refused beside it.
- It goes on the branch that reads the source: a branch fed by `--from` or `--from-checkpoint`
  refuses it. `dtpipe contract check` holds the contract to it, as a run does the source.

### Sessions

| A checkpoint belongs to | |
|:---|:---|
| `--session <name>` | An explicit session |
| `DTPIPE_SESSION` | The session of the shell |
| the nearest `.dtpipe/` above the working directory | As git finds `.git` |
| a new `.dtpipe/` | Created only when something is materialised |
| user state | When the working directory cannot be written |

`.dtpipe/` ignores itself in git. Sessions expire after 7 days (`DTPIPE_SESSION_TTL_DAYS`) and are
purged the next time the store is used.

```bash
dtpipe session list              # sessions, checkpoint counts, size, time left
dtpipe session show <name>       # the checkpoints in one session
dtpipe session purge [<name>]    # remove one, or every expired one
```

### Encryption

Checkpoints are always encrypted (AES-GCM). The key is kept apart, in user state, mode `0600`:
`DTPIPE_STATE_HOME`, else `$XDG_STATE_HOME/dtpipe` on Linux, `~/Library/Application Support/dtpipe`
on macOS, `%LOCALAPPDATA%\dtpipe` on Windows. If that folder cannot be written, materialising is
refused. A purge destroys the key before the files.

`--sampling-seed` gives the same sample only for the same query and the same row order; without an
`ORDER BY`, the order is not guaranteed.

---

## Shell Completion

```bash
dtpipe completion --install   # installs for bash, zsh, or PowerShell
```

Restart your terminal (or `source ~/.zshrc`) to activate. Completion suggests providers
(`pg:`, `csv:`…) strategies (`Append`, `Upsert`…), and flag names based on cursor position.

---

## Studio (`dtpipe studio`)

`dtpipe studio [folder]` opens a local page over the YAML jobs of a folder (default: the current
directory). Each job shows as steps, from its sources to its outputs, which you edit as steps or as
YAML and preview on the real engine without writing a target.

```bash
dtpipe studio ./jobs              # prints the address to open, then serves until stopped
dtpipe studio ./jobs --port 8765  # a fixed port instead of any free one
dtpipe studio ./jobs --coordinator https://coordinator.example  # signed in to a coordinator
dtpipe studio ./jobs --llm-provider ollama --llm-model qwen2.5-coder:7b  # with the agent's panel
```

| Option | Description |
|---|---|
| `--port` | Port on 127.0.0.1. Default: any free port |
| `--coordinator` | A distributed pipeline's coordinator, by its address: its bricks and its library. Default: the coordinator remembered on this machine, else none |
| `--key` | Sign in to the coordinator with a key it made for you, as a reference (`${{NAME}}`, `keyring://alias`, `@file`), never the key itself. Default: through the browser |
| `--llm-provider` | Connects the agent to `ollama` or `openai` for this session. Default: the model remembered on this machine, else no agent |
| `--llm-url` | The provider's address. Default: `http://localhost:11434` for ollama, `https://api.openai.com` for openai |
| `--llm-model` | The model the agent starts with; the page may pick another the provider lists. Default: none |
| `--llm-key` | The provider's API key, as a reference (`${{NAME}}`, `keyring://alias`, `@file`), never the key itself. Default: none, which a server that does not authenticate needs |
| `--llm-timeout` | Seconds with no token before a model call fails. Default: 300 |
| `--agent-trace` | Records the agent's session as JSON lines; a directory gets a timestamped file. Default: `$DTPIPE_AGENT_TRACE`, else none |

CLI flags take precedence over remembered connections without writing to disk. When **Remember on
this machine** is ticked, non-secret connection details are saved to `studio.json` in the user
state folder (`DTPIPE_STATE_HOME`, else macOS `~/Library/Application Support/dtpipe`, Windows
`%LOCALAPPDATA%\dtpipe`, Linux `$XDG_STATE_HOME/dtpipe` or `~/.local/state/dtpipe`), and keys go to
the system keyring scoped by server address (`dtpipe secret list` does not show them).

| Remembered item | Stored | Forget / clear |
|:---|:---|:---|
| **Models** | Provider, URL, model, delay, context size (keyring key per URL) | **Disconnect**, then delete with `×` in **Recent models** |
| **Coordinators** | Origin and sign-in mode (keyring key per origin) | **Disconnect**, then delete with `×` in **Recent coordinators** |
| **Folders** | Full path of folders opened from the header | Delete with `×` in **Recent folders** (active folder excluded) |

Changing the workspace folder reloads jobs, variables, and publication links, starts a new agent
conversation, and resolves relative paths in the new folder. Folder switching is refused while a
run, preview, or agent turn is active or the open job has unsaved changes.

| Action | What it does |
|:---|:---|
| **▶ Preview** | Runs the job as `--dry-run` does, over the rows you ask for (up to 100 000 per source; a step shows up to 1 000). Each step then shows its rows, columns and types, and a badge with its state |
| **Save** / **Save as…** | Writes the job composed from the steps (**Save as…** creates a copy under a new path). A job written by hand loses its inner comments and key order, and the page says so. Refuses a file changed on disk since it was opened, never creates a folder, and never overwrites another file |
| **Workspace** (`+ New ▾`, file `⋯`) | Lists the folder's jobs grouped by subfolder with live search, sync badges, **Rename…**, and **Delete…**. **+ New ▾** starts a **Blank job…**, converts a multi-line command line (**From CLI command…**, as `--export-job`, refusing `--bind-input`/`--bind-output`), or imports an external file (**Import YAML file…**) |
| **Variables** | Lists every `${{…}}` the job reads. For a preview, give each a keyring alias or a value; a preview with an unresolved variable is refused. A parameter takes a value (a choice, for an `enum`), never a keyring alias, and left empty takes its default |
| **Run for real…** | Opens a dialog that lists what the saved job writes; untick an output to leave it out (the job runs without it and what only it needs). **Write N outputs** runs the job for real, as `dtpipe --job`, and writes only the outputs ticked. **Stop** ends it with code 130 |
| **Review before writing** | An option of **Run for real…**: the run stops before every writing branch it was asked to write and holds the rows; **Write** on an output step opens the same dialog for the held outputs, ticks that one and writes what you confirm, and the others stay held; **Abandon** forgets every row still held (what was already written stays written). A run stopped or failed before every output held its rows can only be abandoned |
| **▶** on a step | Runs the job up to that step |
| **📌** on a step | Keeps the step's rows as a checkpoint, so later runs start from there. **Forget pins** clears them all |

Editing a step clears the preview and the checkpoints of every step that depends on it. A preview
through pins is not exactly the job's run: every cut passes through Arrow and batches differ.

The studio keeps its own files under `.dtpipe/studio/` in the folder: the steps' layout
(`<job>-layout.json`), the page's state, the job open included (`view.json`), the launch values
(`<job>-launch.json`, aliases and typed values, never a keyring value), and the pins
(`<job>-debug.json`). Checkpoints live in the session `.dtpipe/sessions/studio-debug/`.

### The agent

Once a model is connected (`--llm-provider`, or from the page), the panel on the right talks to a
model that uses dtpipe's tools: it inspects sources, validates and previews jobs (`dry-run`), reads
the jobs of the folder, and the job it gives lands on the open job's steps, unsaved, or opens as a
new job when none is open. Guide: [The agent](./docs/guides/agent.md).

- **A save waits for you.** The agent's `save-job` shows a card (the text the studio composed) and
  writes nothing until you answer; a file changed since the card refuses the answer. A job that
  `validate-yaml-job` refuses never reaches a card: the model gets the refusal and corrects it. A
  turn that checked a job without a dry-run ends with a notice saying the job is not yet known to
  run. **No tool writes an output**: to run a job for real, save it and use **Run for real…**, which
  shows what each branch writes and asks first. A job with a brick runs for real from the page; the
  agent's `validate-yaml-job` and `dry-run` take it as the page's preview does, once you are signed
  in to the coordinator (a source brick's rows come from its node, a sink brick's go to a throwaway
  file), and refuse it, naming the brick, while you are not.
- **The agent reads the coordinator, never writes to it.** While you are signed in, it reads the
  catalog, a brick's first rows, the library and what the coordinator's nodes would do with the
  edges of a job, through `list-bricks`, `preview-brick`, `list-library`, `read-library-job` and
  `check-edges` (see [Exposed MCP Tools](#exposed-mcp-tools)). They are always offered; with no
  coordinator connected, or nobody signed in, each refuses and says so. The agent never signs in,
  sees no token, and publishes nothing: **Publish** stays the page's. A library job that holds a
  credential value waits behind the card `read-job` shows.
- **A turn has no step limit**: it ends with the model's answer or with **Stop**. The panel shows
  its turn, its step and the prompt the model last read, against the window on Ollama. Its left
  edge resizes it, as the other panes' do.
- **The open job always goes to the model** with the message, as the studio composes it, and what
  the agent gives lands on its steps, unsaved; a change of yours since it last read them is kept. A
  job that holds a credential value (`Password=…`) is held behind a card that names where, never the
  value, and asks whether to send it or stop the turn; `read-job` asks the same. The check is
  best-effort: a credential under an unknown key passes, and a query that compares a column named
  like one is flagged.
  `${{NAME}}` and `keyring://` references pass.
- **What the tools read goes to the model's address**, schemas and rows included. The panel shows
  the provider and the address, read only, and warns when the address is not this machine. The key
  never reaches the page or the trace.
- `execute-yaml-job` is never offered to the agent; a call to a tool it was not offered is refused.
  A turn and a run of yours refuse each other; a preview of yours and the agent's `dry-run` take
  turns.

### With a coordinator

The studio talks to one coordinator, named with `--coordinator` or connected from the page. **Sign
in** goes through the coordinator's identity provider; with a key (`--key`, or the dialog's key),
the studio exchanges the key instead. Tokens stay in the studio's memory. Changing the coordinator
is refused while a publication, a run or a preview is in progress. The coordinator's administrator
must list you, and `Coordinator:Studio:ClientId` names the studio's client.

| Action | What it does |
|:---|:---|
| Palette | Offers the bricks of the coordinator's nodes, searchable (title, id, node, parameter name, enum value) and filterable (with parameters, with a cursor, sources, sinks), folded by group then node (by node alone when the coordinator sends no group), an offline node greyed out, with each node's dtpipe version. A brick shows sliders and the number of parameters it declares, and one bookmark with its role when its node announced a cursor; a dashed bookmark with `?` is a node that does not say |
| Brick card and inspector | A brick's card shows one `name=value` chip per parameter: the value chosen in **Variables**, else the node's default in italics, else `name=unset`. The inspector lists the parameters as announced and the cursor (role, column or token); values are chosen in **Variables** only |
| **Publish** | Sends the saved job to the library through a modal dialog under an id you choose, after runner and edge pre-checks. A job that holds a credential as a value is refused, naming where. Replaces only the version you last read; on conflict (412), shows a diff to pull first or overwrite. A deployed pipeline keeps running its armed version until deployed again |
| **Library** panel | Separate left-bar panel listing the coordinator's pipelines with **Preview** (read-only), **Pull…** (with target path and collision options), **Open local**, and **Pull update…** (with line diff) |

A preview with bricks reads at most 100 rows of each source brick through the coordinator; a sink
brick receives nothing, its rows going to a throwaway file under `.dtpipe/studio/samples/`. A run
with a source brick is refused unless every output is a sink brick. **Run for real…** also writes a
sink brick to a throwaway file, never to its node. A brick's variables belong to its node and do
not appear in the Variables tab. Its parameters do: its node reads the brick with the value chosen
there, for the card's preview, a sample and a trial run, and refuses by name a value its declaration
does not admit. The check of a save reads the brick with its defaults.

The page listens on 127.0.0.1 only, answers only the address it printed (which carries a session
token), refuses requests from other sites, and reads and writes only the `.yaml` and `.yml` files
of the folder and its own files. Quitting from the page exits 0; Ctrl+C exits 130.

---

## Distributed pipeline

Overview: [docs/distributed.md](./docs/distributed.md). Walkthrough:
[docs/guides/distributed-first-pipeline.md](./docs/guides/distributed-first-pipeline.md). Deployment
guides: [docs/deploy/README.md](./docs/deploy/README.md).

A **coordinator** splits a pipeline into fragments and places bricks on **nodes** (hosts next to
their data) and processing steps on **runners** (stateless nodes). Settings load from environment
variables (`Coordinator__PublicUrl`) and then CLI flags (`--Coordinator:PublicUrl`); secrets belong
in environment variables or `@path` files.

### Coordinator settings (`Coordinator__*`)

| Setting | Description |
|---|---|
| `Authority` | OpenID Connect issuer trusted by the coordinator (`https` in production). Unset: key-based auth only |
| `Audience` | Required audience in service tokens. Default: `dtpipe-coordinator` |
| `Ui__ClientId` / `Ui__ClientSecret` | Confidential OIDC client for web UI sign-in (secret required with `Authority`, refused without). Default id: `coordinator-ui` |
| `Studio__ClientId` | Public client used by `dtpipe studio` and person key tokens. Unset: person tokens cannot reach `/api` |
| `Roles__Admin` / `__Designer` / `__Reader` | Lists of users matched on `Roles__Claim` (default `email`) when `Authority` is set |
| `PublicUrl` | External URL (scheme, host, optional port, no path) behind a TLS proxy; also the key-token issuer. Required without `Authority` |
| `Auth__AllowHttpKeys` | `true` allows key exchange over plain HTTP (insecure outside localhost). Default: `false` |
| `Auth__PersonKeys` | `false` disables person key sign-in when `Authority` is set. Default: `true` |
| `Auth__ServiceTokenLifetime` / `__PersonTokenLifetime` | Key-exchanged token lifetimes (minimum 5 min). Defaults: 10 min / 1 h |
| `Bootstrap__AdminKey` | First admin key (`dtp_<id>_<secret>` via env or `@path`). Required without `Authority` |
| `Bootstrap__Identities__<n>__Id` / `__Key` / `__Kind` / `__Name` | Pre-seeded identity (`node`, `monitor`, or `launcher`) added at startup if absent |
| `Bootstrap__Identities__<n>__Groups__<n>` / `__Pipelines__<n>` / `__Role` / `__Runner` | Groups, launcher pipelines, person role, or `Runner=true` (open to all flows; must run with `--runner`) |
| `Store` | `sqlite` (default), `postgresql`, or `sqlserver`; one coordinator per database |
| `Sqlite__Directory` | Directory for `coordinator.db`. Default: `StateDirectory` |
| `ConnectionString` | Database connection string (env or `@path`) for `postgresql` or `sqlserver`; refused with `sqlite` |
| `StoreLockWait` | Seconds to wait for an existing database lock before failing. Default: `30` |
| `Standby` | `passive`: wait indefinitely for the DB lock, answering `/livez` 200 and `/healthz` 503. Requires PostgreSQL/SQL Server and `Library__Remote__Url` |
| `Initialize` | `true` allows initializing an empty store on first start |
| `StateDirectory` | Local directory for library cache and scratch files. Default: `./state` |
| `Library__Directory` | Git repository directory. Default: `library` under `StateDirectory` |
| `Library__Remote__Url` / `__Token` / `__User` / `__Timeout` | Git remote the library is pushed to (`main`, no force): the account needs write access to `main`. `Token` is a secret |
| `RightsSeed` / `LibrarySeed` | Initial rights JSON file / folder of `.yaml` (and `.bindings.json`) seeds for a new store |
| `Identity__LabelClaims` | Token claims displayed on pending host approval cards |
| `Health__MaxAge` | Maximum cache age for pipeline health checks. Default: 5 min |
| `Health__ContractMaxAge` | How long the schema a brick was last seen to produce counts, before a health read or a launch reads the brick again. A brick that can no longer be read is a warning, and refuses its launches past three times this age. Default: 15 min |
| `Health__RunsKeptPerPipeline` | Runs that are over kept in the history for each pipeline, in memory and in the store; runs of no pipeline share one bucket. Whole number from 1 to 1000, otherwise the start stops. Default: `10` |
| `Health__MonitorRunsPerMinute` | Requests to `/health/runs` and `/health/runs/{id}` that one monitor identity is admitted per minute; the next one is refused 429 with `Retry-After`. Whole number from 1 to 6000, otherwise the start stops. Default: `30` |
| `Nodes__ReadsPerReplica` | Brick reads (previews, samples, binding checks) the coordinator has in flight on one replica of a node; the others wait their turn at the coordinator, and a read's time limit starts when it is sent. Whole number from 1 to 64, otherwise the start stops. Keep it no higher than the node's `MaxBrickReads`. Default: `2` |
| `Runs__MaxPerDataNode` | Distinct pipelines with disjoint sink bricks allowed concurrently on one data node (1 to 64; keep it no higher than each data node's `MaxRuns`). Same-pipeline runs, shared sink bricks, and whole-node exclusive claims stay serialized. Exclusivity keys on brick identity, not physical URI or table, so distinct brick ids sharing a target (including incremental cursors) are not mutually excluded. Default: `1` |
| `DataPlane__RequiredProtection` | Minimum node data-plane level (`none`, `encrypted`, `encrypted-psk`). Replicas below it are marked and never scheduled |

- Storage, backups, and standby setup:
  [docs/deploy/storage-and-ha.md](./docs/deploy/storage-and-ha.md).
- `GET /healthz` returns `200` when active (`503 passive` on standby); `GET /livez` returns `200`
  while alive.
- Issued keys (`dtp_<id>_<43 chars>`) are shown once and stored as SHA-256 hashes; rotate by adding
  a second key before revoking the first.

### Node host settings (`DtPipeNode__*`)

| Setting | Description |
|---|---|
| `Name` / `Description` | Proposed node name and description (rights decide the actual node identity) |
| `CoordinatorUrl` | Coordinator base URL |
| `Oidc__Authority` | Token issuer URL. Defaults to coordinator's own issuer for keys, or the coordinator's first advertised issuer |
| `Oidc__ClientId` | OAuth client id. Defaults to the key's identity, else `Name` |
| `Oidc__ClientSecret` / `__ClientSecretFile` | Key or provider client secret (value, `@path`, or raw path in `ClientSecretFile`) |
| `Oidc__Scope` | Optional scope requested on `client_credentials` token calls |
| `EndToEndEncryption__Enabled` | `true` seals edge payloads end-to-end across the hub; see [Sealing the data plane](./docs/deploy/security.md#sealing-the-data-plane). Default: `false` |
| `EndToEndEncryption__PreSharedKey` / `__PreSharedKeyFile` | 32-byte base64 key (`openssl rand -base64 32`) via value, `@path`, or `PreSharedKeyFile` (nodes only, never on coordinator) |
| `DtPipe` | Path to `dtpipe` binary or `DtPipe.dll`. Default: bundled tool package or `dtpipe` on `PATH` |
| `StateDirectory` | Working directory for fragment jobs. Default: temp subdirectory |
| `Policy` | `Bricks` (default, data nodes) or `AnyFragment` (runners) |
| `UnwiredRunTimeout` | Timeout waiting for edge wiring after launch. Default: 5 min |
| `FaultInjection` | `true` enables coordinator-triggered fragment kills for testing. Default: `false` |
| `ServeBrickText` | `true` lets a designer read the text of this node's bricks, `GET /api/bricks/{node}/{id}/text`, logged under their name; a node without it refuses the read by name. Only the host's configuration sets it. Default: `false` |
| `MaxRuns` | Maximum concurrent runs on this host (`0` = unlimited). When above `1`, children receive `DTPIPE_MAX_RUNS` to scale DuckDB's `--edges-only` memory budget |
| `WarmStandby` | Keeps at most one pre-warmed, single-use `dtpipe fragment-standby` process ready while the node is idle to reduce cold-start latency. Re-warms only when idle; falls back to cold starts if the binary does not speak the protocol. Default: `false` |
| `MaxBrickReads` | Maximum concurrent brick reads (previews, samples, binding checks) on this host, at least 1. A read beyond it waits for a place; one still without a place 35 s after it arrived is refused by the node's name. Default: `2` |
| `BrickReads` | How the host runs the commands of a brick read: `Worker` (default) keeps `MaxBrickReads` resident `dtpipe` processes, started by the first read, retired after 10 minutes without one and replaced after 200 requests or a 100 MiB growth of memory; `Children` starts a new `dtpipe` for every command. A `dtpipe` that starts no worker (an older one) is reported once and reads go to children |
| `ArrowCompression` / `ArrowCompressionLevel` | Arrow IPC codec (`none`, `lz4`, `zstd`; default `lz4`) and optional level |
| `BatchBytes` | TransportR batch target size in bytes. Default: `262144` (256 KB; 256–512 KB recommended for WAN) |
| `MaxInFlightBatches` | Max unacknowledged batches before backpressure. Default: `16` (32 recommended for high-latency WAN) |
| `ReadChunkBytes` | Stdio pipe buffer size in bytes. Default: `262144` |
| `Variables__<NAME>` | Node-local variable exposed as `${{NAME}}` to its fragments |

A node reaches its coordinator, for its channel, its tokens and its data plane, through the proxy
.NET resolves: `HTTPS_PROXY` and its kin, else the platform's settings. It answers a Negotiate or
NTLM challenge with the process's identity and never a Basic one. Credentials in the proxy's address
are used instead: `HTTPS_PROXY=http://DOMAIN%5Cuser:password@proxy:8080`, each part
percent-encoded.

`DTPIPE_NET_TRACE=FILE` makes `dtpipe node` write its HTTP, TLS and proxy events to `FILE`, up to
256 MB, with tokens, authorization blobs and an address's password redacted. .NET's own error
messages, in the node's log, still print a proxy address with its password.

A **brick** is a read or a write the node's owner declared on the node's own data. A pipeline names
it by reference: `input: brick:<node>/<brick>` reads a source, `output: brick:<node>/<brick>` with
`from` writes a sink. `<id>.bindings.json`, beside its YAML in the library, keeps for each reference
a mode (`strict`, `contract`, `compatible` or `tolerant`) that says how far the brick may change
after it was checked, and the pin a check wrote: the brick's version and the hash of its schema
contract, whose file is `contracts/<alias>.json`. A save, or a seed that begins a library, writes
`compatible` for a new reference that names no mode. Arming a pipeline whose reference no check has
pinned, or whose pin has no contract, runs the check and writes the pin.

#### A node from the CLI (`dtpipe node`)

`dtpipe node` is a data node whose bricks are branches of the [pipeline grammar](#dag-syntax): a
branch that only reads (`-i`) is a source, one that only writes (`-o`) is a sink, and its `--alias`
is the brick's id. A command line holds any number of sources, or one sink; `--job FILE` holds both.
A branch that reads another, or reads and writes, is refused: that work belongs on a runner. A
source may carry the transformers `dtpipe providers --format json` calls `declarative`, which run on
the node before any row leaves it ([an
example](docs/distributed.md#bricks-that-hide-what-they-read)). The start is refused, naming the
brick and the step, for any other transformer, for a `${{param://…}}` or a `${{cursor://…}}` in a
step, for a sink that carries one, and for a step that would hide nothing: it sets an option it does
not have, or names no column. `${{NAME}}`, `keyring://`, `${{cursor://|default}}` and
`${{param://name}}` stay in the brick's text and are resolved only when the fragment runs. A brick
declares its `parameters:` in its branch of a `--job` file (see [Parameters of a
branch](#parameters-of-a-branch)), each with a default: a brick whose parameter has none is not
offered. The node announces the declarations, an `enum`'s values included, to the coordinator, and
gives its child the values of a launch as `DTPIPE_PARAMETERS`, a JSON object of name to value. A
runner takes no value. `dtpipe node --runner` hosts no data and runs any fragment.

| Option | Description |
|---|---|
| `--runner` | Host no data and run any fragment the coordinator sends. Takes no value and no brick; with no `--description`, the node describes itself as a runner |
| `--job FILE`, `-j FILE` | YAML job file declaring the bricks (sources and sinks) offered by this node |
| `--name` / `--coordinator` / `--description` | `DtPipeNode__Name`, `__CoordinatorUrl` and `__Description` |
| `--authority URL` / `--client-id ID` | `DtPipeNode__Oidc__Authority` and `__ClientId`: the issuer the node gets its tokens from, and its client there. Left out, a key (`dtp_…`) is exchanged at the coordinator's own issuer under the identity it names; any other secret at the first issuer the coordinator names, under `--name` |
| `--client-secret REF` | `DtPipeNode__Oidc__ClientSecret`, as a reference: `keyring://alias`, `${{NAME}}` or `@file`. The flag refuses a value, which any process of the host lists; the environment variable takes the value or a reference |
| `--e2e` | `DtPipeNode__EndToEndEncryption__Enabled`: seals every batch of the node's transfers, the same on every node a transfer joins. Without a key the node warns at start. All the `EndToEndEncryption__*` settings are in [the node host settings](#node-host-settings-dtpipenode__) |
| `--e2e-key REF` | `DtPipeNode__EndToEndEncryption__PreSharedKey`, as a reference: `keyring://alias`, `${{NAME}}` or `@file`, naming a key of 32 bytes in base64. The flag refuses a value; the environment variable takes the key or a reference. Needs `--e2e` or `DtPipeNode__EndToEndEncryption__Enabled`: a key alone is refused |

```bash
DtPipeNode__Oidc__ClientSecret=keyring://node-secret \
  dtpipe node --name crm --coordinator https://coordinator.example \
    -i 'pg:Host=db;Database=crm;Password=${{CRM_PASSWORD}}' --alias customers
```

- A brick's title is its id, and its version is the hash of its text.
- A brick that holds a credential is refused; a `${{NAME}}` or `keyring://` reference passes. The
  check knows common credential keys only, so it can miss a secret under another key and refuse a
  harmless `WHERE token_count = 5`.
- A file a brick reads with `@file` needs an absolute path, and its content is not part of the
  version.

#### A key from the CLI (`dtpipe keygen`)

`dtpipe keygen ID` prints a new key for the identity `ID` (lowercase letters, digits and `-`):
`dtp_<id>_<43 characters>`, 256 random bits. It contacts nothing and keeps nothing. Give the key to
the coordinator (`Coordinator__Bootstrap__AdminKey`, `Coordinator__Bootstrap__Identities__<n>__Key`,
as `@file`) and to the host it opens (`--client-secret @file`).

| Option | Description |
|---|---|
| `--out FILE` | Write the key to `FILE`, created readable by its owner only, instead of standard output. An existing file is never replaced |

```bash
dtpipe keygen admin --out admin.key
dtpipe keygen runner-1 --out runner-1.key
```

#### Incremental loading in a distributed pipeline

The coordinator keeps the cursor of each branch that writes, since replicas share no disk and a run
succeeds by the coordinator's verdict, not a fragment's. A source brick filters with a token naming
no file, a sink brick names the column to follow, each declared on the node that owns its database
with absolute paths. Walkthrough:
[Incremental loading](docs/guides/incremental.md#in-a-distributed-pipeline).

- **Key**: the library pipeline, the alias of the branch that writes, and the value of each
  parameter its sink or source brick declares `cursor: per-value` (a default counts as a value; the
  key is empty when none does). The column is the sink brick's `cursor`; a brick never sets `state`
  (the node gives the child a file of its own and reads the value once the child exits with 0). A
  source brick filters with `${{cursor://|default}}`, a token that names no file: a brick whose
  token names one is not offered. A cursor brick is declared the same way on a command line or in a
  `--job` file.
- **At launch** the coordinator hands the kept value to the fragment that holds the one source brick
  upstream of the sink, as `DTPIPE_CURSOR_OVERRIDE` in the child's environment. A cursor that does
  not exist yet is no error: the token's default is used.
- **Not served**: a `cursor` on a source brick. A sink fed by no source brick (an input written on
  the runner) has no cursor to start from: the run succeeds and keeps none, and its page says so.
- **At the verdict** of a run that succeeded as a whole, it keeps the value each sink reported. A
  failed or cancelled run, or one that lost a replica, advances nothing; so does a value out of the
  rule below or a store that refuses the write, which the run's page says by name.
- **Values**: a run reads the cursor of its own key, so launches with `EU` and with `US` keep one
  each. The cursor is also kept with the values of the parameters of its source and sink bricks that
  carry no `cursor` key (a `shared` value is neither kept nor compared). A launch given other values
  is refused by name until a reset or a set value, after which the next run keeps the values it is
  given.
- **A key with no entry** starts from the token's default, unless another entry of the cursor was
  kept on a brick that has changed since, a `per-value` marker or an `enum` value added included:
  the launch is refused by name, with the alias, the key and the brick, until the entry of that key
  is set or the cursor reset.
- **Refused by name**: a launch while a run of the pipeline with the same key is queued or in
  flight, once a cursor is kept under that key (409, not queued; a launch of another key is queued);
  a brick whose version changed since the value was kept (a value added to an `enum` included); a
  cursor whose sink or source is no longer in the plan; two cursors under one source; a sink fed by
  several sources.
- **A value** is an integer (`-?[0-9]+`), an ISO 8601 date or instant, or a text of letters, digits,
  spaces and `_ . : + / @ -`, at most 200 characters, of the type it was kept with.

An entry is named on a route by the query string, `?region=EU`: each parameter of the key once, with
a value; anything else is a 400 that names the fault. No query is the empty key.

| Route | Caller | Description |
|---|---|---|
| `GET /api/cursors` | reader | Every pipeline's cursors, by pipeline then alias: the fields below plus `pipeline`, `inLibrary` and `orphan` (in no library pipeline and in no deployment, so nothing reads it) |
| `GET /api/bricks/{node}/{id}/usage` | reader | Where a brick is used, read when asked: `pipelines`, those of the library as they are now that reference it (`id`, `header`, `armed`, and each `references` entry with its `alias` and `direction`, `source` or `sink`), and `cursors`, the entries `GET /api/cursors` lists whose basis names the brick. A brick no node announces answers 200 with both lists empty |
| `GET /api/library/{id}/cursors` | reader | The pipeline's cursors, one per entry: alias, `key` (an object of name to value, empty when no parameter keys the cursor), column, type, value, the values of the parameters with no `cursor` key, the run that kept it or who set it |
| `PUT /api/library/{id}/cursors/{alias}?<name>=<value>` | the right to launch (designer) | Sets a value, `{"value": "…", "type": "integer"}`; the type may be left out for a cursor that exists and must be its own: another type is refused until a reset. The next run adopts the value with the bricks it meets, so a value set after a brick changed lets the pipeline run again |
| `DELETE /api/library/{id}/cursors/{alias}?<name>=<value>` | the right to launch (designer) | Resets the entry of that key (404 when there is none); without a query, every entry of the alias. The next run starts from the token's default |

A `PUT` names exactly the parameters its sink or source brick declares `cursor: per-value`, each
with a value of its `enum`; it creates the entry when there is none, which is how a key leaves the
refusal above without forgetting the others. Otherwise it is refused with a 409: a name or a value
the brick does not declare, the names that key the cursor when the query is empty, or the reason
they cannot be known now (the pipeline is not deployed, no plan can be made, a brick is offline).
A `PUT` or a `DELETE` with a key is refused (409) while a run of the pipeline that would read that
entry is queued or in flight; a run of another key does not hold it. Without a key, both are refused
beside any run of the pipeline.

The coordinator's page of a pipeline lists its kept cursors, one line per alias and key, and sets
or resets those entries; an entry that does not exist yet is created with `PUT`. Its Cursors view
lists the cursors of every pipeline and resets those of a pipeline that has left the library.
`/service` has no cursor route. `--cursor-from` does not apply to a distributed run.

### Rights and identities

The identity provider (or a key) says who a caller is; the coordinator's **rights** say what it
may do.

- Each identity has a name and groups. The **flow matrix** lists which group may send rows to which;
  `*` stands for any group (`*` → `runner`, `runner` → `*`), and `*` → `*` is refused.
- A node marked **runner** (Access, or `Bootstrap__Identities__<n>__Runner`) hosts no data and
  serves every group: the matrix allows every flow to and from its groups without a row, and those
  groups belong to runners alone. A host that announces data under its identity is refused. What
  crosses it still needs its origins to reach their destination, so `data` → `data` stays a row.
- An edge needs every group of the sender to be allowed to send to every group of the receiver.
  Through a runner, the origin groups carry over: an edge leaving a runner needs each upstream
  source group to be allowed to reach the destination. A branch carries the origins of the branches
  it reads, and no others. Branches that read each other in a cycle are refused.
- An identity's kind is `node` (the default), `monitor` (reads `/health/pipelines` and
  `/health/runs`, nothing else) or `launcher` (starts and reads the runs of the pipelines it lists,
  on `/service`).
- A host the rights do not know waits in **Access** until an administrator accepts it.

### Routes for services

| Route | Caller | Description |
|---|---|---|
| `GET /healthz` | anyone | The server serves |
| `GET /health/pipelines` | monitor | Whether each armed pipeline can be launched, and why not |
| `GET /health/runs` | monitor | The runs queued, in flight and over, newest first. `?pipeline=`, `?state=` (`queued`, `running`, `succeeded`, `failed`, `cancelled`, `refused`, `error`) and `?limit=` (50 by default, 100 at most) choose them; `X-Total-Count` counts every run that answers the filters before `limit` cuts them |
| `GET /health/runs/{id}` | monitor | One run, queued, in flight or still kept (404 once the history dropped it) |
| `POST /service/runs` | launcher | Start a run: `{"pipelineId": "…"}`, and `"parameters": {"region": "US"}` to give the values of the parameters its bricks declare; an optional `Idempotency-Key` header makes a repeat answer the same run, and a repeat with other values is refused (409). 409 if the pipeline is not armed. A name no brick declares, a value its type refuses and a parameter with neither value nor default end the run `refused`, naming it |
| `GET /service/runs/{id}` | launcher | The run's `state` and whether its sinks may be partial |
| `POST /service/runs/{id}/cancel` | launcher | Cancel a run the same launcher started |

A service sends a bearer token from the provider's client-credentials flow; a person's token never
reaches `/service`, and a service's never reaches `/api`.

`/health/pipelines` answers what is known and waits for no node: a read that finds what a brick
produces older than `Health__ContractMaxAge` starts another in the background, which the next read
shows. Nothing else watches a brick, so poll at least that often. After the coordinator starts, the
first read answers `warning` with `verdict-pending`.

Each pipeline has a `status` (`ok`, `warning`, `critical`), the worst `severity` among its `causes`;
an `info` cause changes no status. A cause has a `code`, a `message` and, when it is about one, an
`alias`, a `node` or a `fragment`:

| `code` | `severity` | Says |
|:---|:---|:---|
| `not-armed`, `deployment-failed`, `job-unreadable`, `check-failed` | `critical` | The pipeline is not deployed, its deployment failed, its job cannot be read, or its health cannot |
| `unchecked`, `not-offered`, `not-a-brick`, `no-branch`, `unsupported-mode`, `offline` | `critical` | A reference is not checked yet, names no brick or branch there is, asks for a mode there is not, or its node is offline |
| `no-runner`, `no-admissible-runner`, `no-eligible-replica`, `flow-rejected`, `protection-mismatch`, `plan-refused` | `critical` | No plan can run now: no host can take a fragment, the flow matrix forbids an edge, its two ends seal differently, or the message says why |
| `cursor` | `critical` | A kept cursor refuses the run |
| `brick-changed` | `critical`, `info` | The brick's declaration changed since the check: the run is refused in mode `strict`, told in the others |
| `contract-drift`, `contract-unobserved`, `contract-unwatched`, `contract-unpinned` | by case | What the node read of the brick's schema: [Bricks and their versions](./docs/distributed.md#bricks-and-their-versions) |
| `deploying`, `verdict-pending`, `replica-degraded`, `replicas-disagree` | `warning` | A deployment or a first reading is under way, some replicas of a node cannot run a fragment, or they offer different bricks |
| `library-newer`, `library-removed`, `last-run` | `info` | The library holds another version, or none; how the last run ended |

A run read on `/health/runs` carries its id, its pipeline and plan, its `state`, `queuedAt`,
`startedAt` (none while queued) and `finishedAt`, the `reason` and `refusal` of a run that did not
succeed, and `sinkMayBePartial`. The `reason` of a run stopped by a source that moved names its
columns. A run that is over also carries what each fragment reported (exit
code, `local` or `remote` for where its fault began, rows counted per edge alias and `firstFault`,
cut to 1000 characters) and the rows sent and received on each edge with the protection each end
applied. A run in flight carries its plan and no count. The plan names the runner, each fragment at
its version and each binding with the brick version it met and its mode's verdict. A run read there
has no launcher, key, cursor, replica or total of rows, no parameter value but one a refusal names,
and no message from the database or the engine: `firstFault` holds what the coordinator and the
transport say, such as `child dtpipe exited 1`.

A monitor is admitted `Health__MonitorRunsPerMinute` requests a minute to `/health/runs` and
`/health/runs/{id}` together, counted per identity in windows of a minute; the next is refused
`429` with a `Retry-After` in seconds. `/health/pipelines` is not counted. A portal that shows
these runs to many users reads with one identity: put a cache of a few seconds in front of the
route, and raise the setting only if that is not enough.

---

## Model Context Protocol (MCP) Server

`dtpipe mcp` starts an MCP server over STDIO, so an AI assistant (Cursor, Claude Desktop, VS Code…)
can use dtpipe's tools.

```bash
dtpipe mcp
dtpipe mcp --coordinator https://coordinator.example --key keyring://coordinator  # reads a coordinator
```

| Option | Description |
|---|---|
| `--coordinator` | A distributed pipeline's coordinator, by address: the server reads its bricks and its library. Needs `--key`. Default: none |
| `--key` | Sign in to the coordinator with a key it made for you, as a reference (`${{NAME}}`, `keyring://alias`, `@file`), never the key itself |

The server signs in before it answers anything, and stdout carries only the protocol. A coordinator
that does not answer, a key it refuses or a key given as a value stops the start: exit 1, with the
reason on stderr. The model never signs in and never sees the key or a token. Nothing publishes,
deploys or starts a distributed run.

A job that references a brick is checked and previewed through that coordinator, as the studio's
agent does it: a source brick's rows come from its node and reach the model, and a sink brick's go
to a throwaway file deleted after the call. Without a coordinator, `validate-yaml-job` and `dry-run`
refuse such a job and name the brick, and the coordinator tools refuse too. Each answer tells the
model that the person restarts the server with both options. A brick a node announces after the
start is found: the server reads the catalog again when it lacks one. `execute-yaml-job` refuses a
job that references a brick, with or without a coordinator: a distributed job runs from its
coordinator once published. A library job that holds a credential as a value is withheld, since
nobody can agree to send it.

### Exposed MCP Tools

| Tool Name | Parameters | Description |
|:---|:---|:---|
| `list-providers` | *(none)* | List all registered data readers, transformers, stream processors (with the YAML key that selects each), and writers |
| `inspect` | `input`, `query?` | Inspect data source schema or auto-discover database tables if query is omitted |
| `preview-data` | `input`, `limit?`, `query?` | Preview sample data rows (default: 5 rows); a source with two columns of one name is refused |
| `validate-yaml-job` | `yamlContent` | Validate a YAML job without running it: syntax, topology, provider-option keys, and every transformer built as the engine builds it |
| `execute-yaml-job` | `yamlContent`, `apply?`, `allowDestructive?`, `allowNetwork?` | Execute a YAML job in-memory. **Dry-run by default** (no write); `apply=true` performs a write, subject to the guardrails below |
| `dry-run` | `yamlContent`, `rows?` | Run the pipeline over a small sample with the writer neutralised, and return the rows leaving each stage, plus any column one transformer produced and a later one wrote over. See [Sample Mode](#sample-mode-and-materialisation) |
| `get-dag-topology` | `yamlContent` | Structured branch topology: alias, input, output, the ordered `transformers[]`, stream processor, and the `from[]` / `ref[]` aliases per branch. Runs nothing |
| `list-cursors` | *(none)* | List the incremental cursors stored in the current workspace: column, last value, last run time, status and row count |
| `list-checkpoints` | `session?` | List the materialised checkpoints of a session, each named by the hash of what produces it |
| `read-checkpoint` | `checkpointKey`, `rows?`, `session?` | Read rows back from a materialised checkpoint without touching the original source |
| `help` | *(none)* | General usage guidelines, YAML job structures, and DAG topology rules |
| `get-adapter-help` | `adapterName` | Inspect connection string format, reader/writer options, and YAML examples for an adapter |
| `get-transformer-help` | `transformerName` | Inspect options, mapping syntax, and YAML examples for a transformer |
| `get-anonymization-help` | *(none)* | Every Bogus faker dataset and method, each with one sample value, plus the anonymization options |
| `list-bricks` | *(none)* | The coordinator's nodes and the bricks they expose, each with its kind, version, parameters and key |
| `preview-brick` | `brick` | A brick's first rows and column types, read by its node with the brick's defaults |
| `list-library` | *(none)* | The pipelines of the coordinator's library, each with the version of its job |
| `read-library-job` | `id` | The text of a job of the coordinator's library |
| `check-edges` | `yamlContent` | What the coordinator's nodes would do now with a job's edges. Starts, writes and publishes nothing |

---

### MCP Guardrails (`ISqlSafetyPolicy` / `IApprovalGate`)

`execute-yaml-job` writes nothing unless told to, and refuses when in doubt.

- **A write** needs `apply=true`, an approval, and a clean SQL check. A context with nobody to
  approve, such as the MCP server, denies writes.
- **The SQL check** refuses `DROP`, `DELETE`, `TRUNCATE`, `UPDATE`, `ALTER`, `INSERT` and `ATTACH`
  unless `allowDestructive`, and `LOAD httpfs` / `LOAD azure` or `read_parquet` / `read_csv` /
  `read_json` over `http(s)://`, `s3://`, `ftp://` or `gs://` unless `allowNetwork`. It reads
  every query, hook and SQL step of the job (`@file` contents included) and each connection
  string; it never reads a key, a comment or a transformer option as SQL. A refusal comes back as
  `stage: "safety"`: each `violation` says what the policy refuses, and the `message` names the
  arguments that would lift it.
- **The CI gate** (`tests/agentic/analyze-traces.sh --gate`, propagated by `run-all.sh --gate`)
  fails on an unhandled MCP error or a failed mission. A green run is an integration check of the
  MCP surface under a real model, not a regression gate: the guardrails themselves are covered by
  the unit suite.

