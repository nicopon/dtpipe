# Parameters

[← Documentation](../README.md)

Run one job file with different values: a region, a start date, a batch number.

```yaml
orders:
  input: "pg:Host=db;Database=shop;Username=app"
  provider-options:
    pg-reader:
      query: SELECT * FROM orders WHERE region = '${{param://region}}' AND created_at >= '${{param://since}}'
  output: csv:orders-${{param://region}}.csv
  parameters:
    region: { type: enum, values: [EU, US, APAC], default: EU }
    since: { type: date }
```

```bash
dtpipe --job orders.yaml --params region=US,since=2026-01-01
dtpipe --job orders.yaml --params @values.txt      # one name=value per line
```

A branch declares under `parameters:` the values a run may choose, and cites each one as
`${{param://name}}` in any text value. A run gives values with `--params`; a parameter given none
takes its `default`, and one without a default must be given. The run prints the values it takes,
a default marked: given `since` alone, `Parameters: region=EU (default), since=2026-01-01`.

## Types

| Type | A value is |
|:---|:---|
| `enum` | One of its `values` |
| `integer` | Digits only |
| `date` | `YYYY-MM-DD` |
| `instant` | `YYYY-MM-DDThh:mm:ss`, with an optional fraction and zone |

No type admits a quote, a statement separator or a comment, but an `instant` admits `:`, `+` and a
space: put it in a quoted literal, never in a path or a URI, and give a path a `date`. The exact
rules: [REFERENCE.md](../../REFERENCE.md#parameters-of-a-branch).

## What stops a run

The run stops before it reads, writes or creates anything, and names the parameter, when:

- a value is missing and the parameter has no default;
- its type refuses the value;
- `--params` names a parameter no branch declares;
- two branches declare one name differently.

## With an incremental load

A [cursor](incremental.md) keeps where the last run stopped, and a parameter may change what that
means. Over an `orders.csv` of five rows (`id,region`: 1, 3 and 5 in `EU`, 2 and 4 in `US`), the job
`orders.yaml` loads one region per run, and `batch` only names the output:

```yaml
orders:
  input: "duck::memory:"
  provider-options:
    duck-reader:
      query: SELECT id, region FROM read_csv('orders.csv') WHERE region = '${{param://region}}' AND id > ${{cursor://state.json|0}} ORDER BY id
  output: csv:orders-${{param://region}}-${{param://batch}}.csv
  cursor: id
  state: state.json
  parameters:
    region: { type: enum, values: [EU, US], default: EU, cursor: per-value }
    batch: { type: integer, default: 1, cursor: shared }
```

```bash
dtpipe --job orders.yaml --params region=EU
dtpipe --job orders.yaml --params region=US
dtpipe --job orders.yaml --params region=EU,batch=2
```

The three runs print, about the cursor:

```text
Cursor read: 0 (the token's default: state.json keeps none for region=EU)
Cursor saved: id = 5 → state.json for region=EU
Cursor read: 0 (the token's default: state.json keeps none for region=US)
Cursor saved: id = 4 → state.json for region=US
Cursor read: 5 (kept in state.json for region=EU)
Cursor unchanged: no row written, state.json keeps its value
```

`state.json` keeps one entry per region. `EU` resumes from 5 and `US` from 4, and a `batch` of 2
changes nothing to what the cursor reads. The marker says what a value does to the cursor:

- **No marker**: the cursor keeps the value, and a run given another is refused.
- **`per-value`** (an `enum`): the value keys the cursor, one entry for each, a default included.
- **`shared`** (any type): the cursor neither keeps nor compares the value.

The files and the refusals: [State File Format](../../REFERENCE.md#state-file-format).

## In the studio

The **Variables** tab lists the job's parameters. Pick a value for a preview or a run, or leave it
empty to take the default. The card of a brick shows each of its parameters as `name=value`: the
value chosen there, else the default its node announced (in italics), else `unset`.

## In a distributed pipeline

A brick declares its parameters on its node, and the coordinator asks for the values at launch:
[Bricks that take a value at launch](../distributed.md#bricks-that-take-a-value-at-launch).

## Pitfalls

- **A value is public**: the log and the pages show it. Keep a secret in a
  [secret reference](secrets.md).
- **A branch cites only its own parameters.** Two branches that need one value both declare it,
  alike.
- **No `--job`, no parameters**: a command line declares none and refuses `--params`.
- **A `shared` parameter that filters the source drops rows without a word**: the cursor does not
  compare it, so a run with another value reads from where the last one stopped.
- **A marker added or removed on a kept state file** is refused by name: give `--cursor-from` or
  delete the file ([State File Format](../../REFERENCE.md#state-file-format)).

---

See also: [Incremental loading](incremental.md) · [Jobs and production](production.md) ·
[REFERENCE.md](../../REFERENCE.md#parameters-of-a-branch)
