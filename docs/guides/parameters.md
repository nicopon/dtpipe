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

## In the studio

The **Variables** tab lists the job's parameters. Pick a value for a preview or a run, or leave it
empty to take the default.

## In a distributed pipeline

A brick declares its parameters on its node, and the coordinator asks for the values at launch:
[Bricks that take a value at launch](../distributed.md#bricks-that-take-a-value-at-launch).

## Pitfalls

- **A value is public**: the log and the pages show it. Keep a secret in a
  [secret reference](secrets.md).
- **A branch cites only its own parameters.** Two branches that need one value both declare it,
  alike.
- **No `--job`, no parameters**: a command line declares none and refuses `--params`.
- **A cursor keeps the values of the branches linked to its own.** A run with other values is
  refused: see [Incremental loading](incremental.md#pitfalls).

---

See also: [Incremental loading](incremental.md) · [Jobs and production](production.md) ·
[REFERENCE.md](../../REFERENCE.md#parameters-of-a-branch)
