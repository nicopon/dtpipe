# Incremental loading

[← Documentation](../README.md)

Transfer only the rows that changed since the last successful run.

```bash
dtpipe -i "pg:Host=prod;Database=app;Username=app" \
  --query "SELECT * FROM orders
           WHERE updated_at > '${{cursor://state/orders.json|1970-01-01T00:00:00.000}}'" \
  -o "sqlite:Data Source=dw.db" --table orders --strategy Append \
  --cursor updated_at --state state/orders.json
```

## How it works

| Piece | Role |
|:---|:---|
| `--cursor COLUMN` | The column to watch, by its name after the steps. dtpipe records the highest value it wrote |
| `--state PATH` | The file that keeps that value. There is no default path |
| `${{cursor://PATH\|DEFAULT}}` | In the query, the value from the last run: **this is what filters**. `PATH` is the same file as `--state`; `DEFAULT` is where the first run starts, and that run is refused without it |
| `--cursor-from VALUE` | Optional: start from this value for one run, for a backfill or a replay |

`--cursor` and `--state` go together, and the query needs the `${{cursor://…}}` filter. Without
it, every run reads the whole source; dtpipe accepts it and warns.

Each run prints the value the filter read and where it came from (`Cursor read: 4 (kept in
state/orders.json)`), then the value it saves, or that it wrote no row and saved none.

The value is saved only when the run succeeds, so a failed run is read again next time. With
`Append`, the rows the failed run already wrote are written again: use `Upsert` to avoid
duplicates (see [Writing to a database](write-strategies.md)).

## The state file

Plain JSON, safe to commit or to keep on a volume:

```json
{
  "version": 1,
  "cursor": { "column": "updated_at", "value": "2026-06-15T23:59:59.654321", "type": "datetime" },
  "last_run": {
    "started_at": "2026-06-16T02:00:00Z",
    "completed_at": "2026-06-16T02:03:42Z",
    "rows_transferred": 1234,
    "status": "success"
  }
}
```

## In a YAML job

```yaml
main:
  input: "pg:Host=localhost;Database=prod"
  output: "sqlite:Data Source=dw.db"
  cursor: "updated_at"
  state: "state/orders_sync.json"
  provider-options:
    pg-reader:
      query: "SELECT * FROM orders WHERE updated_at > '${{cursor://state/orders_sync.json|1970-01-01T00:00:00.000}}'"
```

## Pitfalls

- **`>` or `>=`.** With `>`, a row with the same timestamp as the last one read is never picked up.
  With `>=`, the boundary rows are read again on every run, which is safe only with `Upsert`. Use
  `>` with `Append`, or `>=` with `Upsert`.
- **Below the microsecond.** A timestamp is read to the microsecond, and one with finer digits is
  refused. Cast a finer column (`datetime2(7)`, Oracle `TIMESTAMP(9)`, DuckDB `TIMESTAMP_NS`) in the
  query, and use `>=` with `Upsert`, since the cast makes two moments one.
- **Oracle needs a format mask** around the cursor literal: see
  [Oracle](../connections/oracle.md#incremental-loading-needs-a-format-mask).
- **Two columns of the cursor's name are refused**, as a join gives them: name each one with `AS`.
- **One state file per writing branch.** Two branches sharing one are refused.
- **Prefer an id to a timestamp** when both exist: an increasing id is immune to clock skew and to
  rows inserted with an older timestamp.
- **A cursor and the [parameters](parameters.md) of its branches**: a cursor per region is
  `cursor: per-value` on the parameter, and a value with no marker is refused when it changes. The
  three cases are in [Parameters](parameters.md#with-an-incremental-load).
- **A token that reads a state file no branch of the job keeps is not judged** by those values.

## In a distributed pipeline

The coordinator keeps the cursor instead of a state file. Two bricks make it, each on the node that
owns its database:

```bash
dtpipe node --name shop --coordinator http://coordinator.localtest.me:8080 \
  --client-secret '${{SHOP_KEY}}' --alias orders-new \
  -i sqlite:/srv/shop/shop.db \
  --query 'SELECT * FROM orders WHERE OrderId > ${{cursor://|-1}} ORDER BY OrderId'
dtpipe node --name warehouse --coordinator http://coordinator.localtest.me:8080 \
  --client-secret '${{WAREHOUSE_KEY}}' --alias orders-copy \
  -o sqlite:/srv/warehouse/warehouse.db --table orders_copy --cursor OrderId
```

A pipeline that reads `brick:shop/orders-new` and writes `brick:warehouse/orders-copy` loads only
the new orders on each run. The source filters with `${{cursor://|DEFAULT}}`, a token that names no
file; the sink names the column with `--cursor` and sets no `--state`.

- The value advances only when the whole run succeeds.
- The pipeline's library page shows its cursors, and sets or resets each one. The **Cursors** view
  lists those of every pipeline.
- A cursor follows the [parameters](parameters.md#with-an-incremental-load) of its bricks, as in a
  job file: one declared `cursor: per-value` keeps a cursor for each value, and the page sets or
  resets each.

Every rule and route:
[REFERENCE.md](../../REFERENCE.md#incremental-loading-in-a-distributed-pipeline).

---

See also: [Jobs and production](production.md) ·
[REFERENCE.md](../../REFERENCE.md#incremental-loading)
