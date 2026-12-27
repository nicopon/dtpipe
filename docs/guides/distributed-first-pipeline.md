# Your first distributed pipeline

What the pieces are: [Distributed pipelines](../distributed.md).

You will start a coordinator and a runner, declare a SQLite database as a **node**, allow the flow,
and run a pipeline that reads on the node, aggregates on the runner, and writes back.

You need the `dtpipe` binary and either the standalone coordinator (`coordinator/` from
`dtpipe-coordinator-<platform>` or `dist/release/coordinator/` after `./build.sh`, with `git` on
`PATH`), or Docker Compose with a checkout.

Everything here runs on loopback over plain HTTP so keys cross in clear: do not expose it.

## 1. Start the coordinator and the runner

### With the programs

Create a working directory and generate keys for `admin` and `runner-1`:

```bash
mkdir dtpipe-lab && cd dtpipe-lab
dtpipe keygen admin --out admin.key
dtpipe keygen runner-1 --out runner-1.key
```

Write the seed pipeline (`orders` on `shop`, aggregated on the runner, written to `report` on
`shop`):

```bash
mkdir library
cat > library/shop-orders-by-country.yaml <<'EOF'
# Orders by country
# Reads the orders brick of a node named shop, counts them per country on the runner, and writes the
# counts through the node's report brick. docs/guides/distributed-first-pipeline.md declares both.
orders:
  input: brick:shop/orders
by-country:
  from: orders
  provider-options:
    sql:
      query: SELECT Country, COUNT(*) AS Orders FROM orders GROUP BY Country ORDER BY Orders DESC, Country LIMIT 5
write:
  from: by-country
  output: brick:shop/report
EOF
cat > library/shop-orders-by-country.bindings.json <<'EOF'
{
  "orders": {
    "mode": "strict"
  },
  "write": {
    "mode": "strict"
  }
}
EOF
```

Start the coordinator in the background, then start the runner:

```bash
export COORDINATOR_URL=http://127.0.0.1:8080
Coordinator__Initialize=true \
Coordinator__PublicUrl=$COORDINATOR_URL \
Coordinator__Auth__AllowHttpKeys=true \
Coordinator__Studio__ClientId=dtpipe-studio \
Coordinator__StateDirectory=$PWD/coordinator-state \
Coordinator__LibrarySeed=$PWD/library \
Coordinator__Bootstrap__AdminKey=@$PWD/admin.key \
Coordinator__Bootstrap__Identities__0__Id=runner-1 \
Coordinator__Bootstrap__Identities__0__Name=runner-1 \
Coordinator__Bootstrap__Identities__0__Groups__0=runner \
Coordinator__Bootstrap__Identities__0__Runner=true \
Coordinator__Bootstrap__Identities__0__Key=@$PWD/runner-1.key \
ASPNETCORE_URLS=$COORDINATOR_URL \
  path/to/coordinator/dtpipe-coordinator > coordinator.log 2>&1 &
echo $! > coordinator.pid

dtpipe node --runner --name runner-1 --coordinator "$COORDINATOR_URL" \
  --client-secret "@$PWD/runner-1.key" > runner.log 2>&1 &
echo $! > runner.pid
cat admin.key
```

> [!NOTE]
> The runner executes pipeline steps with your user permissions. In production, confine it in a
> container:
> [Security and network egress](../deploy/security.md#runner-isolation-and-network-egress).

### Or with Docker

Port `8080` must be free. The recipe uses `coordinator.localtest.me`, which public DNS resolves to
`127.0.0.1`. Offline, or behind a resolver that drops such answers, add
`127.0.0.1 coordinator.localtest.me` to `/etc/hosts`. To use locally built images instead of the
release images, see
[`deploy/README.md`](../../deploy/README.md#building-from-source) and export the two image
variables:

```bash
# Optional, for locally built images:
export DTPIPE_COORDINATOR_IMAGE=dtpipe-coordinator DTPIPE_RUNNER_IMAGE=dtpipe-runner
export COORDINATOR_URL=http://coordinator.localtest.me:8080
docker compose -f deploy/compose.yaml up -d --wait
docker compose -f deploy/compose.yaml exec coordinator cat /secrets/admin.key
```

### Sign in

Open `$COORDINATOR_URL` and paste the admin key. **Access** lists `admin` and `runner-1`. The flow
matrix is empty: no group may send rows to another yet. `runner-1` is a runner, so its cells
already say `open` for every group. Export `COORDINATOR_URL` in any new terminal you open.

## 2. Seed a database

Create 1,000 deterministic orders in SQLite:

```bash
mkdir shop && cd shop
dtpipe -i generate:1000 --fake "Country:address.countryCode" --fake "Product:commerce.product" \
  --fake-seed 7 --rename "GenerateIndex:OrderId" -o sqlite:shop.db --table orders
dtpipe -i sqlite:shop.db --query "SELECT * FROM orders ORDER BY OrderId LIMIT 3" -o first.csv
cat first.csv
```

```text
OrderId,Country,Product
0,BR,Keyboard
1,SH,Bacon
2,GT,Towels
```

Stay in `shop/` for the next steps.

## 3. Allow the node and the flows

In **Access** → **Nodes**, click **Add an identity** (`shop`, group `data`) and **Create**. Read
the one-time key into the node terminal (paste, then Enter):

```bash
read -rs DTPIPE_NODE_KEY && export DTPIPE_NODE_KEY
```

In the **flow matrix**, tick `data` → `data` and click **Apply**. Rows read on `shop` keep its group
through the runner, so writing them back to `shop` needs this row
([who may send rows where](../distributed.md#who-may-send-rows-where)).

## 4. Declare the node

Declare `orders` (source) and `report` (sink), then start the node. Paths are absolute because a
brick runs in a folder of the node's own:

```bash
cat > bricks.yaml <<EOF
orders:
  input: sqlite:$PWD/shop.db
  provider-options:
    sqlite:
      query: SELECT * FROM orders
report:
  output: csv:$PWD/report.csv
EOF

dtpipe node --name shop --coordinator "$COORDINATOR_URL" \
  --client-secret '${{DTPIPE_NODE_KEY}}' --job bricks.yaml
```

**Nodes** now lists `orders` and `report` under `shop`: open a brick to read its
parameters and preview rows.

## 5. Open the studio (optional)

In another terminal:

```bash
read -rs DTPIPE_KEY && export DTPIPE_KEY
mkdir jobs
dtpipe studio ./jobs --coordinator "$COORDINATOR_URL" --key '${{DTPIPE_KEY}}'
```

You can also connect from the header (`no coordinator`) and tick **Remember on this machine**
([Studio reference](../../REFERENCE.md#studio-dtpipe-studio)). Open the **Library** panel to pull
`shop-orders-by-country`, edit it, and **Publish** changes back.

## 6. Arm it, run it

In **Library**, open `shop-orders-by-country` and click **Deploy**: the coordinator checks the
bricks and the flows, and arms that version. Click **Run**. **Runs** lists the run: open it to see
each fragment, the host it ran on and the rows that crossed. Then inspect the output:

```bash
cat report.csv
```

```text
Country,Orders
CK,12
MO,12
BV,11
KM,9
PL,9
```

Verify against a local run:

```bash
dtpipe -i sqlite:shop.db \
  --query "SELECT Country, COUNT(*) AS Orders FROM orders GROUP BY Country ORDER BY Orders DESC, Country LIMIT 5" \
  -o csv:witness.csv
diff witness.csv report.csv && echo identical
```

The count ran on `runner-1`, not on `shop`: a data node runs its bricks and nothing else
([how a run happens](../distributed.md#how-a-run-happens)).

## 7. Start the run from a script (optional)

In **Access** → **Launchers**, create `launcher-1` authorized for `shop-orders-by-country`, read
its key into `LAUNCHER_KEY`, then trigger the armed pipeline (`curl` + `jq`):

```bash
read -rs LAUNCHER_KEY
TOKEN=$(curl -s "$COORDINATOR_URL/connect/token" \
  -d grant_type=client_credentials -d client_id=launcher-1 \
  -d "client_secret=$LAUNCHER_KEY" | jq -r .access_token)
curl -s -X POST "$COORDINATOR_URL/service/runs" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"pipelineId": "shop-orders-by-country"}'
```

Poll `GET /service/runs/<runId>` with the same bearer token until `state` is `succeeded` or
`failed`.

## Good to know

- **Brick versions:** Change `bricks.yaml` and restart the node, and the run is refused with
  `brick-changed`. Publish the pipeline again from the studio, then click **Deploy**
  ([bricks and their versions](../distributed.md#bricks-and-their-versions)).
- **Key rotation:** Keys are shown once. Open the identity's **Keys** in **Access**, click
  **Rotate: make a second key**, then **Revoke** the old one: it works until then.
- **State persistence:** Rights survive restarts; delete `coordinator-state` (or run
  `docker compose -f deploy/compose.yaml down -v`) to reset.
- **Secrets in bricks:** Keep passwords in `${{NAME}}` or `keyring://` references.

## If something sticks

| Symptom | What to do |
|:---|:---|
| Missing address or page fails to load | Export `COORDINATOR_URL` in the current terminal |
| The node says its client secret names a variable that is not set | Run `read -rs DTPIPE_NODE_KEY && export DTPIPE_NODE_KEY` in the node's terminal |
| Node stays offline | Ensure the identity exists in **Access** with `--name` as client id and the matching key |
| `--client-secret` refused | Pass a reference (`'${{NAME}}'`, `keyring://alias`, or `@file`), never a raw value |
| **Deploy** or **Run** refused | Read the message (offline node, missing matrix flow, changed brick) and check `coordinator.log` or `docker compose -f deploy/compose.yaml logs coordinator` |

## Stop it

Press `Ctrl+C` in the node terminal, then stop the coordinator and runner:

```bash
kill $(cat coordinator.pid runner.pid)              # with the programs
docker compose -f deploy/compose.yaml down -v       # with Docker
```

## Next

| | |
|:---|:---|
| Seal edges end-to-end (`--e2e`) | [Security, network and encryption](../deploy/security.md#sealing-the-data-plane) |
| Incremental cursors across nodes | [REFERENCE.md](../../REFERENCE.md#incremental-loading-in-a-distributed-pipeline) |
| Embed a node in a .NET service | [dtpipe and .NET](../dotnet.md#a-service-as-a-node) |
| Deploy for real (DBs, TLS, backups) | [Deploying the coordinator and runner](../deploy/README.md) |
| Four-node demo with joins and faults | [The distributed lab](../../distributed-lab/README.md) |
| Full distributed reference | [REFERENCE.md](../../REFERENCE.md#distributed-pipeline) |
