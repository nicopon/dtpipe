# dtpipe distributed lab

A self-contained demonstrator for distributed pipelines: one coordinator (`Lab.Coordinator`), four
data nodes (`Lab.NodeHost`), one runner (`dtpipe node --runner`), and a stand-alone test identity
provider (`Lab.Idp`). It stays outside `DtPipe.sln` and runs either as local processes or as a
Docker Compose stack.

Unlike the production coordinator image, `Lab.Coordinator` adds the `/lab/` bench (manual fragment
placement and fault injection).

## Quick start (local)

Prerequisites: .NET 10 SDK, `python3`, `bash`, NuGet access for TransportR, and a built `dtpipe`
binary:

```bash
./build.sh                          # builds dist/release/dtpipe
cd distributed-lab
./lab.sh up                         # build, seed databases, start IdP, coordinator, and nodes
open http://127.0.0.1:5180          # sign in as labadmin / labadminpwd; Lab view at /lab/
./lab.sh smoke                      # run all distributed pipelines against local witnesses
./lab.sh down
```

| Command | Does |
|:---|:---|
| `./lab.sh up` | Builds, seeds databases on first run, and starts the IdP, coordinator, and nodes |
| `./lab.sh status` | Shows running processes and coordinator node status |
| `./lab.sh smoke [pass] [id…]` | Runs end-to-end checks (`lab`, `sandbox`, `library`, `rights`, `faults`, `bricks`, `cursor`) |
| `LAB_REPLICAS=node-4=2 ./lab.sh smoke replicas` | Tests multi-replica routing, disconnection, and rolling updates against `node-4` |
| `./lab.sh nodes strict\|sandbox` | Restarts data nodes in `strict` (bricks only) or `sandbox` (raw fragments for `/lab/`) |
| `./lab.sh studio` / `ui` | Drives `dtpipe studio` or coordinator pages in headless Chrome (screenshots in `.state/`) |
| `./lab.sh seed` | Rebuilds databases (`LAB_SCALE=5` multiplies row counts) |
| `./lab.sh logs` | Tails all logs |
| `./lab.sh down` / `reset` | Stops all lab processes / also deletes `.state/` |

Environment overrides: `LAB_PORT` (default `5180`), `LAB_IDP_PORT` (`5190`), `DTPIPE` (binary
path), `LAB_REPLICAS="node-4=2,runner-1=2"`, `LAB_NODE_SANDBOX=1`, `LAB_SCALE=5`. All local state
lives under `.state/`.

## The compose stack

Prerequisites: Docker with Compose and port `80` free (or `LAB_STACK_HTTP_PORT`). The stack
builds Linux binaries inside the containers, so `./build.sh` is only needed before `stack smoke`.

```bash
cd distributed-lab
./lab.sh stack up                   # build images, seed nodes on first start, start stack
open http://lab.localtest.me        # landing page with links, health, and test accounts
./lab.sh stack smoke                # run all smoke checks against the stack
./lab.sh stack smoke keys           # test key-based node and person auth
./lab.sh stack smoke e2e            # test sealed data plane (requires LAB_STACK_E2E=1 on up)
./lab.sh stack restart-check [restore|restore-alone]
./lab.sh stack failover-check       # kill active coordinator and verify passive standby takeover
./lab.sh stack down                 # stop containers; data stays in .stack/
```

| Directory | Service | Holds |
|:---|:---|:---|
| `.stack/idp/` | `idp` | Signing key (`signing-key.pem`) |
| `.stack/coordinator/` | `coordinator` | Library clone, scratch files, and SQLite DB when `LAB_STACK_STORE=sqlite` |
| `.stack/library.git/` | `coordinator` | Bare Git remote created on first start |
| `.stack/postgres/` | `postgres` | One database per service: the coordinator's (unless `LAB_STACK_STORE=sqlite`) and the lake catalog's |
| `.stack/lake-store/` | `lake-store` | The files of the Iceberg tables: SeaweedFS's S3 store |
| `.stack/node-N/` | `node-N` | Seeded database and fragment state |
| `.stack/e2e/` | nodes & runner | Shared E2E key when `LAB_STACK_EGRESS` / `LAB_STACK_E2E=1` is set |

- **Routing:** Caddy listens on port `80` (`LAB_STACK_HTTP_PORT` overrides it) and routes
  `coordinator.localtest.me`, `idp.localtest.me`, `lab.localtest.me`, `lake.localtest.me` and
  `lake-store.localtest.me`. Nodes connect directly to `http://coordinator:8080` and
  `http://lake:8181`.
- **The lake:** Lakekeeper is the Iceberg REST catalog, SeaweedFS the S3 store of its files, and the
  IdP issues the catalog's tokens (client `lake-client`). `up` creates the catalog's database and its
  warehouse, `lakehouse`. `LAB_LAKE_SECRET` sets the store's secret, `lake-lab-secret` by default; set
  it before the first `up`, since the warehouse keeps the one it was created with.
- **Store selection:** PostgreSQL is the default; set `LAB_STACK_STORE=sqlite` on a clean `.stack/`
  to test SQLite (delete `.stack/` before switching stores).
- **Sealing:** `LAB_STACK_E2E=1 ./lab.sh stack up` generates `.stack/e2e/e2e.key` and seals every
  node and runner.
- **Linux replay:** On a Linux Docker host, `tools/linux_replay.sh [postgresql|sqlite|uid]` tests
  both stores and bind-mount UID behavior.

## The nodes

| Node | Group | Database | Holds |
|:---|:---|:---|:---|
| `node-1` | `crm` | SQLite `crm.sqlite` | `customers` (20,000), `clients` (filled by `tools/clients_feed.sh`) |
| `node-2` | `sales` | DuckDB `sales.duckdb` | `orders` (300,000, current year) |
| `node-3` | `catalog` | SQLite `catalog.sqlite` | `products` (500), `legacy_orders` (100,000); `clients-business.sqlite` and `clients-individual.sqlite`, written by the clients pipelines |
| `node-4` | `warehouse` | DuckDB `warehouse.duckdb`; Iceberg tables in `lake/`, or in the stack's `lake` service | Target populated by the pipelines |
| `runner-1` | `runner` | none | Intermediate steps (`--sql`, joins, transforms) |

Each data node loads its bricks from `nodes/<node>.json` and receives its database path via an
environment variable (`LAB_CRM_DB`, etc.). `seed/seed.sh` builds deterministic fixtures with
`dtpipe`. `runner-1` runs `dtpipe node --runner`.

## Test accounts and `Lab.Idp`

`Lab.Idp` issues `client_credentials` tokens for services listed in `idp-clients.json` and
`authorization_code` + PKCE logins for browsers (`coordinator-ui`).

| Account | Password | Role |
|:---|:---|:---|
| `labadmin` | `labadminpwd` | Admin (full access, including **Access** and `/lab/`) |
| `labdesigner` | `labdesignerpwd` | Designer (library, deploy, run) |
| `labreader` | `labreaderpwd` | Reader (read-only) |

Any other alphanumeric name signs in with `<name>pwd` and holds no role. Verify IdP discovery and
flows with `python3 tools/idp_check.py`.

| `Idp__*` setting | Default |
|:---|:---|
| `Issuer` | `http://localhost:5190/` (`lab.sh` passes `http://127.0.0.1:5190`) |
| `ClientsFile` | `clients.json` (`idp-clients.json` in the lab) |
| `SigningKeyFile` | `.state/signing-key.pem` (generated on first start) |
| `EmailDomain` / `Audience` / `AccessTokenLifetimeSeconds` | `dtpipe.test` / `dtpipe-coordinator` / `43200` |

## Lab view scenarios (`/lab/`)

Requires `sandbox` node mode (`./lab.sh nodes sandbox` or `LAB_NODE_SANDBOX=1`):

| Pipeline | Demonstrates | Try |
|:---|:---|:---|
| `01-customers-anonymized` | Read (`node-1`) → anonymize (`runner`) → write (`node-4`) | Move `customers` to `node-1` to observe brick-only refusal |
| `02-revenue-by-country` | Three-source join on `runner-1` | Move `revenue` to `node-3` to observe join refusal |
| `03-order-history` | `--merge` across DuckDB and SQLite on `runner-1` | Inspect shared-schema casts in source queries |
| `04-slow-sensor-stream` | 30-second throttled stream | Kill a fragment mid-run or cancel |

Jobs in `pipelines/` use `# lab-place: unit=node` for preloading `/lab/` and `# lab-check: <SQL>`
for `smoke.py` witness comparison.

## Example: an Iceberg table, read by another engine

`orders-lake` (`library-seed/`) upserts the billable orders of `node-2` into the Iceberg table
`sales.orders`, through the brick `node-4/orders-lake`. On the stack, the lake's catalog serves it to
any engine of this machine, dtpipe included:

```bash
dtpipe -i iceberg:sales.orders \
  --iceberg-catalog http://lake.localtest.me/catalog --iceberg-warehouse lakehouse \
  --iceberg-oauth-uri http://idp.localtest.me/connect/token \
  --iceberg-credential lake-client:lake-client-lab-secret \
  --s3-endpoint http://lake-store.localtest.me --s3-access-key lab-lake --s3-secret-key lake-lab-secret \
  -o orders.parquet
```

Any Iceberg engine reads it the same way. The catalog hands out short-lived keys of the store, so DuckDB
needs none of its own:

```sql
INSTALL iceberg; LOAD iceberg;
CREATE SECRET lake (TYPE iceberg, CLIENT_ID 'lake-client', CLIENT_SECRET 'lake-client-lab-secret',
    OAUTH2_SCOPE 'catalog', OAUTH2_SERVER_URI 'http://idp.localtest.me/connect/token');
ATTACH 'lakehouse' AS lake (TYPE iceberg, ENDPOINT 'http://lake.localtest.me/catalog', SECRET lake);
SELECT count(*) FROM lake.sales.orders;
```

On the local lab the same brick writes the directory `.state/node-4/lake`, which needs no server:
`--iceberg-catalog .state/node-4/lake` alone. A `.stack/` or a `.state/` made before this pipeline
does not hold it, since a library takes its seed once: publish `library-seed/orders-lake.yaml` from
`dtpipe studio`, or start from an empty directory.

## Example: incremental clients, one parameter, two bases

`clients-business` and `clients-individual` (`library-seed/`) read the one source brick
`node-1/clients-by-type`, which takes `client_type` at the launch and filters `client_number` past the
coordinator's cursor, and write the bricks `node-3/clients-business` and `node-3/clients-individual`
(SQLite, upserted on `client_number`, cursor on it). The source brick's default is `business`, so a launch
of the other pipeline names its type; a launch whose type differs from the one the cursor was kept
under is refused by name.

```bash
cd distributed-lab                           # LAB_TARGET=local for the local lab (default: the stack)
./lab.sh stack up                            # a lab already running takes the new nodes' files with --build (stack up does)
tools/clients_feed.sh                        # every 5 s, 1..100 new clients of each type (Ctrl-C to stop)
python3 tools/clients_demo.py publish        # once: save both pipelines into the library and arm them
python3 tools/clients_demo.py run            # launch both: only the clients added since the last run cross
tools/clients_feed.sh counts                 # the source against the two bases
```

A library that already holds pipelines takes no new seed, hence `publish`; a fresh lab has the two
pipelines from the start. The feed creates the table on its first tick, so run it before `publish`.

## Lab limits

- Tested on macOS and Linux containers (`lab.sh` requires `bash`); not tested on Windows.
- `failover-check` leaves the stack running on `coordinator-standby`; run `stack down` then
  `stack up` to reset.
- One run executes at a time per data node; concurrent runs sharing no data node run in parallel.

---

See [Distributed pipelines](../docs/distributed.md),
[Deploying the coordinator and runner](../docs/deploy/README.md), and
[REFERENCE.md](../REFERENCE.md#distributed-pipeline).
