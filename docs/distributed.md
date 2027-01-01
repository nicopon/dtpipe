# Distributed pipelines

[← Documentation](README.md)

A distributed pipeline runs one pipeline across several hosts, streaming rows between them.

| Piece | What it does |
|:---|:---|
| **Coordinator** | Keeps the library of pipelines and the rights, decides which host runs each part, starts each run and gives it one verdict |
| **Node** | A host next to its own data. It offers **bricks**: reads and writes its owner declared on that data, so the coordinator never holds a connection string |
| **Runner** | A node with no data. It runs the steps between the bricks: a join, a SQL query, an anonymization |

A node is `dtpipe node`, or a .NET host calling `AddDtPipeNode`
([a service as a node](dotnet.md#a-service-as-a-node)). The coordinator and the runner ship as
container images.

- Try it step by step: [Your first distributed pipeline](guides/distributed-first-pipeline.md)
- Deploy for real: [Deploying the coordinator and runner](deploy/README.md)
- Four-node demo with injected faults: [The distributed lab](../distributed-lab/README.md)

## How a run happens

The pipeline of [the walkthrough](guides/distributed-first-pipeline.md), shortened, reads a brick
of the node `shop`, counts on a runner, and writes back through another brick of `shop`:

```yaml
orders:
  input: brick:shop/orders          # a brick of shop: runs on shop
by-country:
  from: orders                      # a step: runs on a runner
  provider-options:
    sql:
      query: SELECT Country, COUNT(*) AS Orders FROM orders GROUP BY Country
write:
  from: by-country
  output: brick:shop/report         # a brick of shop: runs on shop
```

```text
 shop                            coordinator                     runner-1
 orders  ─────── rows ──────────▶    hub    ─────── rows ───────▶ by-country
 write   ◀────── rows ───────────    hub    ◀────── rows ──────── by-country
   └─▶ report
```

1. **Deploy** cuts the pipeline into one **fragment** per node, named `<pipeline>@<node>`: each
   brick goes to its node, every other step to a runner. Here, the fragment on `shop` holds
   `orders` and `write`, and the one on `runner-1` holds `by-country`.
2. Before anything runs, Deploy checks that each node is connected and still offers its bricks,
   that the flow matrix allows each edge, and that both ends of each edge seal alike. It then
   **arms** that version of the pipeline. A refusal names what failed.
3. **Run** on the library page, or a launcher's request, starts the armed version. A node may run
   on several hosts, its replicas: the coordinator picks one connected replica for each fragment,
   starts the fragments and opens the edges between them.
4. Rows cross the coordinator's hub from one fragment to the next: hosts never reach each other.
5. The run gives one verdict. The **Runs** page shows where each fragment ran and the rows of each
   edge. A host lost mid-run ends the run: no fragment resumes elsewhere.

A version published to the library runs only once it is deployed.

To update a node without a gap, start its new host, then stop the old one. While both are connected
and offer different bricks, the pages, the previews and the checks of a publication follow the host
that arrived last, and a run goes to one that offers the version it was deployed with.

A runner holds no data: it reads and writes only the steps wired to it. Every source and every
output of a pipeline is therefore a brick. A step that reads or writes through an adapter is
refused at publication, and the studio marks its card as soon as the job uses a brick. A target
no node offers yet becomes a brick of a node that holds it
([Declare the node](guides/distributed-first-pipeline.md#4-declare-the-node)).

## Who may send rows where

- **Hosts.** Every node and runner signs in under an identity of **Access**, with a key or through
  an identity provider. A host the rights do not know waits there until an administrator accepts
  it.
- **Kinds.** A node identity is a data node, or a runner when it is marked **Runner**. A
  **launcher** starts the pipelines it lists, and a **monitor** reads their health and their runs.
- **Groups and the flow matrix.** Each node identity holds groups. The **flow matrix** says which
  group may send rows to which, and an edge opens only if every group of its sender may send to
  every group of its receiver.
- **Through a runner.** A runner is open to every group, but rows keep the groups they were read
  on. Rows read on `data` and written back to `data` through a runner need `data` → `data`.
- **People.** A person is an admin, a designer or a reader, and signs in with a key of **Access** or
  through the identity provider. The matrix judges transfers, not people: a designer previews the
  rows of any brick from the **Nodes** page, and reads its text where the node's host allows it
  ([what leaves a data node](deploy/security.md#what-leaves-a-data-node)).

The rules in full: [REFERENCE.md](../REFERENCE.md#rights-and-identities).

## Bricks and their versions

A brick's version is the hash of its declaration on the node. A check pins the version of each
brick a pipeline uses: publishing from the studio runs one, and so does a first Deploy. The mode of
each reference, chosen on the pipeline's library page, says what a later change does. A new
reference is `compatible`; one the library already holds keeps its mode.

| Mode | When the brick's declaration changed | When the schema it produces changed |
|:---|:---|:---|
| `strict` | The run is refused with `brick-changed` until a check pins the brick again: publish the pipeline from the studio, then Deploy | The run is refused |
| `contract` | The schema decides | The run is refused |
| `compatible` (default) | The schema decides | The run goes ahead if the change is compatible: a widened column passes, a changed type does not |
| `tolerant` | The run goes ahead | The run goes ahead, and the pipeline's health tells the change |

The library keeps, with the version, the schema [contract](guides/preview-and-checkpoints.md) each
brick had when it was checked, in `pipelines/<pipeline>/contracts/<alias>.json`.
`dtpipe contract show` and `dtpipe contract diff` read these files. A brick pinned without one, by
an older coordinator or because its source had no column, runs as before, and its health says
`contract-unpinned`: publish the pipeline, or deploy it again.

For a sink, the modes but `tolerant` are one check: the run goes ahead if the brick still accepts
what the pipeline sends.

A source brick may also declare the schema of what it reads, with `schema-load` and
`schema-load-mode` in its text: see
[Refuse a source that changed](guides/preview-and-checkpoints.md#refuse-a-source-that-changed). Its
node then refuses to read a source that gives another, on every run and every check. The file is
one of the node's, and a relative path starts at the node's working directory. Upgrade the
coordinator and the node before a brick uses these keys: an earlier version refuses the brick.

### When a source moves under its brick

A table can lose a column while its brick keeps its declaration. Each launch, and each read of an
armed pipeline's health, compares what its bricks produce now with the pinned schemas. Nothing else
watches a brick. What a node read counts for 15 minutes (`Health__ContractMaxAge`).

So a launch that follows no reading of the last 15 minutes **runs the source's query twice**: once
for its first row, then for the run. A query that takes minutes to give its first row weighs twice
on its database.

A node gives that first reading 35 seconds. When time runs out, the run goes ahead, and its source
is held to the pinned schema instead. It is refused only where the node cannot hold it: a brick with
steps, a parameter given another value than its default, `column-types`, or a node of an earlier
version. The message says which. Declaring `schema-load` in the brick, as above, lets it run. A
source that answers with an error, and a node that is away, refuse.

| Health says | Meaning | What to do |
|:---|:---|:---|
| `contract-drift`, critical | The schema changed beyond the mode, and launches are refused. The message names the column | Put the source right. If the change is meant, publish the pipeline again, then Deploy |
| `contract-unobserved`, warning | The brick could not be read again. Launches rely on the last reading | Read the message, which is the source's |
| `contract-unobserved`, warning, "in time" | The source took too long to give a row, and no earlier reading counts. Launches go ahead, held to the pinned schema | Make the query's first row faster, or leave it |
| `contract-unobserved`, critical | The source failed or its node is away, and no reading is younger than three times that age: launches are refused | Read the message |
| `contract-unwatched`, info | This brick cannot be watched: its query could modify data, or its source shows no column | Nothing. Runs go ahead |

### When a source moves just before a run

```text
The source of 'orders' no longer has the schema it is held to in mode 'strict', which accepts no
difference: 'segment' new, utf8. If the change is meant, publish the pipeline again, then deploy it.
```

A run hands each source brick the schema its node read last, and the brick is held to it under the
mode of its reference. A source that moved since fails the run with the cause `contract-drift`,
before its first row and before the target is touched. The next launch reads the brick again.

A message that names no mode is about a brick that declares its schema itself, with `schema-load`:
correct it on its node. A node of an earlier version names none either.

- A JSONL file that gains a key, or an XML file an element, fails one run, and the log of its node
  names it. The next run passes if the mode accepts the change.
- These bricks are handed nothing: a `tolerant` one, one that carries steps, one that declares its
  schema or its types, and one that runs with a value other than its parameter's default.
- A node or a `dtpipe` that predates this runs its bricks as before.

## Bricks that hide what they read

The owner of a table decides what leaves it, by the steps a source brick carries. On the node `crm`:

```yaml
customers:
  input: "pg:Host=db;Database=crm"
  provider-options:
    pg:
      query: SELECT * FROM customers
  transformers:
    - type: fake
      mappings: { name: name.fullName }
      options: { seed-column: id }
    - type: null
      mappings: { email: ~ }
    - type: project
      options: { project: "id,name,email,city" }
```

The steps run on `crm`, before any row leaves it. A run, a preview and a check all show the rows
after them, and the schema a pipeline is checked against is the one they produce.

A brick carries only steps that run no code. This lists them; `compute`, `filter` and the others
go in the pipeline, where a runner runs them:

```bash
dtpipe providers --format json | jq -r '.[] | select(.declarative) | .name'
```

Keeping `id` and replacing `name` is **pseudonymization, not anonymization**: whoever holds the
table finds the person again from `id`. Drop or empty each column that names someone, and see
[the limits](guides/anonymization.md#limits).

- Preview the brick from **Nodes** after you declare it. `mask` and `null` stop the run on a column
  the rows do not have, naming it. `fake` and `overwrite` create it, and the real one leaves in
  clear.
- End with `project`: a column added to the table later stays on the node, and a listed column that
  is gone stops the run.
- A mask covers as many characters as its pattern has, and the rest of a longer value leaves in
  clear. An empty pattern, `null` and `overwrite` hide a value of any length.
- `schema-load` still describes the table, before the steps.
- A step takes no `${{param://name}}`: whoever starts a run would choose what is hidden.
- A step that would hide nothing is refused: it sets an option it does not have (`dropp` for
  `drop`), or names no column.
- Only a source carries steps. A brick that writes one is refused.
- `dtpipe node` refuses at start a brick whose steps it may not run, and a .NET host logs it and
  offers the others. Both ask the `dtpipe` they run, so upgrade it with the node.

## Bricks that take a value at launch

A brick declares the values a run may choose, and its text cites them. On the node `shop`:

```yaml
orders-by-region:
  input: "pg:Host=db;Database=shop"
  provider-options:
    pg:
      query: SELECT * FROM orders WHERE region = '${{param://region}}'
  parameters:
    region: { type: enum, values: [EU, US, APAC], default: EU }
```

On the node `lake`, a value can name the file a brick writes:

```yaml
landing:
  output: az://ws/item/Files/LandingZone/orders/${{param://region}}/part.parquet
  parameters:
    region: { type: enum, values: [EU, US, APAC], default: EU }
```

A pipeline that reads `brick:shop/orders-by-region` and writes `brick:lake/landing` takes
`region` once, whatever the number of bricks that declare it. Its library page lists the
parameters with their default and, for a choice, the values on offer. Give a value from there, or
from a service:

```bash
curl -X POST "$COORDINATOR/service/runs" -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"pipelineId": "orders", "parameters": {"region": "US"}}'
```

A run that is given no value uses the default. A value the brick does not admit, or a name no
brick declares, ends the run `refused` and its page says which.

- When the pipeline tracks a cursor, adding `cursor: per-value` to `region` (alike on every brick
  that declares it) gives `EU` and `US` a cursor each:
  [REFERENCE.md](../REFERENCE.md#incremental-loading-in-a-distributed-pipeline).
- A value is public: the pages show it and the run keeps it. A secret stays a `${{NAME}}` variable
  of the node or a `keyring://` reference.
- A brick is checked with its defaults when a pipeline is published or deployed, not with the
  value of a run. A `region` that picks a table checks the table of `EU` alone.

Types, refusals and the flag for a job run by hand: [Parameters](guides/parameters.md).

## The studio

`dtpipe studio ./jobs` opens a local visual editor over YAML jobs, with live engine previews that
never write to targets. It needs no coordinator. Connect one (`--coordinator`, or from the page) to
browse node bricks and publish pipelines to the library. Add `--llm-provider` to use
[The agent](guides/agent.md). Details: [REFERENCE.md](../REFERENCE.md#studio-dtpipe-studio).

The agent reads the coordinator you connect from the page, and an AI assistant of your own reads the
one you start `dtpipe mcp --coordinator <address> --key <reference>` with
([MCP server](../REFERENCE.md#model-context-protocol-mcp-server)). Neither writes to it or
publishes, and no model signs in: you establish the connection, and **Publish** stays the page's.

## Sealing the data plane

Rows cross the coordinator's hub in clear unless every node and runner seals them with `--e2e` and
the same `--e2e-key`. Deploy and Run refuse an edge whose two ends are set differently, and name it.
Setup, levels and checks: [Sealing the data plane](deploy/security.md#sealing-the-data-plane).

## Limits

- **One reading of a branch per step:** The plan of a step that reads one branch twice is refused,
  even when the two readings run on two nodes
  ([the rule and the way out](guides/dag.md#the-rules-that-catch-people-out)).
- **Single active coordinator:** State and run history survive restarts, while in-flight runs end as
  errors. On PostgreSQL or SQL Server, a [passive standby](deploy/storage-and-ha.md#passive-standby)
  can wait to take over.
- **Platform support:** The node is tested on Linux, macOS and Windows. The coordinator is tested
  as a local process on macOS and in Linux containers, not on Windows.

---

Settings and CLI reference: [REFERENCE.md](../REFERENCE.md#distributed-pipeline).
