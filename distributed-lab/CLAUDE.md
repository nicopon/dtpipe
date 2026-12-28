# distributed-lab

Mechanics for editing the lab. What it is and how to run it: `README.md`. The coordinator it runs
is `Lab.Coordinator`, a host of the product's server, `src/DtPipe.Coordinator.Server` (its rules: that
project's `CLAUDE.md`); the nodes are `src/DtPipe.PipelineNode.Hosting` hosts
(`src/DtPipe.PipelineNode.Hosting/CLAUDE.md`).

- **The lab uses dtpipe, it never changes it.** Nothing in `DtPipe.sln` moves for the lab. It
  reaches the engine through the binary (`--export-job`, `--job`, `inspect`, `--dry-run`)
  and hosts the distributed family (`src/DtPipe.Coordinator*`, `src/DtPipe.PipelineNode*`) as a
  consumer: product code a lab need may shape, never code written for the lab alone. A need of the
  engine is reported to the user, not patched in. `[unchecked]`
- **The stack's coordinator keeps its state in PostgreSQL, the local lab's in SQLite.** The stack's `postgres` service holds one database per
  service, the coordinator's and the lake catalog's, and keeps its data in `.stack/postgres`, its own directory like every service's.
  `compose()` in `lab.sh` gives the coordinator `Coordinator__Store` and `Coordinator__ConnectionString` through the environment
  (`LAB_STACK_CONNECTION`, the password `LAB_POSTGRES_SECRET`), never as an argument. `LAB_STACK_STORE=sqlite` empties the connection string
  and keeps the coordinator's state in `.stack/coordinator`; the service still runs, for the lake. A stack is made on one store; purge
  `.stack/` to change it. The local lab's coordinator keeps its
  database in `.state/`, which `lab.sh reset` takes with it, so `tools/campaign.py` restarts the coordinator on the same state and a
  throw-away `LAB_STATE` has a state of its own. `Coordinator:Initialize` is true here only: a lab begins where its store holds nothing.
  `[local: lab.sh up, lab.sh stack up|smoke on PostgreSQL and, at its trigger, SQLite, tools/campaign.py F4]`
- **The lab's library is pushed to a bare repository beside its state.** `exec-coordinator` creates `.state/library.git` when it is missing
  (`git init --bare`, nothing of the server) and passes it as `Coordinator:Library:Remote:Url`, so `tools/campaign.py` restarts the coordinator on the
  same remote and `lab.sh reset` takes it with the state. The stack's coordinator mounts `.stack/library.git` for the same purpose and its
  entrypoint (`docker/coordinator-entrypoint.sh`) creates the repository on first start, as a node seeds its own database. The remote is the one
  directory the stack adds beside a service's own: it stands for a git server a deployment would run, and only the coordinator mounts it. `[local: lab.sh up, lab.sh stack up, smoke.py library]`
  `[local: lab.sh stack restart-check restore-alone — the local copy is the only one]`
- **The bench is the lab's coordinator's, never the server's.** `Lab.Coordinator` adds the product's server, declares the
  Lab view (`wwwroot/lab/`, served beside the server's pages) as an admin view, and maps on the server's admin group
  (`LabModeEndpoints`) the scenario catalog (`PipelineCatalog`, from `Lab:Scenarios`), planning by hand (`/api/plan`,
  `/api/deploy`, in `PlanMode.Manual`) and fault injection (`/api/fragments/{name}/kill`, over `DeploymentManager.KillAsync`).
  A route or a page only the bench needs goes there, never under `src/`. `[CI: validate_distributed_boundary.sh]`
  `[local: smoke.py lab, sandbox, rights; ui_check.py]`
- **The lab runs its own coordinator, on its own seeds.** `lab.sh exec-coordinator` is the one
  way the coordinator starts, for `lab.sh` and `tools/campaign.py`: `Lab.Coordinator`, the scenarios
  in `pipelines/`, the library from `library-seed/`, the rights from `rights-seed.json`, the state in
  `.state/`. A lab scenario, brick or pipeline is named under `distributed-lab/` only.
  `[CI: validate_distributed_boundary.sh]`
- **Lab tools sign in as people, through the IdP.** `tools/lab_session.py` follows the real flow
  (login form, code back to `/signin-oidc`) and sends the CSRF header; where the coordinator shows its key form first (the
  stack), it takes the IdP's link beside it (`/account/login/idp`); every tool reaches `/api`
  through it (`smoke.call`, `ui_check.py`, `nodes_report.py`, `lab.sh`). `ui_check.py` also signs its
  browser in through the IdP's form, so the flow a person follows runs on every pass. `lab.sh exec-coordinator` lists `labadmin`, `labdesigner` and
  `labreader` (`@dtpipe.test`) in the three roles; any other `{user}` / `{user}pwd` signs in with
  none. `[local: smoke.py rights — roles and sessions]`
- **Sandbox is a lab node's own switch.** `LAB_NODE_SANDBOX=1` (or `true`) in `Lab.NodeHost`'s
  environment registers a fragment gate that accepts any reader or writer, the Lab view's mode; `lab.sh nodes
  strict|sandbox` restarts the hosts in a mode, and `lab.sh smoke` does so per pass. The runner
  runs any fragment in both. `[local: smoke.py bricks, sandbox]`
- **A library seed names its bricks by reference, and the scenarios of `pipelines/` stay text.** A seed reads `input: brick:<node>/<brick>`
  and writes `output: brick:<node>/<brick>` with `from`; its `.bindings.json` keeps the mode and no pin, which the arming writes. The engine
  never reads `brick:`, so the witness of `smoke.py` runs a seed with the branch its node declares: `tools/lab_bricks.py` reads it from
  `nodes/*.json`, never from the coordinator. A scenario of `pipelines/` is a plain job with a placement chosen by hand, which a
  reference cannot take, so it runs on sandbox nodes as written. A strict probe through `/api/deploy` names the bricks by id (`bricks`).
  `[local: smoke.py lab, library, bricks, sandbox]`
- **The lake is node-4's, a directory on the local lab and the service `lake` on the stack.** The brick `orders-lake` is one text for
  both: `nodes/node-4.json` names `LAB_LAKE` a dataset, a directory of the node, and how a server is reached as `settings`, empty unless the
  host's environment gives them (`Lab.NodeHost`), and an empty option counts as none. `compose.yaml` gives them to `node-4` alone.
  `smoke.py`'s witness always writes a directory of its own, and a check that names a table (`iceberg:<table> | <query>`) reads it from
  both lakes, the stack's through the proxy: an S3 signature covers the host's name, so the proxy must keep it. No node and no
  check holds a key of the store: the catalog hands out temporary ones, and a key given to a node
  would hide a fault of that path.
  `[local: smoke.py library, on both labs]`
- **On the stack, one component per role of the lake**: `lake` (Lakekeeper) is the only catalog, `lake-store` (SeaweedFS) is the S3 store and
  its STS and nothing else, `Lab.Idp` issues the tokens, `postgres` holds the catalog's database. Never turn SeaweedFS's own catalog on
  beside it: two catalogs over one store each think they own its tables. The warehouse names the store by the proxy's address, since the
  catalog hands that address to every engine, in the stack and on this machine. `lake-client` (`idp-clients.json`) has the audience
  `lake`, so the coordinator refuses its token and the lake a node's; the IdP knows the scope `catalog` because every Iceberg client asks for it.
  The one-shot services (`lake-database`, `lake-schema`, `lake-warehouse`) run at every `up`: each stays a no-op once done, and
  another service depends on each, or `up --wait` takes its exit for a failure. The catalog's image is pinned by version and digest: its
  schema only migrates forward. `[local: lab.sh stack up, twice; smoke.py library]` `[unchecked: the audiences]`
- **`monitor-1` is the lab's supervisor**: a client of `idp-clients.json` and an identity of kind `monitor` in
  `rights-seed.json`, which reads `/health` and nothing else. A stack keeps its rights (in its store) across restarts, so
  `smoke.py` adds the identity through `POST /api/rights/identities` when the rights predate the seed.
  It arms `customers-mirror` for the check and undeploys it. `[local: smoke.py bricks - health, ui_check.py]`
- **`launcher-1` is the lab's scheduler**: a client of `idp-clients.json` and an identity of kind `launcher` in
  `rights-seed.json` that lists `customers-mirror`, which starts its runs through `POST /service/runs` and reads them, and nothing
  else. `smoke.py bricks` creates the identity, or completes its list, when the rights predate the seed; it launches twice with one
  key and expects one run. `[local: smoke.py bricks - a service launches a run]`
- **A drift case changes its source in place, in a table of its own.** `smoke.py drift` makes `smoke_probe` in node-1's `crm.sqlite` and
  `probe.jsonl` beside it, which the bricks `probe-table`, `probe-protected` and `probe-events` read, publishes `smoke-drift` over one of
  them into `node-4/drift-probe`, and drops the table, the file, the pipeline and the target whether the case passes or fails. The
  file stays because the other bricks of node-1 read it; one replaced under a running node is read anew at the next read. Every column carries a mark
  of its case, so each pin is new to the coordinator and nothing observed by an earlier play answers for it. Only a pipeline of
  the library is observed and held, so no case goes through `/api/deploy`. `[local: smoke.py drift]`
- **The host the rights do not know is launched by one module.** `tools/enroll_host.py` (`UnknownHost`) starts it, as a process of the
  node host on the local lab and a throwaway container of the stack's node image on the stack, for `smoke.py rights` (enrollment, on both) and
  `ui_check.py` (the local lab's "Waiting for approval" card, whose proposed name and description are HTML and must show as text). `forget` takes it
  out of the queue, which keeps a host that is gone for a day. `[local: smoke.py rights - enrollment, ui_check.py]`
- **Lab nodes are disposable hosts of `DtPipe.PipelineNode.Hosting`.** `Lab.NodeHost` reads
  `nodes/<node>.json` into `AddDtPipeNode`; a node file whose `role` is `runner` starts
  `dtpipe node --runner` instead, configured through its environment. `lab.sh exec-node` is
  the one way a node starts, for `lab.sh` and `tools/campaign.py`. `smoke.py` reads the warehouse and its witness reads the databases
  `seed.sh` wrote, located from the node files, never from the coordinator. Every lab node also enables
  fault injection (`FaultInjection` in `Lab.NodeHost`'s options, `DtPipeNode__FaultInjection` in the
  environment of the runner `lab.sh exec-node` starts and of `runner-1` in `compose.yaml`), so the kill
  route of the lab's coordinator reaches the hosts of a plan. `lab.sh` starts the hosts of `node-1` alone with
  `DtPipeNode__ServeBrickText=true` (`TEXT_NODE`; every other host has the variable removed), so `ui_check.py` reads a
  brick's text there and the refusal that names another node; the stack's `compose.yaml` enables it nowhere.
  Node mechanics: `src/DtPipe.PipelineNode.Hosting/CLAUDE.md`.
  `[local: smoke.py, for the two requests; tools/campaign.py F1 (the data hosts) and F12 (the runner `lab.sh` starts), named;
  ui_check.py brick text]`
  `[unchecked: runner-1 of compose.yaml enabling it]`
- **The lab is stopped only when nothing of it runs.** A process of the lab is one whose command line names
  the state directory (`.state/`, or `LAB_STATE`). `lab.sh down` stops the processes the pid files name, then
  every other one, and answers "Lab stopped" only when none is left; otherwise it lists them and fails. `up`
  refuses to start over a process of the lab that no pid file names and that does not descend from one that a
  pid file names (a host's `dtpipe` children are not refused), or, when `lsof` is installed, over a port the
  coordinator or the IdP needs that something else holds; `status` shows those processes, and
  the table of nodes it prints is read from the API. `[local: tools/validate_lab_down.sh, smoke.py rights - lab.sh status]`
- **`LAB_REPLICAS` starts more hosts of one node's identity** (`<node>.r<n>`, `lab.sh`'s header): each
  makes its own working directory and the databases stay shared. `lab.sh down`, `nodes` and `status` also
  take in any replica a pid file records, so a run without the variable that started them stops them; a switch
  of mode without it stops a replica and starts none, so export it to every call. `LAB_NODE_FILE` makes
  `exec-node` read another declaration of the node, which is how `smoke.py replicas` starts a replica at another
  version of a brick. That pass is named only, refuses the compose stack (it starts hosts), and leaves the hosts
  started as the lab starts them. `[local: smoke.py replicas, tools/campaign.py F13]`
- **The IdP's signing key survives an IdP restart.** A node host reuses its cached token until
  shortly before it expires, so `Lab.Idp` reads its key from `.state/idp/signing-key.pem` (generated
  once, readable by its owner only, outside git). `lab.sh idp --Idp:AccessTokenLifetimeSeconds=N`
  restarts it with shorter tokens for trials. `[local: tools/campaign.py S3, S5]`
- **`Lab.Idp` says who, never what.** Its tokens carry a subject, a name and an email; no group,
  role or permission enters a token or the clients file, because what a caller may do belongs to
  the coordinator. A client's `audience` and `refreshTokens` are protocol, not a right. It stands
  alone: no reference to dtpipe, TransportR or the coordinator. `[local: tools/idp_check.py]`
- **`dtpipe-studio` is the studio's client**: native and public, registered at
  `http://127.0.0.1/callback` with no port, so any loopback port is accepted (RFC 8252), never at
  an extra origin; its people's access tokens name the coordinator's audience, and it may refresh
  them. `lab.sh exec-coordinator` names it in `Coordinator:Studio:ClientId`; `coordinator-ui`'s
  tokens name no audience. `lab_session.studio_tokens` signs a person in through it, the code read
  off the redirect to the loopback. Its refresh tokens live in the IdP's memory: an IdP restart
  signs every studio out. `[local: tools/idp_check.py, smoke.py rights — studio bearer]`
- A node's tokens come from the IdP its `Oidc:Authority` names, through the discovery document:
  `lab.sh` starts `Lab.Idp` first and points the coordinator (`--authority`) and every node at it.
  The secrets live in `idp-clients.json` (the IdP) and the node files (the clients), never in the
  rights document. `[local: smoke.py rights]`
- `tools/campaign.py` plays a fixed matrix of faults (a killed child or host, a cancellation, a
  coordinator restart, network faults through toxiproxy, revoked rights, rapid cycles; F6g, a node's
  groups changed under a run, F12, a runner host's child killed while it starts another run's, and F13, the
  replica of node-4 that executes a fragment killed (the lab started with `LAB_REPLICAS=node-4=2`), are
  outside the matrix and played only when named, and naming a cell plays only the cells named) against the
  running lab and judges every trial on the same invariants: it ends, the verdict is right, nothing
  is left running, the lab still runs a reference pipeline. It needs the lab seeded with
  `LAB_SCALE=60` (shorter runs end before a timed fault reaches them), strict nodes, and the
  toxiproxy binaries (`TOXIPROXY_DIR`) for the network cells. Its security cells call the coordinator as a
  peer would (`campaign_security.py`: a SignalR client over long polling for the node channel, a client registration over
  TransportR's HTTP control plane); S3 and S5 restart the IdP
  with shorter tokens through `lab.sh idp`, check the lifetime it now issues, and restart the hosts
  themselves (`lab.sh nodes` leaves hosts already in their mode, and their tokens, alone). Every
  wait for the hosts names the ones still offline, so a reference check that reads the warehouse
  through node-4 never fails for a node-4 not yet back. It records, it never fixes. It starts only on a bench it can judge
  (`campaign_bench.py`): only the lab's own processes, a machine with no build, test run or TransportR
  process, every armed deployment binding only nodes the rights give an identity, and every host's binary
  (`--dtpipe` for a data node, `DtPipeNode__DtPipe` in its environment for the runner) starting and
  reporting the full hash of the frozen commit with a clean tracked tree. Every call retried on `EADDRINUSE`/`EADDRNOTAVAIL` and every port-exhaustion line
  in the lab's logs is counted into the trial's `I7`, never absorbed. `[local: tools/campaign.py with
  CAMPAIGN_PREFLIGHT=report prints the checks without refusing]`
- **The compose stack mounts nothing across services.** `compose.yaml` gives each service its own
  directory under `.stack/` (a node its database, the coordinator its state and its library remote, the IdP its key) and
  the runner none: the stack is the proof that the coordinator reads no node's data, so a volume
  shared between two services voids it. The one exception is the coordinator's own: its standby
  (`coordinator-standby`) mounts the library's remote too, as a git server is both instances'. A node seeds its own database on first start
  (`docker/node-entrypoint.sh`, `seed.sh` with its name) and refuses a scale other than the one it
  recorded. `[local: lab.sh stack smoke]`
- **The IdP has one name for browsers and containers.** The proxy carries `idp.localtest.me` as a
  network alias and publishes the same port, so a token names one issuer everywhere; the authority
  stays `http://`, a choice of the lab. `idp-clients.json` registers only the local lab's URIs;
  the stack hands the IdP its coordinator's origin (`Idp:ExtraOrigins`, port included), so any
  `LAB_STACK_HTTP_PORT` works unedited. The coordinator is browsed at `coordinator.localtest.me`,
  never `127.0.0.1` or `localhost`, which the local lab's cookies hold. Nodes reach the coordinator
  directly, never through the proxy. The issuer spells a port only when `LAB_STACK_HTTP_PORT` is set:
  the IdP names itself without a default port, and `dtpipe studio` refuses an authority that differs
  from that name by more than a trailing slash, an explicit `:80` included. `[unchecked]`
- **The lab's images extend the product's, never the other way.** `deploy/Dockerfile` builds the coordinator, the runtime and the
  runtime with `dtpipe`; `compose.yaml` builds each as a service of `scale: 0` and hands it to `docker/Dockerfile` as a named build
  context (`additional_contexts`), where `coordinator-lab` puts `Lab.Coordinator` in place of the product's coordinator and,
  with `node` and `idp`, adds lab content. `runner-1` is the product's `runner`
  target as built. Lab content enters through those three targets or `compose.yaml`'s environment, never `deploy/`. Every .NET
  service runs under `init: true`: dotnet as PID 1 hangs on its own crash, and the nodes start dtpipe children. `[unchecked]`
- **The stack's images are built from the commit HEAD names, and its services run unprivileged.** `compose()` in `lab.sh` sets
  `SOURCE_REVISION` (`${SOURCE_REVISION:-}` in `compose.yaml`: a `:?` would fail `down` and `exec` too; an empty value
  builds images labelled `unknown`, which the `versions` guard refuses), `LAB_UID` and `LAB_GID`. The services that mount a `.stack/` directory (`node-N`, `idp`, `coordinator`,
  `postgres`, `lake-store`) run as that user and with `HOME=/tmp`, so nothing in `.stack/` is owned by root; `lab.sh stack up` creates the directories
  first, as docker would create them as root. The runner mounts nothing; its image starts as root to install the network rules of
  `DTPIPE_EGRESS_ALLOW`, which `compose.yaml` sets to Docker's local pools, and its `dtpipe` runs as 1654 with no capability. A throwaway container
  of the stack (the enrollment check) runs as the invoking user too. `smoke.py bricks - versions` requires every node's `dtpipe` and
  the revision label of the coordinator, runner and node images to be HEAD; a tree that is dirty at the same HEAD is not seen.
  `[local: lab.sh stack smoke]` `[unchecked: Docker on Linux, where a bind mount keeps its owner]`
- **`tools/campaign.py` runs on the local lab only.** It tests the engine under faults; the stack is the check of the image and of its state
  (`smoke`, `restart-check`), and `tools/linux_replay.sh` the replay of both on a Linux Docker host, where a bind mount keeps its owner and
  a volume can belong to another uid. `[unchecked: the replay on a Linux host]`
- **The stack is a target of the lab's checks, never a second set.** `lab.sh stack smoke`
  runs `smoke.py` against `STACK_URL`; the page checks (`ui_check.py`, `studio_check.py`) run on the local lab only;
  `LAB_TARGET=stack` is the only switch, read where the stack differs (the library directory, the
  coordinator's log, the enrollment host, the revision each node's own binary and image must carry). A new check that
  starts a process or reads a path of the local lab takes its stack form there too.
  `[local: lab.sh stack smoke]`
- **`smoke.py keys` is played only when named, on a coordinator that exchanges keys** (its metadata's `dtpipe_auth` names `key`):
  the stack, whose coordinator sets `Coordinator:Auth:AllowHttpKeys` beside the IdP; the local lab has no `PublicUrl`, so no key
  issuer, and the pass refuses it by name. It makes a node and a person verified by a key, uses and revokes their keys, and removes
  both identities; the key stays in its process. `[local: lab.sh stack smoke keys]`
- **The coordinator's failover is checked on the stack, named only, on PostgreSQL.** `lab.sh stack failover-check` starts
  `coordinator-standby` (the profile `failover`: the lab's coordinator with `Coordinator__Standby=passive`, a state directory of
  its own, the network alias `coordinator`, so the nodes and the proxy reach whichever instance serves), checks that it answers
  `/healthz` 503 while the first holds the database, kills the first, waits for the standby's `/healthz` and runs `smoke` with
  `LAB_COORDINATOR_SERVICE=coordinator-standby`, the service whose log `smoke.py` reads. The stack is left on the standby:
  `down`, then `up`, puts it back. `[local: lab.sh stack failover-check]`
- **The coordinator's restart is checked on the stack, named only.** `lab.sh stack restart-check [restore|restore-alone]` runs `smoke.py restart`:
  a rights edit, a library save, an armed pipeline, a run and a session cookie are recorded, the container is stopped and started (`restore`: on
  a copy of its state directory put back, as `docs/deploy/storage-and-ha.md` describes a backup; `restore-alone`: with the library's remote emptied too), and
  each is read back with the cookie sent as it was, never signed in again. On PostgreSQL the database stays in its service, whose backup is the
  database's own, so `restore` puts back the state directory alone. The stack keeps `Coordinator:Initialize` true, so a store that lost
  its state would begin again in silence: the guard compares values and fails then. A run asked in the gap between a host announcing and its data
  plane client registering is refused by name and asked again. `[local: lab.sh stack restart-check, on PostgreSQL and, at its trigger, SQLite]`
- Verify a change with `./lab.sh smoke`, a page change with `./lab.sh ui` too, and a change to what
  `dtpipe studio` calls with `./lab.sh studio` (`tools/studio_check.py`, outside CI); one that touches
  the images, `compose.yaml` or a check's stack form with `./lab.sh stack smoke` as well, on the stores
  `.claude/rules/distributed-pipelines.md` names. The page checks
  drive headless Chrome over the DevTools protocol (`tools/cdp.py`), because Chrome's own
  `--screenshot` stops the page before its fetches finish. `tools/cdp.py` also clicks and drags with the mouse.
