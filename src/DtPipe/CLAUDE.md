# DtPipe (CLI) — parsing, engine and host, options, sample mode, checkpoints, MCP, agent, studio

Mechanics for editing the CLI project. The rules themselves are in the root `CLAUDE.md` and `.claude/rules/engine-invariants.md`; those of MCP
and the agent are in `.claude/rules/mcp-and-agent.md`.

## From args to a DAG

1. `JobService.IsSubcommandName(args[0])` tells a subcommand from a pipeline, and
   `JobService.BuildSubcommand(name)` builds that subcommand alone into `System.CommandLine`. The
   subcommands' names and descriptions live once, in `JobService`'s registry, which help reads
   without constructing a command. `[CI: StartupFastPathTests]`
2. `FlagRegistryFactory.Build(serviceProvider)` assembles a `FlagRegistry` from `[ComponentOption]`
   providers plus stream-processor trigger flags. `PipelineLexer.Parse(args)` → `ParsedPipeline`
   (`BranchSpec[]` with `ReaderArgs` / `PipelineArgs` / `WriterArgs`).
   `PipelineToJobConverter.Convert(parsed, …)` → `(Dictionary<string, JobDefinition>,
   JobDagDefinition)`.
3. Linear: `LinearPipelineService` → `ExportService.RunExportAsync()` → `PipelineExecutor`.

Implicit branch split — exactly two tokens:
- `-i` / `--input` — when an input was already seen in the current branch;
- `--from <alias[,alias...]>` — when a `--from` or `--input` was already seen (the first `--from` in
  a fresh branch stays in it).

Neither `--sql` nor boolean processor flags (`--merge`) split. Each processor declares its trigger
flags via `IStreamTransformerFactory.CliTriggerFlags`.

**A flag is the setting of the branch it stands on and of no other.** `GlobalOptions.LineFlags`, the
default of every branch, holds the global flags and the engine controls of `EngineOverrideFlags.All`
written before the first `-i` or `--from`. A flag of a branch put there too would reach the branches
it reads: a `--limit` on the output would stop its source, with exit 0. `[CI: BranchFlagScopeTests]`

`--job` / `-j` opens no branch: it is a global flag, and the lexer refuses a second one, naming both
files, since a command line runs one job file (a job file itself holds as many branches as it
declares). The file is the source of the branches: `PipelineToJobConverter.ConvertFromJobFile` never
reads the branches of the line, so the lexer refuses, naming it as typed, every flag of a branch given
beside `--job` that `EngineOverrideFlags.All` does not list. That list is what the conversion applies
to the loaded job; a control joins it only when the conversion reads it, never the other way round.
A flag nothing declares is the lexer's to refuse under `--strict-bindings`, on every line: a component's binder sees its own
stage alone, and none of a `--job` line.
`--export-job <file>` serialises the CLI pipeline through `JobFileWriter` and exits without running; a blank file name is refused.
`[CI: PipelineLexerTests]`

`--edges-only` (a global flag, accepted beside `--job`, never a key of the file) is what a node gives a runner's child:
`JobExecutor` refuses, before binding, every input or output of the job that is not `arrow:-` and every place on disk a
branch names (`EdgesOnlyRule`), and after binding every location that is not a named pipe; a file named bare is one of the
working directory, the child's own, and may be bound or hold a `contract-save` (a runner's dry run); the flag reaches the SQL
processor as `BranchChannelContext.EdgesOnly`, which turns DuckDB's external access off, sets its threads and memory from
what the runtime reports of the process's limits (`Environment.ProcessorCount`, `GCMemoryInfo`: a container's quota, which
DuckDB's defaults do not read), locks its configuration and refuses `--duck-init`. An `@file` value and a cursor's state file are refused too (`EdgesOnlyScope`, armed by `Program` before
the conversion resolves a `--job` file and by `JobExecutor`), so a transformer's option reads no file of the host, and no
`IHostInterpolator` (the environment, the keyring) is asked, at a whole value or inside one: a `${{NAME}}` that is neither a
launch value nor a cursor is refused by name, so the job learns nothing of the host's variables, not even which are set.
`[CI: EdgesOnlyRuleTests, DuckDBSqlProcessorEdgesOnlyTests, PipelineLexerTests, CompositeStringContentResolverTests]`

## The engine and its host

`Engine/` (namespace `DtPipe.Engine`) runs a parsed job; `Cli/` hosts it.
`JobService.ExecutePipelineAsync` hands the run to `JobExecutor.ExecuteAsync`, which takes the
one-run gate, applies alias binding, validates, fingerprints the DAG and drives `DagOrchestrator`.
Each branch is a `BranchRun` that `LinearPipelineService` resolves once, binds and hands to
`ExportService`. What a run needs of its process (the interrupt, logging, a choice, a display) it
asks through `IRunHost`, which `JobService` implements: read the interface for its members.

**A channel announces what its branch sends, before any row.** `ChannelAnnouncement` stands in front of
the writer of a branch other branches read and announces, when the writer is initialised, the fields of the
columns it is told: each `PipeColumnInfo` carries the field its batches carry (`StepConformanceTests`), so the
announcement waits for no row, and a branch that sends none has announced all the same. A consumer waits for
the announcement before it reads a row. `[CI: SqlStepAnnouncedTypeTests, MergeTransformerSchemaTests,
MergeAtOpenTests, StepConformanceTests]`

A message is plain text: the orchestrator raises a `DagLogEvent`, the engine calls
`IExportObserver.LogMessage` with a `MessageTone` (Core, `Abstractions/`), and the host picks glyph
and colour and escapes. Never write markup into a message's text, and never render one as markup in
a host: a `[` in a path, a value or an exception message is then read as a tag and throws inside
the branch. `validate_engine_boundary.sh` greps `Engine/` for the three libraries; it does not see
one of their types reached through another assembly's signature.

### The read worker

- **`dtpipe read-worker` is a resident process that runs the reads of a brick, one at a time.** Hidden: it is not a registered
  subcommand, so neither help nor completion lists it, and it has no page in `REFERENCE.md`; a host (the node's) starts it, no
  person does. `Program.Main` takes it before any service is built; `ReadWorker` (`Cli/Worker/`) and `ReadWorkerProtocol`
  (`DtPipe.Jobs`, shared with the host that speaks it) are the whole of it. It writes `{"protocol":1}`, then answers one JSON line per
  request line on stdout, which carries nothing else: a request is `{id, args, directory}` and its answer `{id, exitCode, stderr,
  workingSet}`, `stderr` the last 64 Ki characters the run wrote on the error output. What the run writes on `Console.Out` goes to
  `console.out` in the request's directory; a binary end of a run (`arrow:-`, `csv:-`) is refused, since it writes to the raw
  descriptor the protocol owns, as are `--edges-only`, `node`, `mcp`, `studio` and the worker itself (`ReadWorker.Refusal`: a
  pipeline, `inspect` and `contract` only). A request is exactly `Program.Main(args)` under `SetOut` and `SetError`, set before it:
  `Main`'s encoding setting leaves a writer set by `SetOut`, and `Console.CursorVisible` writes nothing to a pipe. Between requests the
  output goes to the error stream and the input is `TextReader.Null`; stdin's end ends the worker with 0, a line it cannot read with 2.
  **Nothing of a request reaches the next**: parameters travel as `--params`, never the process environment
  (`DTPIPE_PARAMETERS` is read once per process); the logger and the services are rebuilt and closed by each `Main`;
  `CancelKeyPress` is subscribed once per process. Connection pools outlive a request, but `SqliteReader` takes no
  connection from one: a pooled one keeps its file open, and a file replaced or deleted between two requests would be read again as it
  was. SqlClient, Npgsql and MySqlConnector reset
  the session when a connection leaves the pool (documented, default on; no adapter turns it off); ODP.NET does not unless the
  service sets `RESET_STATE`, so it holds only because a read poses no session state: nothing under `Adapters/` or
  `Processors/` issues `ALTER SESSION` or `SET SESSION`. **A read that poses session state, or a pool setting that skips the
  reset, breaks this.**
  `[CI: ReadWorkerTests]` `[unchecked: a driver's reset, read in its documentation; a writer's connection to a SQLite target]`

### The fragment standby

- **`dtpipe fragment-standby <pipe> [--edges-only]` is a single-use pre-warmed fragment process.** Hidden like `read-worker`:
  neither help nor completion lists it. `FragmentStandby` (`Cli/Worker/`) and `FragmentStandbyProtocol` (`DtPipe.Jobs`) connect
  over a dedicated named pipe so stdin and stdout remain reserved for primary `arrow:-` edges. It warms component discovery
  (and DuckDB under `--edges-only`), writes `{"protocol":1}`, reads one `FragmentStandbyLaunch`, creates `RunDirectory`
  (switching the working directory there only under `--edges-only`), arms `RunTempDirectory`, and runs `Program.RunAsync`
  with the launch's cursor override (reported as `DTPIPE_CURSOR_OVERRIDE`) and parameter values. `Program.Main` always arms
  `null` when flags are omitted so ambient `AsyncLocal` scopes never leak into it. A standby that receives no launch (the pipe
  unreachable in time, or closed first) exits 1, never 0, since the host may have claimed it; run-directory errors exit 1 and an
  unreadable launch 2. Both `ReadWorker` and `FragmentStandby` refuse to
  nest either hidden command. `[CI: FragmentStandbyTests]`

## Options

Provider wiring: `ComponentCatalog.Discover` finds every descriptor and factory of the four
component assemblies by its interface, and `Program.cs` wraps each one; a new component needs no
registration. A name taken twice in one category stops the start (`Validate`), and a descriptor
needs a parameterless constructor. It reads public types only, so a component is public
`[CI: ComponentCatalogTests]`; `GetTypes()` would load the library behind each internal type at every
start, which slows every row on arm64 `[unchecked]`. `CliProviderFactory<T>` wraps descriptors; `CliOptionBuilder.GenerateFlagDefsForType`
reflects on `[ComponentOption]`; `FlagBinder.Bind(options, args, registry)` binds at execution.
Options live scoped in `OptionsRegistry`, keyed by type.

`TransformerPipelineBuilder.CollectGroups` is the single source of transformer steps, shared by the
live run and `--export-job`. Consecutive flags of one factory are **one step**, so an option reaches
every trigger value before and after it; a trigger that is not repeatable opens a new step. Two
values for one scalar option in a step are refused unless equal. A flag several factories declare
(`--skip-null`) binds only through the factory in context. Derive each rule from `FlagArity` and the
declared owners, never from a transformer's name. `[CI: OrderedPipelineTests]`
`[local: validate_doc_examples.sh]`

A flag that binds nothing must fail, never exit 0 with no effect. Two causes look identical from
outside — tell them apart first:
- **The component does not own the option**: `PipelineToJobConverter.RejectFlagsThatBindToNothing`
  refuses it and names the options the component accepts.
- **The option is owned but not written**: `OptionBinder.ConvertValue` has no conversion for its
  type. A new option CLR type goes into `ConvertValue` **and** into the sample generator of
  `CliOptionBindingTests`, which fails on a type it cannot sample.

`[CI: CliOptionBindingTests — catalogue-wide]`

## Sample mode — mechanics

- **`ISampleTap`** — an observation point offered each stage's output where `ReportTransform` is
  already called. Read-only; never disposes or retains a `RecordBatch`. Stage 0 is the reader, 1..n
  the transformers in pipeline order. `ReportTransform` takes the same stage number and counts per
  stage, never per transformer name, so two transformers of one type keep their own count.
  `[CI: ProgressReporterTests]`
- **`SampleModeSink`** — takes the batches the chain ends in, as the real writer would, and holds
  the real writer for inspection only: it never initialises it nor forwards a write.
- **`SampleRun`** — the capture, read by both the renderer and the checkpoint store.
- **The sink replaces a writer that leaves the process, never the channel between two branches.**
  `ExportRunState.NeutralisesWriter` reads `WriterFactory.CapabilityKind`, the capability the
  orchestrator routes by: a channel writer is initialised, fed and completed as in the real run, or
  the branch reading it waits on a stream nobody closes. Its sample still keeps the tap and the
  safety gate, and still advances no cursor.
- **`--dry-run N` bounds a source only.** `IStreamReaderFactory.IsSource` is false for a channel
  reader, a processor and a checkpoint; `EffectiveLimit` leaves those at `--limit`, so a one-to-many
  expansion upstream arrives whole. The tap sits behind the bound in every path, direct transfer
  included: the reader stage counts what the run read.
- **A sample refuses what the real run refuses, at the same point.** `PrepareWriterAsync` asks the writer's `IColumnTypeGate`
  (the schema alone), then its `ITargetGate` (the schema against the target as it stands, read and never changed), once each,
  right after the writer is built and before the sink replaces it: a refusal is `ColumnTypeAdvice`'s text and exit 1 on both
  paths. The run plays `--pre-exec` between the two, before anything reads the target, and runs the on-error and finally
  hooks from there on; a sample runs no hook, so it judges a target the hook would change as it stands. A refusal a writer
  judges only in `InitializeAsync` reaches the run alone. `[CI: TargetGateTests, ExportServiceTests]`
- **A sample inspects a target only where the real run does.** `PrepareSampleWriterAsync` reads `InspectTargetAsync` only from a
  writer whose `RequiresTargetInspection` is true; any other target reads as one that does not exist yet. The sample therefore
  judges what the real run judges, and a sink that has already served (a file whose header says text) keeps its verdict.
  `contract check` is such a sample, and sees an `ITargetGate`'s refusal. `[CI: ContractCheckTargetTests, TargetGateTests]`

Sample mode also suppresses `ValidateAndMigrateAsync` (it can CREATE/ALTER the target), **all four
hooks** (SQL on the target connection), the cursor and the metrics file.

### Safety is a read-side problem

A reader can mutate: `DELETE … RETURNING`, `… OUTPUT`, `--duck-init`, an `ATTACH` inside `--sql`.
`--limit` bounds what the client reads, never what the server already destroyed.
`SampleModeSafetyGate` classifies the source's SQL by what it designates: the reader's options and what
a stream processor runs itself (`ISqlBearing`: its query and its `duck-init`), each resolved through
`IStringContentResolver` before it is judged, since the reader and the processor resolve an `@file`,
`${{NAME}}` or `keyring://` only at their open. The gate therefore reads a file or a secret a few
moments before the source would; a value that names a reference it does not resolve is judged as
written. Nothing executes `ISqlDialect.ReadOnlySessionSql`: a sample reports `VerbScanOnly`, and a reader that opens its
session read-only does so itself, in every run.

Never classify writer hooks in a sample: they are already suppressed, so refusing them adds no
safety and trains whoever unlocks the check (`allowDestructive` of `execute-yaml-job`) to do it by
reflex, which unlocks the source side too.

SQL Server returns `null` for `ReadOnlySessionSql`: `ApplicationIntent=ReadOnly` routes to a replica
and does not make a session read-only. The report states which guarantee the run had.

`ExportRunState.RunAsync` reads the verdict (`RefuseSourceThatCouldMutateAsync`) between `ReaderFactory.Create`
and `Reader.OpenAsync`: it needs the SQL of the options and no schema. `PrepareWriterAsync` records the
run's `Enforcement` afterwards (`ReportSampleEnforcement`), since the dialect that answers it is the
writer's and the writer is built after the open. A real run reaches neither.

A real run (`execute-yaml-job`, the studio's run) is checked by `JobSqlSafety` on the **parsed** job,
with the same rule and policy: the SQL of each provider block (a reader's query, a writer's hooks, a
stream processor's text values) and the network reach of each endpoint, never the YAML text, a key, a
comment or a transformer option. A real run executes the writer's hooks, so they are classified there.
The "what is SQL" rule lives once, in `SampleModeSafetyGate.SqlBearingValues`.

`[CI: SampleModeSafetyGateTests, SampleModeDagTests, SampleModeRefusalOrderTests, JobSqlSafetyTests, validate_sample_safety.sh]` `[unchecked: a query that writes
through a function — SELECT my_function() passes a verb scan, hence the server-enforced form]`

## `dtpipe node`

`NodeCommand` is a node whose bricks are the branches of the pipeline grammar, read by the path `--export-job` uses
(`CommandLineJob.Export`), so `-i … --alias a` and the same branch in a `--job` file give the same text and the same version.
`Export` loads a `--job` file without interpolating, as `--export-job` does: a `${{NAME}}`, a `keyring://` alias and a
`${{cursor://|default}}` stay in the announced text, the version and the fragment's job, and only the child resolves them. A value
resolved at start would enter the version and the announcement. `[CI: CommandLineJobTests]` `[CI: PipelineNode.Tests NodeCommandTests]`
System.CommandLine matches the options of the node (`--runner`, `--job`, `--name`, `--coordinator`, `--description`, `--client-secret`,
`--authority`, `--client-id`, `--e2e`, `--e2e-key`) and leaves every other token to the lexer (`TreatUnmatchedTokensAsErrors = false`). `NodeBricks` takes a branch for a brick
only if it reads (`input`) or writes (`output`), never both, never `from`; the alias is the id, a branch without one has none.
`--runner` makes the node a runner (`LaunchSettings.Runner`: `RunAnyFragment()` and a default description): it hosts no data, so any
token left to the lexer is refused by name and no brick is read, while without `--runner` a node with no brick is refused.
`[CI: PipelineNode.Tests NodeCommandTests]`

`KeygenCommand` (`dtpipe keygen <id>`) makes a key through `CoordinatorApi.NewKey`, the one place a key is made: the server's `ClearKey.New`
calls it too, so the shape the coordinator reads and the one the command prints cannot drift. It refuses a client id `ClientIdOfKey`
would not read back, prints nothing else on stdout, and with `--out` creates the file `CreateNew` with mode 0600, never replacing one.
`[CI: KeygenCommandTests]`

- **The CLI reaches the node host through one file.** `Cli/Node/NodeHostEntry.cs` is the only source that names
  `DtPipe.PipelineNode.Launcher`; the method that does is `NoInlining`, so the runtime compiles it, and loads the assembly and
  the transport library behind it, when a node starts. Never name the assembly from another file, never from a constructor or
  from help. `[CI: validate_distributed_boundary.sh, NodeCommandTests]`
- **A secret is a reference.** `--client-secret` takes `keyring://alias`, `${{NAME}}` or `@file` and refuses a value; the
  environment's `DtPipeNode__Oidc__ClientSecret` holds a reference or the value itself, which the host reads. It is resolved once, at start, by
  `CompositeStringContentResolver.Standard`. The host is built without the command line, and a token that names a node setting
  (`DtPipeNode:…`, `DtPipeNode__…`) is refused, so no argument reaches a setting the options do not name. A reference the
  resolver finds nothing for (a variable not set, an alias the keyring lacks) stops the start by its name, never passing for the
  secret, and a file that cannot be read is named by its exception's type, never its path, which may be a key pasted after the
  `@`. `NodeBricks.ReadSecretAsync` is the one reading, which `dtpipe studio --key` shares.
  `[CI: PipelineNode.Tests NodeCommandTests; DtPipe.Tests StudioKeyTests]` `[unchecked: the refusals of an unset variable, an absent alias and an unreadable file]`
- **The end-to-end key is read the same way and belongs to the node.** `--e2e-key` and `DtPipeNode__EndToEndEncryption__PreSharedKey`
  take a reference, resolved once here; a variable that holds no reference (base64, `@path`) is left for the host to read. The
  key goes to the host only through `LaunchSettings`, whose `ToString` prints neither it nor the client secret, and never to a
  message of the channel. A key without the mode is refused by `NodeLauncher`, which sees the configuration the host will read, so
  `--e2e` and `DtPipeNode__EndToEndEncryption__Enabled` agree; the host's own refusal of a key without a mode stays strict. The same
  place warns, once, when the mode is on and no key is given. `[CI: PipelineNode.Tests NodeCommandTests]`
- **A start refused for an option prints only `[ERROR]` lines.** `NodeLauncher` reads the host's options before it runs, which
  binds and validates them, so the host never logs its "Hosting failed to start" trace for an option. A value that does not
  convert to its setting's type prints the setting and the type, never the value: the binder's message repeats it, and a key
  pasted into the wrong setting must not be echoed. Any other failure to start (a state directory that cannot be made) reaches
  the host and keeps that trace; both exit 1. `[CI: PipelineNode.Tests NodeCommandTests]`
- **A brick holds no credential as a value.** Its version is the hash of its text; `JobSecrets` (`DtPipe.Jobs`, the one walk of
  a job for literal secrets, which the studio, its agent and the coordinator share) judges every scalar of the branch as
  written, with its key, and a hit stops the start by naming the branch. Best-effort by
  construction, in both directions (the vocabulary is the one `Sanitize` uses): an unknown key passes, a query comparing a
  column named like a credential is refused. The rule a brick's owner keeps is the reference.
  `[CI: NodeCommandTests — a literal refused, a reference passing, a query]` `[unchecked: a credential under a key the vocabulary does not know]`

## Checkpoints — mechanics

`--checkpoint` tees the columnar stream into the session store; `--from-checkpoint` reads it back.
The key is a hash of the branch prefix's **definition**, never the alias: two pipelines in one
directory cannot collide, and an unchanged prefix is reused. `ExportRunState.ComputeCheckpointKey`
passes what the resolved run knows (component, sanitised connection, query, `EffectiveLimit`,
sampling) and `PipelineOptions.DefinitionFingerprint`, computed by `BranchFingerprint` from the job as
written: transformer configuration, a processor's options and, recursively, the fingerprint of
each branch it reads. A plain `from:` takes its upstream's fingerprint alone, a processor takes
(alias, fingerprint) pairs because its query names them. `JobExecutor` computes the whole DAG
before it starts, since branches run concurrently and an upstream without `--checkpoint` computes
no key. A non-source reader (`IStreamReaderFactory.IsSource`) contributes no connection: its route
is a channel alias. Pass a new part of a branch's definition through the fingerprint, never through
a runtime handoff between branches.

Encryption (AES-GCM) does not buy confidentiality at rest — the key is on the same disk. It buys two
properties of the **store as a whole**: an inert copy, and a purge made reliable by destroying the
key. One cleartext session would void both for every session, retroactively.

**The session's bookkeeping is the run's, and never fails a branch.** The purge of expired sessions, the stamp of
`session.json` and the opt-in notice are done once per run and per session, by the first branch that materialises
(`SessionHousekeeping`, armed by `JobExecutor`), the others waiting for it; a writer of artefacts only makes sure the store
exists (`EnsureExists`). `SessionStore.Update` reads and writes the file as one step per path in the process and writes it
whole through a file it renames; a write that fails is a warning and the branch goes on. Two processes that stamp one session
at once may lose a stamp: nothing locks across them. `[CI: SessionStoreTests, SessionHousekeepingTests, OptInNoticeTests]`
`[unchecked: two processes on Windows]`

**A checkpoint holds what the writer receives.** `PipelineExecutor.ExecuteAsync` tees the batches the
chain ends in, which the writer receives as they are.

`[CI: CheckpointCipherTests, CheckpointKeyTests, CheckpointRoundTripTests; CheckpointKeyIdentityTests
for the caller of `Compute`, BranchFingerprintTests]`
`[local: validate_checkpoint.sh]`

## MCP server and agent

`dtpipe mcp` (STDIO) exposes schema discovery, validation and execution (`execute-yaml-job` is
dry-run by default). Tool table: `REFERENCE.md#model-context-protocol-mcp-server`; options:
`REFERENCE.md#mcp-guardrails-isqlsafetypolicy--iapprovalgate`. The agent (`AgentExecutor`,
`OllamaClient`, `OpenAiClient`) lives under `Cli/Agent/`: a loop over a model and the tools of
`McpToolProvider`, with no command of its own; `dtpipe studio` hosts it
(`src/DtPipe/Cli/Studio/CLAUDE.md`). It names no console and no toolkit: a turn tells its
host through `ITurnView` and `TurnSummaryModel`, and the host shows them. `[CI: validate_agent_boundary.sh]`

The agentic CI (`.github/workflows/agentic-ci.yml`, `tests/agentic/run-all.sh --gate`, which calls
`analyze-traces.sh --gate`) fails on an unhandled MCP error or a failed mission. It is an
integration check driven by a real model, not a regression gate: a red run does not tell a
regression from a bad sample. The unit suite is the authoritative signal for F1–F7.

`dtpipe mcp --coordinator <url> --key <reference>` reads a coordinator. `McpCommand` reads the two flags through
`CoordinatorFlags` (the studio's reading: the key a reference, read once), signs in with the key and reads the catalog before
any hosted service starts, so a coordinator that does not answer or a refused key ends the start with exit 1 and nothing on
stdout, which is the protocol's. It hands the link to `McpCoordinator` (`Serve`), a singleton the tools resolve at each call,
and closes it at the stop. `McpCoordinator` is this host's `ICoordinatorReadHost` and `IBrickJobHost`; with no link signed in
each call that needs one refuses with `McpCoordinator.NoCoordinator`, which tells the model the person restarts the server with
both flags. A job in which a branch references a brick reaches `validate-yaml-job` and `dry-run` through
`DtPipeMcpTools.ValidateBoundAsync` and `SampleBoundAsync`, which the studio's agent calls with its own host: one wording of a
refusal, one floor of rows. Both refuse first, signed in or not, a job whose other branches reach what a runner cannot
(`RunnerReachRefusal`, by `RunnerReach` of `DtPipe.Jobs`): it can be neither published nor run here, so a check that passed it
would vouch for a job that works nowhere. The server lives long, so a catalog that lacks a brick a job or a preview names is read again
(`CoordinatorLink.CatalogHoldingAsync`). A sample's sink brick writes to a folder of its call
(`dtpipe-mcp-<process>-…`, owner-only, deleted when it ends); `McpCoordinator.PurgeSamples` removes at start the folders of a
process that is gone. `execute-yaml-job` refuses such a job by name before anything runs: it runs no distributed job. A
library job that holds a credential as a value is withheld here: nobody watches the server to agree to send it.
`[CI: McpCoordinatorTests, StudioAgentTests, RunnerReachTests]`

**`Cli/Coordinator/` is the coordinator's client, and names neither host.** `CoordinatorLink`, `CoordinatorFlags`,
`CoordinatorReads` (the five read tools, one table both hosts answer through) and `BrickSampling` (a brick job's judgment and
binding) serve `dtpipe studio` and `dtpipe mcp` alike; each host implements `ICoordinatorReadHost` and `IBrickJobHost`. Their
refusals are `CoordinatorRefusal`, a kind and no HTTP status: the studio maps the kind (`StudioHttp.StatusOf`), MCP answers the
message. The studio may name `Cli/Mcp/` (it hosts the agent over its tools); `Cli/Mcp/` never names `Cli/Studio/`. The link's own
rules are in `src/DtPipe/Cli/Studio/CLAUDE.md`. `[CI: validate_coordinator_client_boundary.sh]`

Hardening invariants — fail-closed, non-negotiable:
- **F1 No writing tool is offered** — `McpToolProvider` leaves out every tool marked
  `[WritesToTarget]`. The set is reflected off the attribute, never listed. `dry-run` stays
  unmarked: it runs the real pipeline with the writer neutralised, and the role prompt tells the
  model to call it. The catalogue is not the only guard: `RunPlanningLoopAsync` answers a call to a
  tool it did not offer (compared through `McpToolReflector.Normalise`, so `_` and `-` agree) with
  an unknown-tool error and never dispatches it; the provider checks nothing.
  `[CI: AgentCatalogueTests — whole catalogue; AgentExecutorCatalogueTests — the call]`
- **F2 Guardrails** — `ISqlSafetyPolicy` (destructive verbs / network) + `IApprovalGate`;
  `execute-yaml-job` writes only with `apply` + approval + a clean check, and the agent is never
  offered it (F1).
- **F4 Non-destructive context** — fact cache + `ConversationWindowManager.Compact`, which folds on the
  message count and, once the use the provider reports reaches `AgentOptions.CompactFrom` of `num_ctx`, stays
  folded for the conversation. `AgentExecutor.ContextNotice` tells the person (studio notice, trace `context`),
  and a window nearly full is told even when nothing more can be folded: the provider drops the start of an
  overflowing prompt in silence. `[CI: AgentContextWindowTests, ConversationWindowManagerTests]`
- **F5 Every call of a turn runs** — the calls that run no pipeline in parallel (`Task.WhenAll`), then
  the tools marked `[RunsPipeline]` one at a time, in the order the model emitted them; results keep
  the turn's order. The set is reflected off the attribute, never listed; a tool that only parses,
  validates or reads a source stays unmarked.
  `[CI: AgentParallelToolsTests, AgentCatalogueTests — whole catalogue]`
- **F6 Single YAML path** — the `yamlContent` tool argument is the sole plan source.
- **F7 CI gate** — `tests/agentic/analyze-traces.sh --gate` fails on unhandled MCP errors or a failed
  mission. **Never add a criterion nothing can trigger**: it reads as a guard and guards nothing. The
  authoritative signal for F1, F2 and F4–F7 is the unit suite (`Unit/Cli/Agent*Tests`,
  `Unit/Cli/Mcp*Tests`). `[CI: test-gate-smoke.sh]`

Mandatory MCP directives:
1. Reflect help from `[Description]` / `[ComponentHelp]`; never hardcode it. `[unchecked — nothing
   tests GetGeneralHelp]`
2. Execute in memory via `JobFileParser` + `JobRunner`; no temp files or shell proxies. A brick's sample is
   bound to throwaway files (`BrickSampling.RunBoundAsync`, in a folder of the call), as every sample of one is.
   `[CI: McpCoordinatorTests — the folder is gone after a sample, a dead process's is purged]` `[unchecked: the rest]`
3. Discover tables on `inspect` without a query; give actionable hints on validation errors.
   `[unchecked]`
4. Fail closed: default `apply=false`, reject on ambiguity. `[CI: ExecuteYamlJobGuardrailTests]`

### One run, one report collection

A process runs one pipeline at a time (`.claude/rules/engine-invariants.md`), so a run started beside another waits for
it at `JobExecutor.ExecuteAsync`, behind `JobService.ExecutePipelineAsync`. The agent orders its own runs before they reach that gate
(F5); `dtpipe mcp` relies on the gate alone, since the SDK handles a client's requests concurrently. `JobRunner` is the only caller-facing way to run a resolved job
(MCP's sample and real write, `contract`, the studio): it arms a `RunReports` for the run
through `SampleReportCollector.Begin`, around the whole `ExecutePipelineAsync`, and returns a
`RunOutcome` (exit code, branch failures, reports, checkpoint keys). A caller that answers a model words
a failed run through `RunOutcome.FailureText` alone (the sample and the real write of `execute-yaml-job`
share it; the studio asks it `forPerson`, which gives the cause alone), since a failed branch throws nothing and the console that would show its reason is silenced. `SampleReportCollector` is the
singleton the engine and the observer publish to; it forwards to the collection the calling async flow
armed, branches included, and drops everything when none is armed. Never read it from a caller, and
never arm it from an `async` method that returns before the run ends: the value is gone with the frame.
`dtpipe mcp` serves until it is stopped, so a signal is its only end and it exits 130.

`JobAnalysis` (`Cli/`) is the matching path for a job text: parse, validate, judge the SQL it carries
(`JobSqlSafety`), sample, resolve for a run. MCP and the studio call it; `DtPipeMcpTools` keeps only the tool
surface and the wording written for a model. A refusal that names a tool of this server goes through `JobHints`, so
a caller that has none gets the refusal without the pointer. Never copy a validator into a caller.
`[CI: ConcurrentRunCollectionTests, SampleReportCollectorTests, SampleModeDagTests, McpCommandTests,
ExecuteYamlJobRealRunTests]`

### The session trace

`--agent-trace <path>` (or `$DTPIPE_AGENT_TRACE`) records a session as JSON lines: what the
model was **given** (the role prompt, the tool catalogue as offered), every step, each turn's
verdict, and the person's verdict on a turn (a thumb or a comment). Keep the first two: without them a wrong tool
call cannot be told apart from a tool never offered, or one whose description misled.

Never gate on its verdict: a fail-closed criterion over an LLM loop needs an attributable signal this
file does not provide. Arguments and results pass through `ConnectionStringSanitizer`, which blanks
only the shapes it recognises; the file header says so rather than claiming the file is safe.

To diagnose a failing session: read the trace, verify the claim in the source, run the fix before
publishing it. Look first at what dtpipe tells the model about itself.

## The keyring

`KeyringSecretsManager` keeps `dtpipe secret`'s aliases in one JSON blob. KeySharp raises the same exception for an entry that
does not exist and for one it cannot read, and its error type is not reliable, so nothing decides on the type: a marker file
outside the keyring (`UserStatePaths.Root()/keyring.present`) is written before every save, which it refuses when the file
cannot be written (removed again when the keyring refuses a save that created it, deleted before the entries on `nuke`): a blob
saved without it would read as absent once the keyring is locked. A failed read of the blob with the marker present is unreadable (`KeyringUnreadableException`, no write follows,
since a write would replace every alias with the one being set), without it absent (empty). `ReservedAliases` keeps `studio.`
aliases out of CLI commands and `KeyringInterpolator`. `[CI: KeyringSecretsManagerTests]`

On Linux the backend is `LibSecretBackend`, the system's libsecret through P/Invoke, since KeySharp's native library exists for
linux-x64 only. **It writes KeySharp's entry shape** (schema `dtpipe`, no flags, attributes `service` and `username`): another
shape reads a keyring KeySharp filled as empty, and the next save replaces it. A Secret Service that does not answer is
`KeyringUnavailableException`, never absent nor locked, whatever the marker says. `[CI: KeyringSecretsManagerTests — the
manager]` `[unchecked: the entry shape, which needs a live Secret Service]`

## Studio

`dtpipe studio` (`Cli/Studio/`): its mechanics and the guards of its page are in
`src/DtPipe/Cli/Studio/CLAUDE.md`, loaded when you read a file under it.
