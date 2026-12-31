---
paths:
  - "src/DtPipe/**"
  - "src/DtPipe.Core/**"
  - "src/DtPipe.Jobs/**"
  - "src/DtPipe.Processors/**"
  - "src/Apache.Arrow.*/**"
  - "tests/DtPipe.Tests/**"
---

# Engine invariants

Rules of the engine and its core. The root `CLAUDE.md` holds the rules every task needs.

## Engine-change obligations

- Cover a change to `DagOrchestrator` in `DagOrchestratorTests.cs` and a change to
  `LinearPipelineService` in `OrderedPipelineTests.cs`. Both run without the CLI.
- Run before commit — the three canonical cases:
  1. Linear pipeline (single branch, no memory channel)
  2. Two-branch DAG (independent branches)
  3. DAG with SQL processor (`--from` + `--sql`)
- For a new topology, add a golden definition to `GoldenDagDefinitions.cs` and a round-trip test to
  `JobDagDefinition_JsonTests.cs`.

`[CI: DagOrchestratorTests, ChannelInjectionTests, EngineInvariantsTests, JobDagDefinition_JsonTests
over the golden shapes; PipelineLexerTests, PipelineToJobConverterTests for args → DAG]`
`[unchecked: no test ties CLI arguments to the golden shapes; nothing checks that an engine change
arrives with a test]`

## Performance

Local only. Use the `dtpipe-perf-gate` skill before stating any figure. **Below ~10 % between two
macro runs there is no result.** Update the micro baseline only on the reference machine, for a
deliberate, understood shift.

## No magic conversions in the engine core

Core, Processors and the DAG orchestrator never convert types implicitly to work around an adapter.
On a type mismatch, prefer in order: (1) adapter parameterisation (`--column-types "Id:uuid"`), (2) a
transformer (`--compute`), (3) the SQL processor (`CAST(... AS UUID)`). Forbidden:
- detecting a source format and silently converting in a type mapper or schema factory;
- changing `ArrowTypeMapper` / `PipeColumnInfo` to compensate for an adapter;
- branching in `ExportService` / `PipelineExecutor` / `DagOrchestrator` on adapter identity.

The one form a type travels in (`CanonicalForm`) is no such conversion: a reader applies it to its own batches, by the type
alone, before the engine sees them, and it keeps each value or refuses it.

`[CI: validate_core_boundary.sh — keeps concrete SQL/dialect/cursor classes out of Core]`
`[unchecked: the three bullets]`

Canonical UUID: `FixedSizeBinaryType(16)` + field metadata `ARROW:extension:name = arrow.uuid`,
RFC 4122 big-endian.

## Arrow ↔ CLR mapping: no heuristics

`GetClrType(IArrowType)` / `GetValue(array, i)` are storage-only and never infer semantics
(`FixedSizeBinary` → `byte[]`). Use the metadata-aware `GetClrTypeFromField(Field)` and
`GetValueForField(array, field, i)`, and `GetField(name, clrType, nullable)` instead of
`new Field(...)`. `[unchecked]`

**A cell reads alike cell by cell and column by column.** `ArrowTypeMap.CompileValueReader(array,
field)` is `GetValue`'s switch resolved once per column, for a caller that walks a column; it returns
what `GetValue` returns for every index, null and exceptions included. Change the two together, and
never write a third reading: a per-type copy in a consumer drifts from the map unseen and rounds what
it refuses. A hot path may name a type to read its cell without boxing it, where a measure shows the
cost and a test holds that line to the generic reading over the catalogue.
`[CI: CompileValueReaderTests — every case of the conformance catalogue, whole and sliced;
JsColumnReaderTests, FakeSeedKeyTests — the two hot paths]`

**A cell is written alike by every step.** `ArrowTypeMap.CompileAppender(field)` is the one writing
of a cell from a CLR value, resolved once per column, the mirror of `CompileValueReader`: it takes a
value of the type `GetClrTypeFromField` names or one that widens to it without loss, and refuses any
other with `ArrowValueException` naming the column, never writing null, rounding or parsing a text.
Core's bridges, a reader that builds a column from values and the dynamic serializer write through it.
A step that makes values (`--compute`, `--expand`, `--window-script`, `--fake`) converts them first
by `ProducedValue` (`DtPipe.Transformers`), never in Core. Never write a second appender: copies of
the rule in Core, the serializer and the scripts wrote what the others refused. `[CI: CompileAppenderTests, ComputePathParityTests, FakeTypedColumnTests]`

Representation rules live under their own names in `Apache.Arrow.Serialization/Mapping/`:
`Rfc4122Guid` (byte order) and `TemporalNormalization` (zone-less `DateTime`). **Change both
directions of `TemporalNormalization` together**; never call `new DateTimeOffset(dt)`, which resolves
against the local zone. `[CI: validate_core_boundary.sh]` `[local: validate_temporal.sh]`

`Core/Infrastructure/Arrow/` exposes exactly one DtPipe type: `PipeColumnInfo`. The standalone Arrow
libraries never reference DtPipe.
`[CI: validate_core_boundary.sh]`

## Routing a writer

**The engine carries batches from the reader to the writer, and converts none to rows.** Every reader
hands the engine batches (`IStreamReader.ReadRecordBatchesAsync`), every step runs on them (`IColumnarTransformer`) and
every writer takes them (`IDataWriter.WriteRecordBatchAsync`), so the type system holds the rule. A driver or a
text that takes records gets them inside its writer, each cell read through `ArrowTypeMap.CompileValueReader`.
A sink or a decorator in front of a writer is an `IDataWriter` too, so the sample is the run.
`[CI: WriteConformanceTests]`

## A batch's schema is its arrays

**A consumer reads a batch by its schema, so every batch the engine hands on describes its arrays.**
A step that leaves a column alone hands on its field, one that writes a column gives it the field of
what it wrote, and a channel announces, before any row, the fields of the columns its writer is told:
`PipeColumnInfo` carries the field its batches carry, nullability included. `DeclaredTypeGuard` (Core,
`Infrastructure/Readers/`) refuses a field that does not describe its array (layout, unit, a zone or
none, decimal scale, width), naming the column and what handed it over: at the source, after each
columnar step, and at the entry of a SQL step, where `ReadsAlike` then judges the cells against the
branch's announcement. `--merge` relays batches the engine of each branch has judged, so it has no
guard of its own; a writer's column judges a batch of another field by the value (`TargetConversion`,
`TargetColumnGuard`: `.claude/rules/adapters.md`). `[CI: DeclaredTypeGuardTests, StepConformanceTests, SqlStepAnnouncedTypeTests]`

## A step reads a branch once

**A step two of whose inputs come from one branch is refused before the run, whatever the branches in between**, its
`from` and its `ref` alike. A fan-out feeds its readers batch by batch through bounded channels, and a step may read one
input to its end before another: the channel of the input that waits fills, stops the branch both come from, and the run
never ends. An alias given twice has one channel, which its second reading finds empty, in code 0. Never let such a shape
through because it passes on a few rows, or in one order of its inputs: they fit in the channels.
`RepeatedReading` (`DtPipe.Jobs`) is the one writing of the rule, for the two hosts that see a whole job: `PipelineValidator`
before a run, and the coordinator's planner, since the edges of a plan are such channels and the child of a fragment sees
only its own branches. `[CI: PipelineValidatorTests, validate_dag.sh; Server.Tests PlanRightsTests]` `[unchecked: two steps
that each load first what the other streams]`

## A source is held to the schema its branch declares

**One comparison, of what the reader publishes once open with what `schema-load` declares, before the first row and before the
writer exists**, in a sample as in a run (`ExportRunState.RequireDeclaredSchema`, `DeclaredSchema` over `ContractDiff`). It
describes the source, before any step: never compare it with what the branch delivers, which a contract says. A difference is
refused by its column, never converted, and no provider has a case of its own. A reader that types its source itself reads
under the schema (`IHasSchemaOverride`), publishes as it reads them the columns it cannot give as declared, for the comparison to
name, and refuses a null in a column declared never null, which no Arrow builder does. The schema of a glob is nullable at every
depth, so a declaration of it is too. A program that needs the refusal asks for it as columns (`--schema-refusal`,
`SchemaRefusalFile`) and never parses the error. What a retired option did is refused by name on both surfaces (`RetiredOptions`).
`[CI: DeclaredSchemaTests, PipelineValidatorTests, PipelineLexerTests, JobFileParserTests; PipelineNode.Tests ContractLaunchTests]`

## A file a branch writes is its own

**Two branches that would write one file are refused before the run** (`PipelineValidator`): they run at once and interleave
in it. A state or a contract file takes one path per branch (`BranchPathClaims`); a metrics file tells of one branch and names
none, so a run where several would write theirs is refused whatever the paths.
`[CI: PipelineValidatorTests, CursorStateValidatorTests, validate_options.sh]`

## RecordBatch ownership

**Every `RecordBatch` has exactly one owner. The owner disposes it exactly once, then never touches
it. Ownership moves downstream when a batch is yielded, returned or written.**
- The segment runner disposes its input after the chain, unless the transformer returned the same
  reference (pass-through).
- A transformer returning a **new** batch that reuses an input column **must** wrap it in
  `ArrowOwnership.RetainArray(...)`; without it the output points at freed buffers.
- A reader handing over Arrow IPC batches re-homes them with `ArrowOwnership.TakeOwnership`.
- Fan-out gives each consumer its own batch via `ArrowOwnership.RetainAll`.

`[CI: ArrowOwnershipTests, CDataOwnershipTests]` `[unchecked: a transformer that aliases a column
without retaining it]` Detail: `src/DtPipe.Core/CLAUDE.md`.

## The cursor follows the one column its name tells

**`CursorTrackingDecorator.RankOf` is the one reading of `--cursor`**: the column spelled so, else the one that differs by case
alone, through `ColumnsByName`; none or several is refused. The engine asks it before the pre-hook and the gates, in a sample too.
Never take the first match: the greatest value of another column is kept in code 0, and the next run skips rows or reads them
again. `[CI: CursorColumnTests]`

## The engine formats nothing

**The engine names neither Spectre.Console, System.CommandLine nor Serilog: what it and
`DagOrchestrator` tell a person is plain text, which the host formats.**
`[CI: validate_engine_boundary.sh — a grep of src/DtPipe/Engine/]`
`[unchecked: markup written into a message's text; a host that renders a message as markup]`
Detail: `src/DtPipe/CLAUDE.md`.

## One run at a time per process

**A process runs one pipeline at a time.** `JobExecutor.ExecuteAsync` holds a static gate for the
whole run, and every run reaches it through `JobService.ExecutePipelineAsync` (the command line,
`JobRunner`): a run that finds it held
waits, and one cancelled while it waits returns 130. A run owns state the process holds once (the
channel registry `DagOrchestrator` clears at its start, the console's Ctrl-C); two runs over it
trade rows, and one can still exit 0. **Never start a run from inside a run**: it would wait on
itself. Callers that overlap wait: MCP requests, which the SDK handles concurrently; the agent
issues a turn's runs one after the other (F5). **A DAG returns its verdict only once every branch has
ended**, a failed one included: the gate is never released under a branch that still completes its
channel by alias.
`[CI: ConcurrentRunCollectionTests, DagOrchestratorTests — a failing branch's verdict waits for a slow
sibling]` `[unchecked: an entry that runs the engine without JobExecutor]` Detail: `src/DtPipe/CLAUDE.md`.

**A value of one run is armed for its call chain, never written to the process environment**
(`LaunchValues`, `CursorOverride`, `ParameterOverride`): the environment reaches every branch, every
run beside it and every child. `--cursor-from` and `--params` are armed before the job is read, so a
`--job` file resolves them too; `DTPIPE_CURSOR_OVERRIDE` and `DTPIPE_PARAMETERS`, which a node gives
its child, are read once for the process, under the flag.
`[CI: validate_process_environment.sh, CursorFromTests]`

## Sample mode — there is no second engine

`--dry-run N` is **the real execution over N source rows with the writer neutralised**: same reader,
transformers and segmentation. Never add an analyser beside `PipelineExecutor`; a second
engine disagrees with the real run. The sink takes the batches the real writer would take. Sample
mode suppresses schema migration, all four hooks, the cursor and the metrics file. The
neutralisation aims at writers that leave the process: the channel between two branches carries
its rows as in the real run, and the bound `N` applies to a source reader only
(`IStreamReaderFactory.IsSource`), never to a branch reading another, a processor or a checkpoint.

Safety is a **read-side** problem: a source can mutate (`DELETE … RETURNING`, `--duck-init`,
`ATTACH`). `SampleModeSafetyGate` classifies the resolved source SQL; nothing executes
`ReadOnlySessionSql`. **The verdict is read before the reader opens**: opening it plays the source's own init
(`--duck-init`), so a refusal given after the open reports a statement that already ran. **Never report
a guarantee that is sometimes absent as always there.**

`[CI: SampleModeEquivalenceTests, SampleModeDagTests, SampleModeSafetyGateTests, SampleModeRefusalOrderTests,
validate_single_engine.sh, validate_sample_safety.sh]` Detail: `src/DtPipe/CLAUDE.md`.

## Checkpoints

The key is a hash of the branch prefix's **definition**, never the alias. **Always encrypt, no
opt-out**: one cleartext session voids the store-wide guarantees. `--from-checkpoint` resolves by
capability and **never** through `ComponentSelector`, so a hex key is never read as a prefix.
`[CI: Checkpoint*Tests]` `[local: validate_checkpoint.sh]` Detail: `src/DtPipe/CLAUDE.md`.

## Redaction

Use `ConnectionStringSanitizer.Redact` for anything that *is* a connection string: it parses it and
masks every key not on the safe list (fail-closed). Use `Sanitize` only for prose with no grammar
(best-effort). **No site sits on the other side of that line.** **Never anchor the sensitive-key
pattern on `\b`**: it finds no boundary at `_` or a capital, so `SecretAccessKey` passes. A
coordinator's identity key (`dtp_…`) is a secret by its shape: both entry points mask it under any key
or none, and `CarriesLiteralSecret` refuses a text that holds one. The network trace
(`NetTrace.Redact`) reads that shape from `CoordinatorApi.KeyShape` and judges a parameter's name whole, as the sanitizer does.
`[CI: ConnectionStringSanitizerTests, IdentityKeyShapeTests, PipelineNode.Tests NetTraceTests, validate_secret_redaction.sh]` Detail:
`src/DtPipe.Core/CLAUDE.md`.

## A token nothing resolves is refused

**A `${{…}}` that nothing resolves stops the run by its name**, in `CompositeStringContentResolver`, the one
resolver of a command line and of a job file, and in Core's fallback: left as written, it names a file or a
table and the run succeeds. An interpolator that does not know a token answers `null`; it never hands the
token back. Only a job read as written (`interpolate: false`) and the cursor probe keep it.
**A whole value is a reference by its scheme alone** (`keyring://…`): a bare word is the text the author wrote, and never
goes to the chain, where the environment answers any name.
`[CI: CompositeStringContentResolverTests, InterpolationUnificationTests]` `[local: validate_interpolation.sh]`

**A file a person writes is read through `AuthoredText` (Core) alone**: a job, an `@file`, the values of `--params`, the
job the studio opens. It refuses bytes that are not UTF-8 by the file and the line; `File.ReadAllText` hands on U+FFFD,
with which a filter finds no row in code 0 and the studio saves the job over its own text. Its exception is an
`IOException`: a file that is not text is a file the caller cannot read. `[CI: AuthoredTextTests]` `[unchecked: a new
reading of such a file that calls the framework's]`

## A parameter value is confined by its type
**A value is confined by its type, never by where its token stands.** A type other than `enum`
admits no quote, no statement separator and no end that forms a comment (`--`, `/*`); an `instant`
admits `:`, `+` and a space, so it belongs in a quoted literal, never in a path or a URI: a path takes
a `date`. An `enum` lists the author's own literals. **The position of a
`${{param://…}}` is never judged**: where the author writes it is the author's choice, as with a
literal. **A `${{param://…}}` cites its own branch's declaration**: `ParameterValues.Read` refuses the
job's text before anything is resolved otherwise, and branches that declare one name declare it alike
(`Union`), so the loader arms the job's union once (`ParameterScope`). A declaration may say `cursor: per-value` (an `enum` only) or `cursor: shared`, and two declarations of one name say it alike, absent included. **It fails closed**:
`ParameterInterpolator` throws, naming the parameter, for a name not declared, a value missing without
a default or refused by its type; it never answers `null`, which would refuse the token without saying why. **An adapter never sees a parameter**, only the text once substituted. Never judge a place
(a query, a location, a prefix): it guesses the grammar of each provider and is never complete.
**A cursor's state file keeps the values of the parameters declared by the branches linked to its
own, by `from`, `ref` or a token that reads it**, either way and transitively, as the coordinator keeps
those of a cursor's sink and source; a branch outside that group never refuses it. **It keeps one entry
per key**: the values of those declared `per-value` (a default counts as a value) key the entry, empty
when none is; those with no marker are the entry's basis; a `shared` value is neither. The loader sets
both on each branch (`JobDefinition.CursorKey`, `ResolvedParameters`), knowing a token by the place of the
text it was resolved at (an anchored value is each aliasing branch's too). **A token reads the entry of
its file's key in the run and never another's**: the key is known once the branches are linked, so a job
that declares a `per-value` parameter is read once beforehand with its tokens reading nothing
(`CursorInterpolator.Probe`). Once the job is read, before anything reads or writes, the loader refuses a
`${{cursor://path|…}}` whose entry was kept with another basis than the branch keeping the file takes,
naming both, and a key with no entry beside an entry keyed by other names (a marker added or removed),
naming the file, the key and that entry; any other key with no entry starts from the token's default.
It sets `--state` given beside a job before it judges; a command line declares no parameter, reads the
entry of the empty key and is judged against no values (`PipelineToJobConverter.Convert`). A file no
branch keeps is not judged; `--cursor-from` judges nothing and its run writes its own entry alone. A run
writes its entry at the top of the file and keeps the others (`CursorStateStore`): a node reads the top
of its child's file (`FragmentCursors`), and a cursor no parameter keys is written in the form of a file
that keeps one, which reads as the entry of the empty key. Two processes that write one file at once lose
an entry; nothing locks it. A value kept under another region would skip what that region selects.
**A run shows what it took from outside its text**: the loader notes the parameters' values (a default
marked) and each cursor token the value it read and where from, the key of its entry included
(`RunInputs`, armed by `Program`), and the first branch to prepare its writer shows them once. The line
describes the token, never the `state:` file of the branch that writes: the two differ under
`--cursor-from` and in a sink fragment.
`[CI: ParameterValuesTests, ParameterInterpolatorTests, ParametersRunTests, JobFileParserTests, CursorStateStoreTests, RunInputsTests, CursorFromTests; Hosting.Tests FragmentCursorsTests]` Detail: `src/DtPipe.Jobs/ParameterValues.cs`.
