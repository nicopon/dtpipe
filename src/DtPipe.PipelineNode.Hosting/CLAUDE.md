# DtPipe.PipelineNode.Hosting

Mechanics for editing the node host. The rules themselves are in the root `CLAUDE.md` and
`.claude/rules/distributed-pipelines.md`.

`AddDtPipeNode` makes any .NET host a node: a business service that offers bricks, or the official
runner (`dtpipe node --runner`, which calls `RunAnyFragment` and offers no brick). It is a hosted service
(`NodeAgent`), not HTTP middleware: the node opens its connections to the coordinator, it serves
none. One node per process, which is one replica of its node's identity; a second `AddDtPipeNode` throws.

- **A data node composes its job from its own declarations, and the policy is the host's own.**
  The coordinator names bricks (`FragmentSpec.Units`: ids in a closed vocabulary) and the
  version of the job they compose to; the node builds the job with `FragmentJob.ComposeFor` from the
  bricks its owner declared, compares the version, and refuses by name when a brick changed since the
  plan. It never runs text the coordinator sent: a job as written is refused unless the host
  registered a `FragmentGate` or runs any fragment (`AnyFragment`), and a runner takes it only when every input and output
  is one of its `arrow:` edges (`RunnerEndpoints`, the rule the planner applies). What a brick runs stays the
  owner's, so naming one by id does not turn matching back into trusting a name. `FragmentPolicy`
  comes from configuration or `RunAnyFragment`, never from a field of a message. `FragmentIntake`
  decides it all before anything is spawned, for `Launch` and for `Check` alike, and the coordinator asks
  whether the versions a replica announces give the plan's version (`FragmentJob.VersionRefusal`) before it places a run there.
  `[CI: Hosting.Tests FragmentJobTests, FragmentIntakeTests] [local: the lab's smoke.py bricks, sandbox]`
- **What a host offers beyond its bricks is its own registration.** `WithFragmentGate` replaces the
  check a data node makes of a fragment (the host's word, like the policy); it is announced as a
  capability, which the coordinator shows and never sets.
  `[CI: Hosting.Tests DtPipeNodeBuilderTests] [local: the lab's smoke.py sandbox]`
- **A runner runs dtpipe for the coordinator, a data node never does.** `DelegatedJobs` answers
  `ValidateJob` (a library save's job dry-run over one-row samples, writers neutralised) only on a
  host that runs any fragment; any other host says it is no runner. An alias names a file in the request's own directory, so it is a plain word.
  A dry run reads real rows, so the job is held to `RunnerEndpoints` first (each sample an inbound edge, each sink an outbound one
  whose contract is saved under `JobCheck.ContractFile` and nowhere else), and the child runs under `--edges-only`, which admits a
  file of its working directory as a bound location or a `contract-save`.
  `[CI: Hosting.Tests DelegatedJobsTests; DtPipe.Tests EdgesOnlyRuleTests] [local: the lab's smoke.py bricks, ui_check.py]`
- **Ending a run's child is the host's own word.** `DtPipeNodeOptions.FaultInjection` is off by default
  (`DtPipeNode__FaultInjection` for a host configured by its environment); the coordinator's `Kill` ends
  the child of a run only on a host that enabled it. Any other host answers `0` and logs a warning that
  names the setting, with or without a run of the fragment in flight, and its handler stays bound.
  `[CI: PipelineNode.Tests FaultInjectionTests, Hosting.Tests FaultInjectionOptionTests] [local: the lab's tools/campaign.py F12, for the environment form]`
- **A node reads its bricks for a library save's check, a studio's sample, an observation or a binding's verdict, never more.**
  `BrickHost.SampleAsync` reads a source brick it announced, with `output: arrow:-` and `--limit`,
  the bytes its fragment would send; a real bounded read, so `--dry-run`'s source-side guarantees do
  not apply. A source brick's preview is that sample (`PreviewSourceAsync`): its types come from
  `dtpipe inspect` on the sample's own bytes and its values from the same file, never from a schema read
  from the input and query alone: a node announces none. A sink's preview
  reads its table. A read takes the values chosen for the brick's parameters (the last argument of `PreviewBrickWithValues` and
  `SampleBrickWithValues`; `PreviewBrick` and `SampleBrick` keep the two arguments a coordinator of an earlier release sends, and
  `NodeAgent.ExtendedRequests` names the extensions in the announcement, so that a coordinator asks them of this host alone):
  `BrickHost` judges them against its own declaration (`FragmentParameters.Refusal`: a name it does not declare or a value its
  type refuses starts no child), gives a source's child `DTPIPE_PARAMETERS` in the child's own environment (`childEnvironment` of
  `DtPipeCommand.RunAsync`, never the node's) and substitutes them into a sink's text (`ParameterValues.Substitute`); `CheckSourceAsync`
  passes none, so a binding's verdict is of the defaults. It refuses by name a sample over `NodeChannel.MaxSampleBytes` before
  sending, so an answer stays under the coordinator's channel message limit.
  `CheckSinkAsync` runs `dtpipe contract check` on a sink brick fed from `arrow:-`, which inspects
  the target and writes nothing. The sample also saves the contract it produced, by the job key `contract-save` set to an absolute path
  in the run's own directory (the command-line flag is not read under `--job`; a relative path is read against the process's
  directory, which concurrent runs share). `CheckSourceAsync` is a binding's verdict on a source: that sample's contract against the
  pinned one, by `dtpipe contract diff --json` in either mode, read from the JSON and never from the exit
  code (a command that fails exits as one that finds a break); an equal hash spares the comparison, and another hash of the same structure is `same`.
  A sample or a comparison that fails is `unread`, never `breaking`.
  **An observation is a sample run** (`ObserveAsync`, `--dry-run 1`, never `--limit`): it is made again and again with nobody looking, so the
  source-side refusal of the sample mode applies to it, and a brick refused so (`SampleModeRefusal`) is said apart from a source that fails,
  whose whole message is sent (`ShownFailure.OfConsole`) since a person reads it in a health report.
  A brick whose owner declares its schema (`schema-load`) is observed under it, as its runs read it: the node cannot tell a source
  read under a schema from one held to it, and what the source gives beyond it is a refusal, sent as the source's failure. Never
  hand an observation the contract a pipeline pinned: a text would then give back what it was told, and no drift would show.
  **The commands of a read run in resident workers**, never in a child each (`DtPipeNodeOptions.BrickReads`, `Worker` by default,
  `DtPipeNode__BrickReads=Children` for a child per command). `NodeAgent` gives `BrickHost` a `DtPipeCommand` that carries
  `ReadWorkers` (`dtpipe read-worker`, `src/DtPipe/CLAUDE.md`): the pool has no bound of its own and holds as many workers as reads
  overlap, which `MaxBrickReads` bounds; `_command` and `DelegatedJobs` keep fresh children, since a runner's check runs under
  `--edges-only`. A worker starts with the first read that finds none free (its cold start is part of that read's bound), serves one
  request at a time and is retired by closing its stdin (`ReadWorkers.Retirement`, then killed) after `IdleStop` without a read, after
  `RecycleRequests` requests, or when its working set has grown by `RecycleGrowth` since its first answer. A read that outlives its
  bound kills its worker and the next one starts another; a worker that stops fails the read it held, naming its exit code and the last
  `StderrLines` lines of its error output, unless it had gone before the request was written, which starts another; the host's stop ends
  them before it removes the state directory they work in. A dtpipe that runs and does not speak the protocol (an older one) is said
  once, naming `DtPipeNode__BrickReads`, and every read after it goes to a child; a worker that cannot be started at all sends that
  read to a child with a warning, and a cold start past the bound fails that read alone, neither turning workers off.
  `WorkerRequest.Compose` makes the request: a standard stream of the command line or of any branch of its job becomes a file of the
  request's directory (`arrow:-` and `csv:-` out, `arrow:-` in; any other is refused by name), and the values of a read, which a child
  takes as `DTPIPE_PARAMETERS`, become that request's `--params`, and nothing else of the environment is carried. The flags and the
  standard-stream test are `ReadWorkerProtocol`'s, read alike by the host and the worker. **A read never meets the values of the one
  before**: no value, no `--params`, and a worker is started without `DTPIPE_PARAMETERS` and `DTPIPE_CURSOR_OVERRIDE`; a value `--params`
  would change (a comma, a line end, a margin of white space) is refused, never read as another.
  `[CI: Hosting.Tests BrickPreviewTests, BrickCheckTests, BrickReadReleaseTests, ReadWorkerPoolTests, WorkerRequestTests; PipelineNode.Tests NodeCommandTests] [local: the lab's smoke.py bricks — a library save's check, a brick's preview, served by a worker]`
  `[unchecked: the idle and wear retirements]`
- **A node announces its dtpipe's version**, what `dtpipe --version` says once at start
  (`DtPipeCommand.VersionAsync`), or none when the binary does not answer: a version is shown beside
  a studio's, never a reason to stop the host. `[CI: Hosting.Tests DtPipeVersionTests] [local: the lab's
  smoke.py bricks — versions]`
- **A host runs the dtpipe it names, else the tool package beside it, else the build's, else the PATH's.** A path in `DtPipeNodeOptions.DtPipe`
  wins. Left at `dtpipe`, `DtPipeLocation` takes a `dtpipe/` folder beside the host first (what `dotnet publish` places), else the
  `DtPipe.dll` of the `dtpipe` package that `build/DtPipe.PipelineNode.Hosting.targets` found for the host's `PackageDownload` (a tool
  package cannot be a `PackageReference`), written to the host's runtimeconfig as `DtPipe.ToolDirectory`. That setting is a path of the
  build machine's NuGet cache, which a publish folder deployed elsewhere (an image) does not carry, so checking `dtpipe/` beside the host
  first also ensures a published host exercises its bundled package when tested on the build machine, and the targets add the package's
  whole tool folder to the publish list as `dtpipe/` (`DtPipePublishTool=false` for a host that brings its own dtpipe). A host published for a
  `RuntimeIdentifier` gets the natives of that RID, its OS family and the portable `unix` and `any` folders, whose managed assemblies
  the tool loads at start; without one, the natives of every platform, which is large. A program that cannot start is named by `DtPipeProgram.Start`, since the runtime blames the working
  directory for a missing program, and `DtPipeCommand.VersionAsync` returns that cause with no version, which the start's warning names. A `.dll` has no executable, so `DtPipeProgram.Apply`
  (`DtPipe.PipelineNode`) starts it through the dotnet host of the running runtime, with the dll as the first argument, in
  `FragmentRun` and `DtPipeCommand` alike; `NodeAgent` resolves the path once for both. The child needs the ASP.NET Core shared
  framework on the machine. The `PackageDownload` line stays in the host's own project: a package's props are read only after the
  first restore, too late to add it. `[CI: Hosting.Tests DtPipeLocationTests, DtPipeVersionTests; PipelineNode.Tests DtPipeProgramTests]`
  `[local: validate_node_host_package.sh --publish — the publish list, for the machine's RID; a consumer's image built from a
  publish folder, its node connected to the lab's stack]` `[unchecked: the publish list of another RID]` `[local: Hosting.Tests, run on Windows]`
- **This library is the family's one package, and it carries the three projects under it.** The assemblies of `DtPipe.PipelineNode`,
  `DtPipe.Coordinator.Contracts` and `DtPipe.Jobs` ship in its `lib/` (`PrivateAssets="all"` on the references, `BundleProjectOutputs`
  in the project), so the packages those projects use are declared here too: a private reference carries none. The targets file ships
  under `build/` and under `buildTransitive/`, so a host that reaches the package through a class library gets it. Apache.Arrow is
  a `PackageReference`, never a reference to `Apache.Arrow.Serialization`. No solution packs the library, so the solution's pack never
  reaches it; `tests/scripts/validate_node_host_package.sh` packs it, outside every pack glob, and reads the result, and `release.yml`
  runs that script in a step of its own after the solution's push. A host built against a version not yet published takes a local one
  (`-p:Version`), since a restore serves the cached copy of a version it has. The package reads `<Version>` from
  `Directory.Build.props` like the solution's (`--release`), and `release.yml` verifies that the tag matches `Directory.Build.props`
  before building or pushing.
  `[local: validate_node_host_package.sh — the package's content] [CI: validate_distributed_boundary.sh — one packable project, bundled projects private]`
  `[unchecked: the release's step, until a tag runs it; the package consumed end to end]`
- **A source of the host's own is served on a socket the host owns.** `AddArrowSource` declares a source brick that reads
  `arrow:pipe://${{DTPIPE_SRC_<ID>}}` and serves the rows of a callback on that socket (`ArrowSocketServer`); each connection runs the
  callback once. The path is a variable of the node, never part of the brick: the brick's text is its version, and the path differs by
  process. The socket listens from the server's constructor, so it exists before the node announces the brick. The schema is written
  first, before the callback runs, and every batch is held to it by its serialized form (the writer checks nothing; an int32 written
  as a float32 column would arrive as wrong values). The end marker is written only when the callback ends: a callback that throws,
  its own timeout's cancellation included, ends the stream without it, so the child fails and loads no part as a whole, and the host
  is never stopped by it. An I/O error of a write alone means the reader left (`--limit`, a sample, a failed run): leaving the loop
  disposes the callback's enumerator. The socket lives in a folder of the process that only the current user reaches, set before the
  socket exists. Registration refuses an id that is no word, two ids that name one variable, and a path longer than a Unix socket takes.
  `[CI: Hosting.Tests ArrowSourceTests; PipelineNode.Tests ArrowSourceReadTests — the real binary reads the socket]`
  `[local: ArrowSourceTests, run on Windows]` `[unchecked: a real host reading the socket; a reader that leaves while the callback waits, which the next write finds]`
- **`BrickRules` (`DtPipe.Coordinator.Contracts`) over `JobYaml` (`DtPipe.Jobs`) is the one
  reading of a branch**, shared with the coordinator, so a studio never calls something a brick
  the node then declines. `BrickHost` does not announce a declared brick that fails the structure rule. A brick that reads may
  declare the schema of its source (`schema-load`, `schema-load-mode`), a file of the node its version does not cover.
  `[unchecked: a declared brick that fails the structure rule]`
- **A source brick may carry steps, each declarative by the word of the dtpipe that would run it, and no name of one is written in the
  family.** `DtPipeCommand.TransformersAsync` asks that binary once at start, only when a brick carries steps, in a process of its own;
  `BrickRules.DeclaredRefusal` judges each step by the answer (`TransformerTraits`). No answer, one that says nothing of a transformer,
  or a type it does not know withholds the brick, never offers it: a list kept here would let a step through that a later dtpipe made
  run code. The same answer names the options of each step and whether it takes its columns from `mappings` alone, so a step that sets an
  option it does not have, or names no column, withholds the brick too: the child only warns, on a console no node keeps, and hands over
  what the step was written to hide. `dtpipe node` asks before its host is built, to refuse the start, and hands the answer over (`WithTransformers`). A step
  reads no `${{param://…}}` and no `${{cursor://…}}`, since whoever starts a run would choose what the brick hides, and a sink carries
  none. The rows, the sample, the preview and the contract of such a brick are those after its steps, because every read runs the
  declared branch whole; `schema-load` describes the source before them. `[CI: Hosting.Tests BrickStepsTests; PipelineNode.Tests
  BrickStepsRunTests]` `[unchecked: dtpipe node's own refusal at start]`
- **A declaration is a YAML tree, read once where the host adds it; JSON is accepted, never carried.** `AddBrick` takes the
  branch as YAML text, a JSON object included, and reads it with `JobYaml.ParseBranch`, the one reader of a declaration;
  configuration (`AddBricks`) and `AddArrowSource` build the tree themselves, and `dtpipe node` hands the launcher its branches as
  YAML text. `BrickDeclaration` holds the tree and nothing writes to it: `BrickHost` gives whatever runs a brick a copy
  (`DeclaredBranch`, the sample's and the check's own run), since a run sets its endpoints on the branch it gets and a replica
  serves several runs at once. A scalar is matched by the text dtpipe reads, so a brick written as YAML or as JSON has one version.
  `[CI: Server.Tests BrickFormTests; Hosting.Tests BrickPreviewTests, DtPipeNodeBuilderTests]`
- **A brick is announced by its version, and its text leaves the node only when the host's own configuration says so.**
  `BrickHost` announces each brick without its text and with
  `BrickRules.VersionOf(kind, branch)`, the SHA-256 of its canonical text, so two replicas of a node that declare the same bricks announce
  the same versions. The text is the owner's: a secret written into it would let anyone who sees the version test guesses offline, so a
  brick holds `${{NAME}}` or `keyring://` references, never a value. `dtpipe node` refuses a brick that holds one; a host built on
  this library keeps the rule itself, since the library cannot read the connection-string grammar. The text leaves the node by one
  request, `ReadBrickText`, answered by `BrickHost.TextOf` only when `DtPipeNodeOptions.ServeBrickText` is on (off by default,
  `DtPipeNode__ServeBrickText` for a host configured by its environment, never a message): `NodeAgent.CapabilitiesOf` then names
  `brick-texts`, and with it off the handler stays bound and refuses by the node's name, logging why. It sends the declared branch of
  an offered brick as `JobYaml.Serialize` writes it, the tree the version hashes (comments are not in it), so the text read back gives
  the announced version; a brick refused at inspection has none, and the text enters no log. The library judges nothing before it
  sends: enabling the setting on a host of this library makes its owner answerable for what its bricks hold. `[CI: Hosting.Tests
  DtPipeNodeBuilderTests, BrickTextTests; Server.Tests BrickFormTests; PipelineNode.Tests NodeCommandTests]`
  `[unchecked: a brick of a .NET host that holds a secret]`
- **A brick's cursor is announced from its text, and nothing else of it.** `BrickHost` fills `BrickInfo.CursorUse` with
  `BrickRules.CursorOf` (the column of a sink's `cursor:`, the default of a source's `${{cursor://|default}}`) and `NodeAgent` names
  `brick-cursors` in the announcement: without the capability a coordinator reads a brick's cursor as unknown, with it a brick that
  has none announces none. The version is the text's alone, and `FragmentCursors` reads which
  branch keeps a cursor through the same function. `[CI: Hosting.Tests BrickCursorAnnouncementTests; PipelineNode.Tests NodeCommandTests]`
- **A variable's value never leaves the node.** The announcement names it, with an engine for a
  database, so the coordinator never holds a path or a secret to open. Variables reach a child through `FragmentLaunch.ChildEnvironment`
  and `DtPipeCommand` (the node's own reads), never through this process's environment: the host
  is someone else's service. `[unchecked]`
- **TransportR's token provider returns a fresh token; the control hub's reuses one until a boundary invalidates it.**
  TransportR asks its provider at a connection, at the retry of a 401 and at a renewal, none of which the control hub sees, so
  `NodeAgent` binds it to `DataPlaneTokenAsync` (`OidcTokenClient.GetAsync(fresh: true)`): a cached token would be the one the
  coordinator refused, presented again until it expired. The control hub binds `TokenAsync` (`GetAsync(fresh: false)`), so its
  negotiation and polling requests do not each exchange a token, and `NodeAgent` calls `OidcTokenClient.Invalidate()` on open,
  reconnect, close and every 401 of the hub (`InvalidateOnUnauthorizedHandler`). It asks once before `PipelineNode.ConnectAsync`
  because TransportR swallows a provider that throws. The provider is `Oidc:Authority` or, left out, the first the coordinator's protected resource metadata names (never an HTTP provider for an HTTPS coordinator): its key issuer when it trusts no other. **A secret that is a coordinator's key** (`CoordinatorApi.ClientIdOfKey`, a value or a file) goes to the issuer at the coordinator's own address, or to the only one it names, never to a provider listed first, and with several, none its own, the start says to set `Oidc:Authority`; a key a provider gives is not read here. The client is `Oidc:ClientId`, else the identity such a key names, else the node's `Name`; the token endpoint comes from the provider's discovery document.
  A provider that answers and refuses the client is a `TokenRefusedException`: the connect loop logs it as a refusal that names the
  provider and the client to add or enable, and only a coordinator that does not answer reads as not reachable.
  `[CI: Hosting.Tests KeyTokenTests]` `[unchecked: the refusal's text]`
- **The node's secret has one source: a value, a file, or a provider.** `Oidc:ClientSecret` is the secret itself or, when it begins with
  `@`, the path of the file that holds it (a coordinator's key mounted in a container); `Oidc:ClientSecretFile` names that file without
  the `@`; `UseClientSecret` (`NodeOidcOptions.ClientSecretProvider`) is a host's own code, a vault or an environment variable. Setting
  two is a start refused by name. A value and a file are read once when `OidcTokenClient` is made (`SecretReference`, the one place): a
  file that cannot be read, or is empty, stops the start by the setting's name, never by its path or its content. A provider is asked each
  time a token is requested, a retry after a 401 included, so a rotated key is the next one presented; what it throws is the inner
  exception of the failure, never its message, and the text it returns is used as it is, so only a provider carries a secret that
  begins with `@`. `dtpipe node` resolves its own references (`src/DtPipe/CLAUDE.md`) and hands the value over, so such a secret cannot
  pass through it (a coordinator's key never begins with `@`).
  `[CI: Hosting.Tests KeyTokenTests, DtPipeNodeBuilderTests]`
- **The end-to-end key is the node's own, read at start, and never travels.** `DtPipeNodeOptions.EndToEndEncryption` is off by
  default; `Enabled` seals the data plane's transfers, and a pre-shared key from one source (`PreSharedKey`, base64 of 32 bytes
  or `@path`; `PreSharedKeyFile`; `PreSharedKeyProvider`, a host's code) makes a hub that rewrites a transfer fail it. `Validate`
  reads the key (`EndToEndKey`, through `SecretReference`) and refuses a key without `Enabled`, two sources, a text that is no
  base64 of 32 bytes and a platform without AES-GCM, so a key the node cannot use stops the start: `ConnectNodeAsync` only logs
  a client it could not build, which would leave the node announced without a data plane. No message of the node channel and no
  answer of the coordinator carries a key: the coordinator hosts the hub and reaches the node at the same address, so a key it
  handed out would protect nothing against whoever holds that path. A configured key serves every peer (one per trust domain);
  the provider receives the peer's TransportR client id, which changes with each client, so a key per pair is a host's own code.
  Every node a transfer joins must be set alike, key included: TransportR has no downgrade, and ends set differently fail
  before the first batch, each as its peer's doing (`FaultOrigin.Remote`).
  **A node announces what its client applies, and nothing of the key but an id.** `EndToEndKey.Resolve` reads the setting once
  (`EndToEndSetting`) and `NodeAgent` builds both the TransportR client and the announcement from that one value, so the level
  (`DataPlaneProtections`) the coordinator is told is the client's. A configured key's id is the first 8 bytes of its HMAC-SHA256 over
  a fixed label, in lowercase hexadecimal, derived on the node: it tells which nodes share a key and cannot be turned back into it;
  a provider has none. One line at start (`NodeAgent`, Information) names the level and the id, never the key, a part of it or the
  setting it was read from.
  `[CI: Hosting.Tests EndToEndKeyTests; PipelineNode.Tests EndToEndEncryptionTests — Protection at both ends, two hosts' own
  clients included, and the level and id each announces]` `[unchecked: the AES-GCM refusal; nodes of one run set differently, which only the run's failure shows]`
- **A node the coordinator disconnects connects again.** SignalR's automatic reconnect does not
  cover a connection the server closes (a reconnect the coordinator asked for, an announcement it
  refused), so `hub.Closed` only signals and `ReconnectLoopAsync` starts the connection again and
  announces. Only the host's own stop ends a connect loop: an invocation cut by the coordinator's
  close also throws an `OperationCanceledException`. The loop waits between tries (`NodeAgent.RetryDelay`): 1 s,
  doubling to 15 s, so a coordinator that does not answer, or refuses the announcement, is not asked once a second.
  `[CI: Hosting.Tests ConnectRetryTests, PipelineNode.Tests ConnectBackoffTests] [local: the lab's smoke.py rights — identity,
  disabled]`
- **A replica serves several runs, and answers each message as it arrives.** `ReplicaRuns` is the run
  protocol - the one table from the coordinator's `Launch`, `Wire`, `Cancel`, `Check` and `Kill` to a method,
  for the agent and for anything that stands in for one - over a table `(run, fragment) -> FragmentRun`. A
  handler returns as soon as it has the message and waits for neither a run nor a transfer, because the
  node channel's client takes messages one after another: a handler that waited would hold back the next
  message, a `Cancel` included. `[CI: PipelineNode.Tests ReplicaRunsTests]`
- **A sink branch's cursor is read from a file of the node's own.** For a fragment composed from bricks, `FragmentCursors.Arm` adds a
  `state` path (absolute, per run, fragment and alias, in the host's job directory) to every branch that sets `cursor`; the child writes
  the file it always writes, and `ReplicaRuns` reads it once the child has exited with 0 and sends the value in `FragmentExit.Cursors`,
  after `CursorValues` has judged it. A `LaunchRequest.Cursor` is judged by the same rule before the child starts and reaches it as
  `DTPIPE_CURSOR_OVERRIDE`; a refused value is a refused launch. The files are deleted with the run. A fragment written as a job (a
  runner's) is never armed. `[CI: Hosting.Tests FragmentCursorsTests]`
- **A source brick is held to the contract a launch hands it by a file of the node's own, unless its owner or its run says otherwise.**
  `FragmentContracts.Arm` writes each contract of `LaunchRequest.Contracts` in the run's directory and sets `schema-load` and
  `schema-load-mode` on the branch the node composed: the brick's text and its version do not move. A brick that says its schema or its
  types (`BrickRules.SaysItsSchema`), one that carries steps (its contract is the one after them, not its source's) and one whose
  parameters a run gives another value than their defaults (an observation reads with those) are left as they are: the node alone holds
  the texts that say so, and the coordinator hands the contract without knowing. A rule the node does not know is a refused launch, and so is
  a contract marked `Unobserved` that would be left aside, unless the brick declares its own `schema-load`: nothing else guards that run. The
  child writes why it refused a source at `FragmentLaunch.SchemaRefusalPath`, beside the contracts; `ReplicaRuns` reads it before the
  directory goes and sends it in `FragmentExit.SchemaRefusal`, cut to what a message of the channel holds. The host and its dtpipe may
  be of two releases: `NodeAgent` asks the binary for the flag (`DtPipeCommand.KnowsFlagAsync`) before it announces
  `launch-contracts`, and one that does not know it is given neither the keys nor the flag.
  `[CI: Hosting.Tests FragmentContractsTests; PipelineNode.Tests ContractLaunchTests]` `[unchecked: a dtpipe of an earlier release]`
- **A run's parameter values reach the data node's child alone, judged by the node's own declarations.** `BrickHost` announces each
  brick's declaration whole in `BrickInfo.Parameters`. `ReplicaRuns` judges `LaunchRequest.Parameters` against the declarations of the
  bricks it composed the job from (`FragmentParameters.Refusal`: a name no brick declares, a value its type refuses, each a refused
  launch by name) and gives them to cold-started children as `DTPIPE_PARAMETERS`, a JSON object, in a copy of the child's environment:
  never the node's own, which would reach every run beside it. For a pre-warmed standby (`FragmentStandbyPool`), per-run parameters and
  cursor overrides travel over the dedicated control pipe instead of the standby's process environment. A runner (`--edges-only`) and a
  fragment written as a job take no value: the launch is refused. A value is no part of a version. `[CI: PipelineNode.Tests ParameterLaunchTests; Hosting.Tests BrickPreviewTests]`
- **An idle node keeps at most one pre-warmed, single-use `dtpipe fragment-standby` process when `DtPipeNodeOptions.WarmStandby` is enabled (default `false`).**
  `FragmentStandbyPool` builds its `ProcessStartInfo` through `DtPipeProgram.CreateFragmentStartInfo`, leaving the working directory unset on
  data nodes so relative brick paths resolve against the host's directory just like cold starts; runners warm in `_stateDir` and switch to the
  run directory on claim. Each standby starts with a temporary directory of its own under the host's fragments directory, its `TMPDIR`, `TEMP`
  and `TMP` (`DtPipeProgram.SetTemporaryDirectory`, the cold path's too), since its environment is fixed before its run is known: a claimed one
  hands it to `FragmentRun` (`PrewarmedChild`), which removes it with the run's directory once the child has gone, and one never claimed removes
  it when it is stopped. A standby that receives no launch exits 1, never 0. A claimed standby executes one fragment and exits; re-warming waits until no run is active, and `DisposeAsync` cancels
  any in-flight warm-up so no child outlives the host. If the first warm-up fails protocol negotiation (an older binary), the pool logs once
  and uses cold starts thereafter; a failure after a prior ready standby does not disable it permanently. When `MaxRuns > 1`, both cold starts
  and standbys receive `DTPIPE_MAX_RUNS` so DuckDB divides the container quota across concurrent fragments. `[CI: Hosting.Tests FragmentStandbyPoolTests; DtPipe.Tests FragmentStandbyTests]`
- **A run ends in one place: it is reported, then thrown away.** `ReplicaRuns` runs a fragment to completion,
  sends `Exited`, and drops the run with its child and its job file. A report the coordinator does not know
  the connection of, or that cannot be delivered, is held and sent once after the next announcement it
  accepts, and a report in flight when one is accepted is sent again at once; `NotAdmitted` is final. The
  report carries the token of the launch that started the child (`LaunchRequest.LaunchToken`, kept with the
  run and copied into `FragmentExit`), a held one included: the coordinator admits no report
  without it. `ReplicaRuns.ExitOf` builds the report, and it carries, by edge alias, the protection the replica's client reported for that
  edge (`FragmentExit.EdgeProtections`): read from the run (`FragmentRun.EdgeProtections`), never from the node's setting or announcement,
  and put in words by `EndToEndKey.WordsOf`, the table the announced level uses too. A value that table does not know has no entry, and a
  run with no entry at all sends none. It carries too, by edge alias, the category the client gave the failure of that edge's transfer
  (`FragmentExit.EdgeFailures`): read from the run (`FragmentRun.EdgeFailures`) and put in the words of `TransferFailures` by
  `TransferFailureWords`, the one table from TransportR's categories; a category it does not know, or a failure with none, has no entry,
  and the message stays in the first fault alone.
  `[CI: PipelineNode.Tests ReplicaRunsTests, CoordinatorDrivenTests, NodeAgentDataPlaneTests, EndToEndEncryptionTests; Hosting.Tests EndToEndKeyTests]`
  `[unchecked: the report in flight when an announcement lands]`
- **A host holds at most `DtPipeNodeOptions.MaxRuns` runs** (0, the default, for no bound): `ReplicaRuns` admits a launch under a
  lock before its child starts, refuses one beyond the bound by name, and gives the place back when the launch fails or the run
  leaves its table. `Check` never counts, since a deployment is armed long before its runs. The product's runner sets it: the steps
  of every flow share its host. `[CI: PipelineNode.Tests ReplicaRunsTests]`
- **A host serves at most `DtPipeNodeOptions.MaxBrickReads` brick reads at once** (default 2, at least 1; `Validate` refuses less).
  Each public read of `BrickHost` (a preview, a sample, `CheckSourceAsync`, `CheckSinkAsync`) passes `GateAsync` once: its deadline
  is its arrival plus `BrickHost.ReadBound` (under the coordinator's own limit), the wait for a place is inside it, and every child
  the read starts gets what is left of it (`timeout` of `DtPipeCommand.RunAsync`), so a source's preview pays its three children
  on one bound. A read with no place at the deadline, or with under a second left, is refused by the node's name (it names
  `MaxBrickReads`) in the type of its answer, a `CheckSink` as a refused `SinkCheck`. A read that calls another (a source's preview
  and check read its sample) goes by `SampleCoreAsync`, never by the public `SampleAsync`: a bound of 1 would wait on itself. The
  limit takes no part in the node channel and bounds neither runs nor fragments. `[CI: Hosting.Tests BrickReadLimitTests]`
- **A run the coordinator never wires is abandoned.** `DtPipeNodeOptions.UnwiredRunTimeout` bounds the wait
  from `Launch` to the last `Wire` asked for, so a coordinator that vanished does not leave a child until the
  host stops. `[CI: PipelineNode.Tests ReplicaRunsTests]`
- **A host asks for its data plane client only once the coordinator has accepted its announcement.**
  `NodeAgent` connects the channel and announces without `DataPlaneClientId`; when that announcement is
  accepted it connects the client and announces again with the client's id, and a replica announced without
  one is eligible to nothing. The coordinator accepts only an identity it knows and has enabled (any other
  has its connection closed), so a host refused at the announcement connects no data plane client, takes
  no token for one and resolves no rights for one, however often it is refused. Its control channel is
  closed and connected again, and each connection presents a fresh token (the rule of the token provider
  above), so a refused host still asks the IdP for tokens. `WatchDataPlaneAsync` acts only while an announcement
  stands: it connects the client as soon as it can and announces again, and registers again a client the hub
  has stopped knowing (a coordinator that lost it), which TransportR would otherwise do at its next presence
  heartbeat. One connection of the client at a time.
  `[CI: PipelineNode.Tests DataPlaneAfterAnnouncementTests, NodeAgentDataPlaneTests] [local: the lab's smoke.py rights - enrollment, identity disabled, flow matrix run time]`
  `[unchecked: a close that lands as an announcement is accepted]`
- **The coordinator closing the channel renews the data plane's registration, without waiting for the runs to
  end.** A client's groups are those it registered with, so once the coordinator has closed the channel `NodeAgent`
  calls `PipelineNode.RefreshRegistrationAsync` (the call's contract is in `src/DtPipe.PipelineNode/CLAUDE.md`)
  before it connects the channel again, runs in flight or not. A refusal is logged and never ends the loop that
  connects the channel. `[local: the lab's smoke.py rights - several groups; tools/campaign.py F6g]`
- **A host whose identity the hub refuses to renew drops its data plane client.** An identity that holds no group
  (disabled, or not known) cannot register, and a refused refresh writes nothing: the hub would keep the client's
  registration, with the groups it had, until the client's next token renewal withdraws them or its token expires. So
  when the refresh is refused with a `HubRequestFailedException`, `NodeAgent` closes the client and announces without a client id,
  and a new client, under a new id, registers as soon as the identity can (`EnsureNodeAsync`, from the loop that
  connects the channel or from `WatchDataPlaneAsync`). Only the client that was refused is dropped, under the lock that
  guards the client's creation. The runs in flight keep their `ReplicaRuns`, which refuses a `Launch` while it holds
  no client and fails at once a run asked to wire after its client was dropped; each run keeps the client it was
  launched with. This is the host's own doing: a host that kept its client would keep its registration. The
  coordinator's own checks are in `src/DtPipe.Coordinator/CLAUDE.md`, "Replicas and eligibility".
  `[CI: PipelineNode.Tests NodeAgentDataPlaneTests, ReplicaRunsTests] [local: the lab's smoke.py rights - identity, disabled]`
  `[unchecked: the drop raced by the loop and the watch; a Wire waiting for its handle when the client is dropped;
  the verdict of a run in flight]`
- **A node host works in a directory of its own process.** `DtPipeNodeOptions.StateDirectory` is a
  parent: the host makes `<parent>/<instance id>` for its fragment jobs and its dtpipe runs, so replicas
  that share a configuration never share a directory, and removes it when it stops in order. Each run of a fragment works in
  `<that>/fragments/<run>-<fragment>/`, its child's own (`FragmentLaunch.RunDirectory`), and a runner's child runs there under
  `--edges-only`. Its
  databases and variables are not there. The instance id is chosen once per process and sent with every
  `Announce`, with where the process runs. `[CI: Hosting.Tests ProcessDirectoryTests — the path]`
  `[local: distributed-lab smoke.py replicas — the removal at an orderly stop]`
- **Stopping says so, then disposes every run before the host exits** (`NodeAgent.StopAsync`): `Leave` ends
  the replica's runs at the coordinator at once, with no grace period to wait out, and no dtpipe child
  outlives the host. From its first step no brick read is answered (`BrickHost.Stop`), and neither is one whose dtpipe was told to stop
  (exit code 130 or 143), stopping host or not: what stops a container may signal every process in it, in no order, and a read that
  failed for it says nothing of its brick, so the call fails and the coordinator asks another replica.
  `[CI: Hosting.Tests BrickReadLimitTests, ReadWorkerPoolTests — the reads]` `[local: distributed-lab smoke.py replicas — Leave of an idle replica]` `[unchecked: runs in flight at an orderly stop, children that outlive the host]`
- Logs reach the host's own loggers and the coordinator (`NodeLogForwarder`, bounded and lossy: a
  slow coordinator never blocks a relay that logs). The coordinator gets Debug and up, TransportR
  and the framework from Warning, but for the transport's channel to the hub (`LogCategories.TransportChannel`), from Information: the
  hub ends its stream of events every so often and the line that says it is back is Information. A fragment's lines carry its fragment and the run it belongs to
  (`LaunchRequest.RunId`), which the coordinator keeps as written; the node's own lines carry neither.

`tests/DtPipe.PipelineNode.Hosting.Tests` covers the builder and the options; the lab's `smoke.py`
drives the agent against a real coordinator.
