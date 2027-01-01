# DtPipe.PipelineNode

Mechanics for editing the pipeline node. The rules themselves are in the root `CLAUDE.md` and
`.claude/rules/distributed-pipelines.md`.

A pipeline node is a replica's side of the data plane. Under the control of the coordinator
(`src/DtPipe.Coordinator/`, through the host in `src/DtPipe.PipelineNode.Hosting/`) it launches each run of a
fragment as a `dtpipe` child process and relays the Arrow IPC bytes of each edge between the child's
stdin/stdout and TransportR. It speaks to no coordinator itself.

- **A run is a `FragmentRun`; `PipelineNode` holds what surrounds it, once per replica.** `FragmentRun` owns the
  child, the named pipes of the excess edges, the relays, the first fault and the row counts -
  `LaunchChild`, `ConnectPipeAsync`, `Rupture`, `ObserveChildExit`, `WatchChild`, `Fault`, `RunToCompletionAsync` and
  `WaitForChildExitAsync` below are its - and knows neither the TransportR client nor the coordinator: it
  is given each transfer handle once resolved, and says how it ended (`FragmentOutcome`). `PipelineNode` holds
  the one client of the replica and the book of the handles it is given, launches runs (`Launch`, from a
  `FragmentLaunch`: the job, the edges, how the child starts - nothing of the replica) and hands a run its
  handles (`WireAsync`). The fault is one value, origin and reason together: a reader never sees a reason
  without its origin. `[CI: PipelineNode.Tests]`
- **The node is a byte relay.** It references no DtPipe project and never rewrites a batch; the
  child's `arrow:` reader and writer own the format. Put engine logic in dtpipe, never here.
  `ArrowIpcRowCounter` reads the IPC framing only to count rows, and refuses a metadata length past
  `MaxMetadataBytes` before allocating it; on an inbound edge that refusal is the peer's fault (`FaultOrigin.Remote`).
  `[CI: ArrowIpcRowCounterTests]`
- **A replica has one TransportR client at a time, shared by all its runs, and is the only TransportR client
  they have.** dtpipe has no TransportR adapter and reaches the node only through `arrow:`. The client bounds each
  transfer it receives (`WithReceiveCapacity`), so a replica running several carries one bound apiece. It enables the
  write-transport probe (`WithWriteTransportProbe`): after each registration of its event stream it proves in the
  background what the path to the hub carries of a write stream, the hub announces it, and no transfer waits on it
  or takes its transport from it. It seals its transfers end to end when `NodeClientOptions.EndToEndEncryption` says
  so, with `EndToEndPreSharedKey` when given; a key without encryption is refused before a client is built. `Transfers`
  (internal) reads each transfer's `Protection`, the only proof that a transfer is sealed. `WireAsync` reads it once more for the one
  transfer it claims, while the client lists it (the client holds a transfer's session before it delivers the handle, and a transfer
  that ended leaves none), and notes it on the run under the edge's alias: `FragmentRun.EdgeProtections`, then `FragmentOutcome`. A
  transfer the client does not list, or a client that cannot list, leaves the alias with no entry: the node never guesses one.
  `[CI: EndToEndEncryptionTests]`
  A run keeps
  the client it was launched with; a client the hub refuses to renew is dropped and another registered
  (`src/DtPipe.PipelineNode.Hosting/CLAUDE.md`).
- **A transfer handle is claimed once, and an unclaimed one is released.** The handshake delivers a handle on
  its own schedule, before or after the run's `Wire` asks for it. One no run wires within
  `NodeClientOptions.UnclaimedTransferTimeout` (its run was torn down first) is disposed, not kept, and a
  `Wire` whose handle never comes faults its run `FaultOrigin.Remote`. `[CI: PipelineNode.Tests]`
  `[unchecked: the release of an unclaimed handle]`
- An edge is a branch alias plus a direction (`EdgeBinding`). The first edge of each direction rides
  the child's stdin/stdout; `LaunchChild` gives every further edge its own `NamedPipeServerStream`
  (`System.IO.Pipes`, never a POSIX FIFO — the mechanism has to reach Windows too), created before
  the child starts and wired into it via `--bind-input`/`--bind-output alias=arrow:pipe://<name>`
  (`AliasBindingApplier` does the substitution). The edge codec rides the child's command line
  (`--bind-compression`, `--bind-compression-level`), never its environment; the applier gives it to every
  `arrow:-` output. `[CI: ChildCompressionArgvTests]` `--schema-refusal` rides it too, for a fragment that gives
  `SchemaRefusalPath`: a pre-warmed child gets both with the rest of its arguments. On Unix a pipe is a socket under the node's temp directory and the
  child is handed its whole path, since a bare name resolves under the temp directory of whoever opens it and the child's is
  its run directory; a Windows pipe keeps a bare name. `ConnectPipeAsync` races the pipe's own
  `WaitForConnectionAsync()` against the child's exit, so a child that dies before ever dialing in
  cannot block the node forever. `WireAsync` and the pipe dictionary both key on `EdgeBinding.Alias`
  alone, regardless of direction — `ValidateEdges` refuses a duplicate up front.
- **A child works with a run directory of its own.** `FragmentLaunch.RunDirectory` is made before the child starts and is its
  `TMPDIR`, `TEMP` and `TMP`. `SetTemporaryDirectory`, which names it, also turns the .NET runtime's debugger off in the
  child (`DOTNET_EnableDiagnostics_Debugger=0`, unless the host sets it): the runtime cuts the names of its debugger pipes
  under a long path, they are then one pipe, and the child can hang before it starts. `DisposeAsync` removes the directory
  once the child has gone (Windows keeps a directory a live process works in). With `EdgesOnly` (a runner's fragment) it is
  the working directory too, where DuckDB spills, and the child runs under `--edges-only` with the host's environment cut to
  what `EdgesOnlyEnvironment` keeps (`DtPipeCommand` does the same for a check run under the flag); a data node's child keeps
  the host's working directory, against which its bricks' relative paths resolve, and its whole environment. Where a
  single-file dtpipe would extract its native libraries under the temp directory (Windows, or Unix with no `HOME`),
  `DOTNET_BUNDLE_EXTRACT_BASE_DIR` pins them to the host's (`DtPipeProgram.CreateFragmentStartInfo` / `PinBundleExtractDir`).
  `FragmentLaunch.StartPrewarmed` optionally supplies an already-started standby (`PrewarmedChild`: the process and the temporary directory
  it was started with, its own); `FragmentRun` uses it with the same pipe setup and stream-rupture cancellation, and removes that directory
  with the run's. `[CI: FragmentIsolationTests]` `[local: FragmentIsolationTests, run on Windows]`
- **Cancel by stream rupture, never by signal.** The first fault ruptures the child at once
  (`Rupture`: stdin and every pipe closed, a kill after the grace period), never after the relays
  finish - an outbound relay reading a child with nothing to write finishes only when the kill closes
  that child's stdout. A child with an inbound edge gets a longer grace period than one without: the
  rupture reaches it, and killing it in a container short of CPU would cut a sink's own clean-up. A child
  killed so is reported as 1, never as the signal's code: a 137 in a report is a kill from elsewhere, the
  system short of memory first. The host's `Cancel` (`ReplicaRuns`) reuses exactly this path, not
  a second teardown mechanism: `Fault(Local, ...)` then run to completion for a fragment not yet fully
  wired, `Fault(Remote, ...)` alone for a fully wired one, which is already completing on its own.
  `[CI: CoordinatorAbortTests, ChildGracePeriodTests]`
- **The child is watched independently of the relays.** `WatchChild` faults the fragment
  (`FaultOrigin.Local`) the moment the child exits non-zero: a relay only notices a dead child on its
  next read or write, which a fragment waiting on a silent peer never makes. `RunToCompletionAsync`
  then gives the relays `RelayDrainAfterChildFailureMs` to fail on their own and reports without a
  relay still waiting on its peer; the coordinator's teardown ends that transfer. The child's stderr is
  logged line by line at Debug; a non-zero exit is logged at Warning with its last non-empty lines, where the
  cause is, since its output opens with its topology and the fault names only the code.
  `[CI: FaultVerdictTests, ChildFailureLogTests]`
- **One task owns the child's end and reads its exit code once.** `ObserveChildExit` waits through
  `WaitForChildExitAsync`, reads `Process.ExitCode` once and publishes it; `WatchChild`,
  `RunToCompletionAsync` and the outbound relay take that value and read no code themselves. The runtime
  stores `Process`'s exited flag before its code, unlocked, so a second reader woken by the same exit can
  see the flag with a code of 0. A child that cannot be observed faults the value, never reads as 0.
  `WaitForChildExitAsync` polls `HasExited` beside `WaitForExitAsync`: `Process.WaitForExitAsync` alone
  can stay pending after the child has exited, which holds the `Exited` report, and so the run's verdict,
  back for good; a cancelled fragment whose child ends on its own is the case that shows it.
  `ChildHasExited` and `DisposeAsync` read `HasExited` only. `[unchecked: neither race is reproducible on demand]`
- **The client's registration is renewed with the client's own call.** The groups the hub holds for a client
  are those it registered with. `RefreshRegistrationAsync` has the hub take the identity's groups now and a fresh
  token: the client keeps its id, and the hub keeps the transfers the new groups allow and ends the others.
  It may be made at any time, runs in flight or not. It is refused with an `InvalidOperationException` while the
  connection is down (a connection that comes back registers by itself), and with a `HubRequestFailedException` for an identity
  that holds no group, which leaves the groups the hub held until the client's next token renewal withdraws them.
  A client the hub does not know (`IsRegisteredAsync`, which asks the hub's `Heartbeat`, the only public sign of a
  registration) holds no groups to be stale, and the same call registers it again.
  `[CI: RefreshRegistrationTests, GroupRefreshTests, RegistrationTests]`
  `[unchecked: the withdrawal at the next token renewal]`
- **The node must run on Windows**: no POSIX-only API (FIFO, signals). `[local: the node's
  suites, run on Windows]`
- Keep `MaxInFlightBatches` non-null: a null bound lets a sender race ahead of a slow receiver.
  `[local: MemoryCeilingTests, macOS only]`
- **A relay task tags its own fault with a `FaultOrigin`**: `Local` when its own child process failed
  (an exit code check or a plain I/O exception), `Remote` when the transfer itself failed
  (`TransferFailedException`, an `OperationCanceledException` - never this code's own doing, since
  no token reaches `SendAsync`/`ReceiveAsync` - or an `ObjectDisposedException` thrown by the send
  handle itself, disposed under the call when its transfer was torn down). The coordinator's
  outcome rule tells a run's cause from its consequences by this, not by which fragment reports
  first. `[CI: PipelineNode.Tests, DtPipe.Coordinator.Tests.RunOrchestratorTests]`
- **A relay that catches a `TransferFailedException` keeps its category by the edge's alias** (`FragmentRun.EdgeFailures`, then
  `FragmentOutcome`), read from the property and never from the message, which goes on into the first fault unchanged. Any other
  exception, a cancellation and a framing the counter refused included, leaves the alias with no entry. The host puts the
  categories in words (`src/DtPipe.PipelineNode.Hosting/CLAUDE.md`). `[CI: EndToEndEncryptionTests]`
- `ConnectAsync` connects the replica's client and launches nothing; `Launch` spawns a run's child and
  `WireAsync(run, alias, transferId)` hands it one edge's transfer, `true` when it was the last edge the run
  declares. An alias the run does not declare is refused (`ArgumentException`) before the handle is claimed, so the
  handle stays for the edge that exists. `[CI: WireEdgeAliasTests]`
- **A run is its launcher's to dispose.** Disposing the node closes its client and releases the handles no run
  claimed; it ends no run. `[unchecked]`
- **A test whose verdict depends on how soon a child starts or how soon its end is seen joins
  `ChildExitTimingCollection`**: an elapsed-time bound on a child, or a short run timeout. While a child is being started, the process
  observes no other child's end until that start returns, so such a test beside another class's launch can fail on that
  launch's speed. The collection runs its classes one at a time, after the parallel ones: while one runs, no other class of the project starts
  a child. The children of one test are not separated. A class that stops a child (SIGSTOP) joins it whatever it bounds: until
  that child goes on, the runtime's reaper spins under the lock every start takes, and no class beside it starts a child. A class that meets this criterion and stays out because
  serialising it costs more than the exposure says so in its summary, and a duration or timeout failure there is a
  finding, not noise. `[unchecked: a class that depends on child timing without joining the collection]`

`tests/DtPipe.PipelineNode.Tests` spawns the real `dist/release/dtpipe` against an in-process
TransportR hub (`NodeTestHost`, where `HandWiredNode` wires a run by hand) or a real `DtPipe.Coordinator` hub (`CoordinatorTestHost`, from
`DtPipe.Coordinator.Tests` - referenced as a project, not duplicated), whose replicas are `TestNode`s that
answer the node channel with the host's own run protocol; build the binary first. Both
projects are outside `DtPipe.sln`; `run_unit_tests.sh` discovers them, so the test job of `build.yml` runs them on
Linux, after it publishes the binary.
