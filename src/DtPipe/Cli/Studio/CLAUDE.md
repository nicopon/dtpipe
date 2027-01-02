# DtPipe (CLI) — studio

Mechanics for editing `dtpipe studio`. The rules themselves are in the root `CLAUDE.md`; the rest of
the CLI's mechanics are in `src/DtPipe/CLAUDE.md`.

## Studio

`dtpipe studio [folder]` (`StudioCommand`, `Cli/Studio/`) serves a local page over a folder's YAML
jobs and runs them through `IStudioEngine` (`StudioTools.Engine`, never null: a test double implements all of
it). `StudioEngine` samples and validates through `JobAnalysis`, the path the `dry-run` tool shares: never a
second sample path, and runs through `JobAnalysis.ResolveForRun` and `JobRunner`. `StudioServer` runs
one engine action at a time (409 otherwise), as the debug state and the quit require. Kestrel is referenced
for this server alone.

The page is the designer: `DesignService` (`DtPipe.Jobs`, the coordinator's own model) composes the
cards and takes a job apart, never the page. `ComponentEndpointRules` gives it dtpipe's readers and
writers through `JobCutter.OwnersOf`, so a source or sink card holds the blocks a cut would put on
that side, and `BranchSides` names the keys of each side for both.
A branch declares its `parameters:` in a card's own YAML and opens as a raw branch card, since no typed card holds
the key: `Compose` judges the composed branches (after `Join`) with `ParameterValues.Read` and `Union`, so a declaration
on a `brick:` branch, an undeclared token or two declarations of one name are errors of the composition, and no card
carries a second form of a declaration. `[CI: DesignServiceTests]`

The page runs dtpipe with the person's access, so the server is guarded like a shell:
- **No cookie.** The token rides in the URL fragment, the page keeps it in `sessionStorage` and sends
  it in `X-Dtpipe-Studio` on every `/api` call; cookies are shared by every port of a host.
- **Only its own address.** `Host` must be `127.0.0.1` or `localhost` at its port (DNS rebinding);
  another `Origin`, or `Sec-Fetch-Site` other than same-origin, is refused; no CORS header, ever.
- **No inline script or style**, and every value from a job or a source set as text in the page,
  never as HTML: a sampled value is untrusted. The page builds nodes (`el`, `fill`, `svg` in
  `dom.js`) and positions them through the CSSOM; `replaceChildren` takes nodes, never a list.
- **The folder only.** `StudioFolder` reads `.yaml`/`.yml` files under it: no segment starting with
  a dot, no symbolic link below it. The empty builder reads no `appsettings.json` from the folder.
- **The folder is in a slot, every request holds it, and the current directory moves with it.** `WorkspaceSlot` holds one
  `StudioWorkspace` (`StudioFolder`, `StudioLocalFiles`, `StudioVariables`); the server reads it through the slot at each use, and every `/api` request holds a `OneShotLease` on it to its end unless its route in `StudioRouteTable` declares `RouteLocks.None` (the workspace's and connection routes, components/quit, and what the page polls), so a new route holds `RouteLocks.Workspace` by default. The page opens another folder through
  `/api/workspace` (`GET`, `POST …/test`, `PUT`): a path that is no readable folder is refused (400, 404) and changes nothing.
  A change is refused with 409 naming the cause when the page says its changes are unsaved, a run goes on, the engine slot is
  held (`TakeSlotFor`, shared with the coordinator's change), or the agent's turn runs or a card waits (`TryClose`, run under the
  slot's lock once no request holds it); it waits a few seconds for the requests in flight (`SlotHolds`, the coordinator's
  slot's counting too), and refuses one that arrives meanwhile, sent for the folder left; the page writes no view from the
  moment it asks (`holdView`), so nothing of the old folder lands in the new one. It then calls `Directory.SetCurrentDirectory`, which is
  process-wide: a job's relative paths, `SessionResolver` and the agent's MCP tools (their confinement, `list-cursors`) read the
  current directory, so a folder or a path kept from before a change (a field, a closure, a cache) reads the old folder. The agent is
  replaced by a new one on its model (`AgentSlot.RenewAsync`: a plan or an answer of the old folder never reaches the new one),
  a finished run is forgotten, and the new folder's samples and drafts are purged as at start (`Opened`); the page then reloads
  whole. A suspended real run stays in the old folder's `.dtpipe/studio/` and is found again there. At start the folder is the
  argument, else the current directory, and `StudioCommand` sets the current directory; `studio.json` keeps only the folders the
  page opened with *Remember* ticked (`ReadFolders`, no bound, most recent first, the folder in place left out of what the view lists), and no folder is opened again at start. The
  dialog deletes a recent folder (`DELETE /api/workspace/recents`, by its path, whether or not it is still on the disk).
  The header's folder name shows the root `GET /api/workspace` gives as its tooltip.
  `[CI: StudioWorkspaceTests, StudioSettingsTests]` `[local: page_smoke.mjs workspace-switch]`
  `[local: StudioWorkspaceTests, run on Windows]` `[unchecked: Linux paths, a folder through a link or on a network share, the card-waiting refusal]`
- **The server writes, from cards.** `PUT /api/job` composes the page's cards and writes that text
  (`WriteJob`): whole and atomic, only where a job could be read, into a folder that exists, against
  the hash the page opened (409 otherwise), never over a file with a new job. The one replacement the
  page offers after that 409 is of a file the agent saved while the cards held the person's edit: it
  reads the file again, names what is lost, and writes against that hash once the person agrees.
  What the studio keeps for a job (`StudioLocalFiles`) lives under `.dtpipe/studio/`, which
  `SessionStore.EnsureIgnored` keeps out of git; nothing there is reached through a link, and a link
  refuses the save before the job is written.
- **A variable's name is the contract.** `StudioVariables` reads a job's `${{…}}` with the run's own
  grammar (`VariableTokens` in `DtPipe.Jobs`), and an action arms each chosen value for
  its own call chain (`LaunchValues.Arm`, an `AsyncLocal` like `NonInteractiveGuard`) which
  `LaunchValueInterpolator` gives the real resolver ahead of the environment, in the one chain
  `CompositeStringContentResolver.Standard` builds for the DI and for `JobFileParser`. Nothing writes the process environment, so a request beside the action never
  resolves its values; the Variables tab reads the real environment only.
  **A `${{param://name}}` is a variable of its own kind (`param`), never one of those**: its branch declares it,
  `StudioVariables.Of` reads the job's union with `ParameterValues` and shows the declaration (type, an `enum`'s values, the
  default), the text a person chose is kept under `param://name` and only as text (a value is never a secret, so the launch route
  refuses a keyring alias there), and `LaunchParameters` hands it to `ParameterOverride.Arm` beside `LaunchValues.Arm`, at each action
  that arms the variables. **A value never enters the `LaunchValues` dictionary**: the resolver ahead of `ParameterInterpolator` would
  give it without its type having judged it. A parameter with neither a chosen text nor a default refuses the action by its name
  before anything is read, written or created, and a text its type refuses does the same. A brick's branch declares on its node,
  so the studio takes its declaration from the catalog: `CatalogBrick.Parameters` is what the coordinator's catalog route
  carries from the node's announcement, `BrickSampling.DeclaredBy` keeps it for the bricks a job places (none without a catalog,
  for a brick the catalog lacks or whose node is offline), and `StudioVariables` joins it to the text branches' declarations in the
  one `ParameterValues.Union`, so two bricks declaring a name two ways refuse by their keys. **A brick's value is judged, never armed**:
  the job run here holds no declaration the engine could hand a value to, so `LaunchParameters` returns only the names a text branch
  declares; the value reaches a brick as `BrickValues` (the names its catalog declaration lists, never judged here) in the optional body
  (`BrickReadRequest`) of the coordinator's preview and sample routes, which the card's preview (`path` names the job), a sample and a trial
  run send, and the brick's node judges it; the check of a publication sends none and reads the defaults. `Fingerprint` and the run's digest
  carry those values, so a level or a confirmation kept under another value is not reused. `[CI: StudioServerTests, StudioVariablesTests, StudioBrickTests]`
  `[CI: StudioServerTests, StudioSampleTests — the values reach every branch of a DAG]` The
  launch file holds an alias or a typed text, never a keyring value; the page sees names and
  aliases only. The keyring is opened only for a job that needs it, and its alias list is kept for the session
  (read again once when a name is missing): opening it can ask the person and wait.
- **The person names the coordinator, by flag or from the page; a token and a key go to that origin only.** `--coordinator <url>`,
  or a connection made in the page (`PUT /api/coordinator/connection`), gives the studio a `CoordinatorLink` to that origin: the
  coordinator's metadata (RFC 9728) and contract number (`CoordinatorApi.Contract`, refused by name when it differs), its
  provider's discovery (issuer equal, no HTTPS downgrade), then authorization code with PKCE through
  a new tab, back to `/callback`, the one path reached without the session's token: a GET, the
  `Host` check kept, a single-use `state` that a wrong one leaves waiting, `iss` checked when sent.
  `--key` takes a reference (`${{NAME}}`, `keyring://`, `@file`) and refuses a value, as `--client-secret` does, and
  is read once at start (`CoordinatorFlags`, which `dtpipe mcp` reads its two flags through): the studio then opens no tab. The page sends a key as a value, once.
  The metadata's `dtpipe_auth` must name `key`, and the key is exchanged (client credentials) only at the token endpoint of the
  authorization server that is the coordinator's own address, its discovery's issuer equal and the endpoint on that origin; it is
  presented again to renew. The tokens and the key live in the process only, never in a response or the page; the access token is
  renewed two minutes ahead, a 401 renews once and sends once, a refused renewal signs out with its reason.
  The link's client sends to the coordinator's origin only, follows no redirect, and always carries
  the CSRF header. `[CI: StudioCoordinatorTests, StudioKeyTests]`
- **The link is in a slot, held by whoever uses it, and a key stays bound to its origin.** `CoordinatorSlot` holds the link
  (`StudioTools.CoordinatorAtStart` is only what the studio starts with: read the slot, never that field). A request that
  awaits the coordinator holds the link to its end (`RouteLocks.Coordinator` in `StudioRouteTable`, the callback and `DesignForAsync` where the link is awaited), an engine action holds the
  engine slot, and a replacement, taken under the engine slot, is refused with 409 while either is held, so a publication, a
  library read or a sample never finds its link closed. A replacement stops the sign-in the old link was making, makes the old
  link forget its tokens and closes it. At start the coordinator is the one `--coordinator` names or, with no flag, the one
  remembered in `studio.json` (`StudioSettings`, `UserStatePaths.Root()`: the active coordinator, an origin and `browser` or `key`,
  never a key); a flag
  never writes the file, and a connection of the page writes it only when *Remember* is ticked. A remembered key sign-in starts
  in the background and reads `signing-in` meanwhile, and a coordinator that does not answer never stops the start. The key is the
  keyring's, under `studio.coordinator:<normalized origin>`: another origin finds none and asks again, and a remembered key that
  is missing builds no link, described as needing its key (`needsKey`). The page connects, tests, changes and disconnects
  through `/api/coordinator/connection` (`GET`, `POST …/test`, `PUT`, `POST …/disconnect`), reads back whether a
  key is kept and where (`none`, `stored`, `flag`, `session`), and names no alias; a disconnection closes the link for the
  session under the replacement's refusals (409) and keeps the file and the keyring's key, and the header's coordinator zone
  (`#coordinator-link`) is the button that opens the dialog in every state, the actions of a state sitting beside it; no answer, refusal or message of these routes holds the key (`Mask`, then the
  sanitizer). `[CI: StudioCoordinatorConnectionTests, StudioSettingsTests]` `[local: page_smoke.mjs coordinator-connect]`
- **A link that does not answer says so as a transport failure, never as an error of what was asked.** Each exchange of the
  `CoordinatorLink` goes through `ExchangeAsync`: an answer of any status clears `CoordinatorStatus.Unreachable`, none (refused,
  unresolved, timed out) keeps its words there and throws a `CoordinatorLinkException` naming who did not answer. A person who is not
  signed in has no exchange to fail, so `/api/bricks` probes the coordinator's metadata (`ProbeAsync`, `ProbeBound`, no token, no
  polling) and the header says "unreachable" from the opening. The page reads the status again after each exchange it makes with
  the coordinator (`linkRead`, and a 502 through `onLinkDoubt`), never on a timer but while a key signs in by itself or a sign-in is awaited. A request that got no answer from the studio
  itself is `STUDIO_SILENT` in `api()` (`transport` on the error): every module shows that message, `compose` keeps the last
  verdict and returns it `unanswered` (a save or a preview then stops quietly, with no "Save anyway?"), and the header's
  `#studio-link` holds until an answer comes. The model's provider is the third link: `loadModels` reads its list at the opening
  (`ILlmClient.ListModelsAsync` throws when the server does not answer), and `#agent-link` and `#agent-warning` say that it does not,
  that the configured model is not in the list, or that the studio has no agent. `[CI: StudioCoordinatorTests]`
  `[local: page_smoke.mjs link-studio, link-coordinator, link-agent-down, link-agent-model]` `[unchecked: the page's header after a signed-in coordinator falls, which the status test covers server side only]`
- **With no coordinator connected the studio is whole, minus the bricks, the library and the publication.**
  `/api/coordinator` has no address, `/api/bricks` an empty catalogue, `GET /api/publish` no publication, and
  `/api/coordinator/login`, `/api/library`, `/api/library/job`, `/api/library/open`, `POST /api/publish`,
  `POST /api/publish/check` and `POST /api/publish/edges` answer 404 "No coordinator is connected", read at each request, so
  they follow the connection. Jobs, cards, variables and samples never ask for the link; a route that needs it refuses the same
  way. `[CI: StudioServerTests — jobs, cards, variables, samples and the eight refusals]`
  `[unchecked: import, debug and run without a coordinator; that a new route needing the link refuses]`
- **The coordinator decides what a brick is; the studio reads its answer.** A card that is a brick is written as the reference to
  it (`input: brick:<node>/<id>` for a source, `output: brick:<node>/<id>` with `from` for a sink): `DesignService` writes it from the
  catalog's node, id and kind through `BrickRef.Branch`, the function the coordinator's catalog uses, and is the one composer. Before taking a job apart, the studio sends its reference branches to
  `/api/bricks/recognize` and gives `DesignService` a `StudioBricks` that finds each answer again by the top-level branch's YAML, a
  key and never a matching rule (`Match` sees each top-level branch whole: `StudioBrickTests` pins it). Nobody signed
  in, or no answer: no reference is a brick, and each opens as a raw branch card, which composes back as written. `Find`/`BranchOf`
  read the catalog read last, kept after a sign-out, so a brick card still composes and saves. **Only a branch that is a reference
  is sent** (`ForRecognition`, by `BrickRef.Of`): a branch of this machine, a connection string included, never leaves it.
  A reference never reaches the engine: a sample, a debug run or a real run of a job in which a branch still references a brick that
  no card bound is refused by name (`RefuseReferences`), and so is a branch that uses the scheme as no reference does
  (`BrickRef.Misuse`, the coordinator's own judge: one that reads a brick and says more), through `RunnableHere`, which
  `/api/design/compose` asks too: its refusal is a warning of the composition, so Problems says it before a run. The catalog carries no schema, which depends on the rows: a brick card
  reads its node's first rows when a person asks (`POST /api/bricks/preview`, `CoordinatorLink.PreviewAsync`), kept nowhere.
  **Beside a brick, a card that reaches this machine is said at once, never refused**: every other branch of such a job runs on
  a runner, which holds no data, so `DesignService.Compose` warns of each card whose own branch has an input, an output, a place
  on the host or an init script (`RunnerReach`, the list a runner's fragment is refused by) and gives it as
  `StepInfo.RunnerRefusal`, which the page draws on the card; the palette says it above its sources and outputs while the job
  uses a brick. The page's preview still samples such a job, while the agent's checks refuse it (`src/DtPipe/CLAUDE.md`).
  `[CI: StudioBrickTests, StudioRunTests, DesignServiceTests, RunnerReachTests]` `[unchecked: the card's mark and the palette's line]`
- **The page shows what a node announced of a brick, and derives nothing.** `CatalogBrick.Parameters` and `CursorUse` are read
  as sent: one bookmark when the state is `keeps` or `reads`, none for `none`, and the dashed bookmark with `?` for an absent
  or unrecognised state (`cursorStateOf`), which is neither a cursor nor the lack of one. A cursor mark is never drawn from a
  parameter's `per-value` marker. The marks are built by `mark` (`dom.js`) from SVG nodes in `currentColor`, with an
  `aria-label`, so the page's policy needs no exception. A card's `name=value` chip reads the value chosen in Variables
  (`state.vars`), else the default the node announced (italic), else says `unset`; the page chooses no value and the inspector
  holds no selector, its **Parameters** and **Cursor** sections pointing at the Variables tab. The palette's search, facets and
  folds live in `paletteUi`, which a draw of the palette keeps; a node listed under two groups is folded per group, and a
  catalog that sends no group is listed by node alone. A group or a node opens by default while the palette holds at most
  twelve nodes, the rule of the coordinator's Nodes page. `[CI: StudioServerTests — the page's static policy]`
  `[unchecked: the palette, the marks and the card's chips]`
- **A brick samples here through the run's own binding.** `BrickSampling` turns a source brick's
  branch into `input: arrow:-` and a sink brick's into `output: arrow:-`; `SampleAsync` binds them as
  `--bind-input`/`--bind-output` do (`AliasBindingApplier`, before validation): never a second
  binding path. A source's rows come from its node through the coordinator, at most
  `CoordinatorApi.MaxSampleRows`; a sink's end in a throwaway file. Those files live under
  `.dtpipe/studio/samples/`, created owner-only, deleted when the sample ends and purged when the
  studio starts, never reached through a link; so does the directory a publication's check works in. A brick's branch is
  out of the Variables tab: its node resolves those. `BrickSampling.RunBoundAsync` is that binding, for the page's sample and
  `dtpipe mcp`'s `dry-run` alike, and `BrickSampling.RunnableHere` over a link its judgment (`Cli/Coordinator/`, which names
  neither host): a host passes its link, its values and where its files go, never a loop of its own.
- **A preview reads only the bricks its cut needs, and runs without one its node does not send.** `RunBoundAsync` asks the cut
  (`rewrite`) before any read, so a brick a stop leaves out or a level held stands for is never asked for; the bricks of different
  nodes are read together, those of one node one at a time. A brick the coordinator answers it could not read
  (`CoordinatorLinkException.Answered`) is left out of the cut (`DebugCutter.Cut(without:)`) with every branch that reads it,
  unless a level held stands for it, and the rest runs; a branch whose every reader was left out ends the run there, as a stop
  does, so a brick that only fed a join with the failed one still shows its rows. `/api/debug` answers `leftOut` (each branch and
  why), and the page marks those cards and says the preview is partial, never done. A link that does not answer or refuses the
  session, a cut that leaves nothing to run, and a caller with no cut (a sample, the agent's and `dtpipe mcp`'s `dry-run`) fail,
  naming every brick that failed; a real run reads its bricks itself and stops at the first.
  `[CI: StudioBrickTests, StudioDebugTests]` `[unchecked: the page's marks, which page_smoke.mjs plays without a coordinator]`
- **What a publication would refuse is the runner's dry run, replayed, never a rule of the studio's.**
  `POST /api/publish/check` (`PublicationCheck`) runs the command a runner runs for a library save's check (`--job`,
  `--dry-run 1`, `--edges-only`) with the binary the studio runs as, as a child process in a directory of its own, each source
  brick bound to the first row its node sends through the coordinator and each sink brick to a file there: the refusals are
  the engine's, worded by `ShownFailure.OfConsole` (below). The runner's own code (`DelegatedJobs`) is the distributed family's, which the
  CLI does not reference, so the arguments are restated here; what the coordinator checks around that dry run (its structural
  phase, each sink brick's target) is not played. A reference no catalog brick of its kind holds is left for the dry run to
  refuse, or named by `RefuseReferences` when no node offers its key. Only while a person is signed in (409 otherwise): without
  the bricks' rows the verdict would be another check. It is bounded (`PublicationCheck.Bound`), cancelled with its request,
  and starts a process: it is asked for, never run at each edit. The page asks for it from Problems and before *Publish*'s
  questions (`checkPublication` in `publish.js`), where a refusal stops before the first; Problems shows it as a second verdict,
  apart from the composition's, for the composed text it judged, and says there is none while signed out. A job whose ends are
  no bricks runs here and is refused by it: a verdict of publication, not an error.
  `[CI: StudioPublicationCheckTests — the real binary]` `[unchecked: the page, which page_smoke.mjs plays without a coordinator]`
- **What the coordinator's nodes would do with a job's edges is the coordinator's word, which the studio shows and never judges.**
  `POST /api/publish/edges` asks the coordinator, for the saved job or the cards' composition as `/api/publish/check` does, for the
  judgment a launch would make now of each edge (`CoordinatorLink.EdgeProtectionsAsync`: the rule of the plan route, over the replicas
  connected now) and hands it to the page as written. A read: no process starts, nothing is kept, and only while a person is signed in
  (409 otherwise). A job holding a credential written as a value is not sent (`JobSecrets.LibraryRefusal`) and the answer says it was not judged.
  The page shows it as a third verdict of Problems, apart from the composition's and the publication check's, asked with that check
  and before *Publish*, never at each edit: an edge is broken when the coordinator gave it a refusal, shown as written, and the page
  compares no two levels and reads no refusal's text. **A broken edge never stops a publication**: it is said in the status and
  in Problems, and recalled in the success message while it holds, since arming is where the coordinator refuses and the nodes'
  state is live. An answer the link cannot read is a named error, never "no broken edge".
  `[CI: StudioPublishTests, StudioCoordinatorTests]` `[unchecked: the page, which page_smoke.mjs plays without a coordinator]`
- **A failure shown to a person is worded once, by `ShownFailure` (`DtPipe.Jobs`).** The cause alone: the innermost exception's first
  line, or the last link of a flattened chain without its type, a YAML failure with its line, and for a child's console
  (`OfConsole`) without its log lines, its verdict lines, its wrapped lines' breaks or the `--edges-only` the check runs under, which reads
  as a published job. The studio's engine asks it of a sample (`JobAnalysis.SampleAsync(forPerson:)`, `RunOutcome.FailureText(forPerson:)`),
  `StudioServer.Shown` of a run, an import and an unforeseen fault, the coordinator of a job that is not readable and of the runner's report. The
  model's path keeps the whole chain. The form is read off the message, never off a provider or an exception type held in a list.
  The messages `ToolError` writes for a model (the key list of a branch, `Call 'help'`) are not reworded here.
  `[CI: StudioFailureWordingTests]`
- **A publication sends no binding.** A reference names its node and its brick, so `/api/publish` sends the saved job alone
  (`LibrarySave.Bindings` stays absent): the coordinator keeps the mode of each reference and writes its pin. `[CI: StudioPublishTests]`
- **A publication sends the job saved in the folder, nothing beside it.** `/api/publish` reads the
  file again and refuses one whose hash is not the one the page saved; the layout and the launch
  file stay on this machine. The first publication of an id creates only (`If-None-Match: *`); a
  later one replaces only the commit published last from here (`<job>-publish.json`, under
  `.dtpipe/studio/`), and a 412 is replaced only when the person names the commit in place. A 422 is
  the coordinator's check refusing the job: the report is shown and nothing was published.
  **A credential written as a value is refused before anything is sent** (`JobSecrets.LibraryRefusal`, in `DtPipe.Jobs`):
  a 422 with the same `{ error, report }` shape, the report naming each `branch.path` and never the value, and advising
  `JobSecrets.UseAReference`. A library is shared and keeps its history, so a published secret cannot be taken back. The judge is
  best-effort in both directions. `/api/publish/check` gives the same report before it samples a brick, and the coordinator judges
  every save again, for a client that is not the studio.
  `[CI: StudioPublishTests, StudioPublicationCheckTests]`
- **A command line imports through `--export-job`'s own path.** `POST /api/import` takes the
  arguments as the array the page split (never one string to cut here) and answers the text
  `CommandLineJob.Export` gives, which `Program.cs` shares for its refusal of `--bind-input`/
  `--bind-output`; a `${{…}}` stays as typed, and nothing is saved until the person saves the new
  job. `[CI: CommandLineJobTests, StudioServerTests]`
- **Workspace operations keep local metadata confined and hash-guarded.** `GET /api/jobs` lists jobs,
  existing subfolders, and each job's publication link (`id`, `commit`, `localModified` against `StudioPublication.LocalHash`)
  for the active coordinator. `POST /api/job/rename` and `DELETE /api/job` confine paths to the folder,
  verify the open file's hash, refuse active or suspended real runs, and migrate or remove `.dtpipe/studio/`
  files (forgetting held checkpoints) and `view.json` entries. `[CI: StudioServerTests, StudioPublishTests]`
- **A library pipeline previews without writing and pulls with optimistic locking.** `GET /api/library/job`
  reads a pipeline's YAML and commit without writing to disk. `POST /api/library/open` writes `<id>.yaml`
  (or `path`) through `WriteJob` (create-only when `overwriteHash` is absent, 409 on collision; optimistic
  replace when `overwriteHash` matches the file on disk) and keeps the commit and local hash in
  `<job>-publish.json`, so the UI shows sync state and the next publication sends `If-Match` for it;
  a link under `.dtpipe/` refuses before the job is written. `[CI: StudioPublishTests]`
- **A run is the saved file, confirmed first, one engine action at a time.** `POST /api/run/prepare`
  re-reads the file (its hash is the page's), resolves every variable and lists what each branch writes:
  the output through `ConnectionStringSanitizer.Redact`, the writer's block as the file holds it (never
  interpreted), a sink brick as a throwaway file, and a source brick reading its node's rows through
  the coordinator. Its digest, an HMAC of the text and the launch values by name under the session's token,
  is what `POST /api/run` must carry: another text or another value is a 409. The run goes through
  `IStudioEngine.RunAsync`: `ResolveForRun` validates the job, then the SQL safety policy judges it, and
  only then `JobRunner` runs it. It holds the sample's semaphore (409 for a sample, a run or a quit beside
  it), and reports each branch's failure through `ConnectionStringSanitizer.Sanitize`.
  **A stop asked while the run was unfinished ends in 130**, whether the engine threw (a linear
  job) or answered 1 or 0 (a DAG); a run finished before the stop keeps its code and a later stop
  is a 409. `[CI: StudioRunTests]` `[local: studio_check.py]`
- **A run that reads a source brick is a sample.** It reads at most `CoordinatorApi.MaxSampleRows` rows, so
  `PlanRun` refuses (409) such a job when any output is not a sink brick's throwaway file, naming the source bricks,
  the bound and the refused outputs; the prepare result carries `sample` and `sampleRows`, and the page says nothing
  real is written. A staged run of it keys its levels as a sample's (the bound and `SampleSalt`), never as `real`, and
  its digest still binds the source bricks. A review binds no sink: the cut has no writer left. `[CI: StudioRunTests]`
- **A run writes the targets it names, never more.** `targets` of `POST /api/run/prepare` and `/api/run` are branches that write:
  absent or all of them is the job's own run; an empty list, an unknown branch or a branch that writes nothing is refused (400),
  and so is any list beside a sample (409). A choice is cut by `DebugCutter.Cut(only:)`, which leaves out the other targets and what
  only they need, never run (a plain run) or held (a review); the digest binds the list, so a run sent with other targets than it
  was confirmed for is a 409. **The guarantee is read off the cut** (`RefuseWritersOutside`): a cut that still writes through an
  unchosen branch, because a chosen one reads it, is refused naming it, whatever pulled it in; so is a cut that moves a cursor
  (`RefuseCursorsOthersRead`) that an unchosen target reads downstream, which would skip rows on its next incremental run.
  `[CI: StudioStagedRunTests]` `[local: page_smoke.mjs write-choose]`
- **A preview is the real sample of the job, cut only at the pinned cards, never the job's run.** A
  watcher (the page's pin) sits at a card's read (level 0) or at the end of its branch. `DebugCutter` cuts a branch
  there into mini-branches joined by `from:` (`__level` is reserved), each with a checkpoint in the
  studio's own session, through `JobCutter.Cut` and `BranchSides`: the head keeps the reader and what
  bounds it, the last piece keeps the branch's alias, output and writer side. With no watcher nothing
  is cut; a branch with a processor, no transformer or one `JobCutter` refuses runs whole and keeps
  an end checkpoint only. A run stops at a card (`upTo`) and drops what the stop does not need (`Dropped`),
  reading each branch it needs back from the highest level held (`Unread`: no input left to bind).
  **A stop is for its run only**: it is not added to the watchers, and the checkpoint it wrote is deleted
  unless a level held has the same key. It runs through `SampleCoreAsync` (bricks bound as a sample binds them),
  the bound applies to each source alone (at most `DebugMaxRows`, a thousand rows shown per stage) and a
  checkpoint read back is not bounded again. With no stop the run reaches the end of the job: only the branches
  that write or that nothing reads start it, so a branch whose reader reads a checkpoint back is left out.
- **A preview stops when its request is abandoned.** The page's *Cancel* and a reload abandon the request, the server hands its
  `RequestAborted` to the engine through `SampleCoreAsync`, and the engine stops at its next batch of rows; a source query that has
  not answered its first row cannot be interrupted by the reader, so the slot stays taken until it does and the next action is a 409
  that names the preview. The answer carries `rowCap`, the most rows the engine reads of a source, so a card that stopped there says
  "+" and the drawer says why. `[local: page_smoke.mjs cancel-preview]` `[unchecked: that the engine stops, played by hand against a slow source]`
- **The server says where a card's rows are; the page never rebuilds the cut's names.** The view lists
  `places`, one per branch read and end, with the digest of what its rows depend on and, after a run, the `alias` of
  the piece of the report that holds it (first stage for a read, last for an end) or null when the run did not
  produce it (read back from a level held, upstream of a stop). A null place keeps the rows it showed, while
  its digest is unchanged. `POST /api/debug/plan` answers the places of a text and nothing else: pure, no engine
  slot, no file of the job's. After an edit the page compares digests as strings and clears the rows they no longer
  support. `[CI: StudioDebugTests]`
- **A staged run is the job's own run, and nothing leaves the process before its last stage.**
  `POST /api/run/prepare` and `POST /api/run` take `debug` and `review`; the saved file only, and the
  digest also binds the mode, the watchers and the keys held. `DebugCutter.Cut(write: true)` makes the
  cut at the pinned cards. With `review` (`beforeWriters`) every branch that has an output ends at its
  end with a checkpoint and no writer (upstream branches included; one that runs whole keeps its processor and
  loses only the writer's keys and blocks, `WithoutWriter`; a job no branch of which writes is refused), because the engine neutralises nothing
  outside a sample. The cursor and its state file move with the piece that writes the branch
  (`JobCutter` puts them on the head, which would advance them for rows no target received). The
  engine reports the key of each committed checkpoint through `RunOutcome.Checkpoints`. A level of a real run is keyed to every row and to a salt (an HMAC
  under the session's token of the launch values and the state files a cursor reads), so it serves no sample and no
  other values; a write that reached the end of the job deletes the levels that fed it, one that stopped
  or failed keeps what it completed as `real` (`DebugState.Real`), and until it is continued or abandoned
  (`resetAll`) a sample, a change of watchers and any run but its continuation are a 409.
  **A review's holds are the run's, never pins**: they are watchers for the run only, leave `state.Watch`
  before it is saved, and `Judge` keeps a held end of a writing branch without a pin while `Real`. The
  continuation is refused (409) unless every writing branch **it names** holds its end, so no row is written unread; one that
  names none is every writing branch.
  **A continuation writes the targets it names and leaves the other held rows held**: a written target's level is forgotten, an
  unwritten one stays (`WaitsForWriter`) and the run stays `real` while any remains.
  `view.queue` lists, while `real`, every writing branch of the saved file with its key and the rows
  counted once when the review ended (`HeldLevel.Rows`, a count in the clear file, never a row).
  `POST /api/debug/rows` reads the first rows of a held key, the only way a person sees them before the
  write. A failed last stage leaves the target as its writer does in a plain run, and the held rows for a
  retry. `[CI: StudioStagedRunTests]` `[unchecked: the page, a writer other than the local ones tried]`
- **A stop is a new run, never a paused process.** A review is a run that ends before its writers; the
  continuation reads the checkpoints back from the highest level held and writes. A watcher has a branch,
  a place and the card it sits on, nothing else.
- **A level's digest comes from the job as written, never from the cut.** It hashes the branches the
  level reads, the reader side, the transformers up to it and the rows asked, so pinning another card
  invalidates nothing. The launch values are in both, as a salt: a real run's under the session's token (it
  does not survive the studio), a sample's by name under a key derived from the debug session's own
  (`StudioVariables.Fingerprint`: a typed text and a process variable by value, a keyring alias by its name, never
  its value, so the keyring stays closed and a value changed under the same alias is not seen). A job with no
  variable has no salt. `/api/debug/plan` takes the job's `path` for the same reason, and the page asks it again once
  a launch value changed. A salt creates the session's key file, so that route is pure of the engine and the job, not of user state.
- **A checkpoint is valid or does not exist.** `POST /api/debug` and `POST /api/debug/state` settle the
  watchers and held levels against the text under the engine slot, delete from the session what the
  text, the rows or a reset no longer supports (a reset takes everything downstream with it), and
  answer what is held; the page never decides validity. `.dtpipe/studio/<job>-debug.json` keeps the
  watchers and each held level's key and digest (and, for the end of a branch a review holds, its row count), never the text, and does not exist for a job that
  holds none; a job not saved yet keeps it under
  `drafts/<id>`, adopted at its first save and purged when the studio starts. The cut is never saved
  or published. `[CI: StudioDebugTests]`
- **One state, one drawing, one counter per request; nothing the browser keeps is true.** The page
  keeps what it knows in `state` (`wwwroot/state.js`), one part per screen, and only the module of a
  screen writes its part. A change names the zones it touches (`invalidate`) and `render.js` draws
  them once, in a fixed order; a zone holding what the person is doing (the inspector's focused field,
  the drawer's scroll) is invalidated by what makes it untrue, never by its own events. Each kind of
  request has its own `sequence()`, so a stale answer of one never drops the answer of another, and an
  answer about a job is dropped once another job is open. The page keeps nothing in `localStorage`:
  how it was left (the job open, tab, rows, selected card, pane sizes, the side panel chosen — `jobs`, `library`, `steps` or `none`) goes through `PUT /api/view` to
  `.dtpipe/studio/view.json`, whose values the server checks and rewrites, and which is read only as a
  preference. Modal dialogs (`dialog.js`, `recent-list.js`, `connect-dialogs.js`, `job-dialogs.js`) handle creation, CLI/YAML import, save-as, rename, delete, connection/workspace switching, and library inspection/pull. A new script needs its route in `StudioServer.Assets`.
  `[CI: StudioServerTests (every module is served, every import resolves; the view's bounds)]`
- **What the pointer does, the keyboard does, through the same function.** A card is a stop of Tab and Enter or Space chooses
  it (`selectCard`, which a click calls too); a wire is made by the inspector's Connect and undone by the × of its Inputs list,
  and both call `connect` and `disconnect`, the functions the drag calls, never a second wiring path. Every control has a name
  (`aria-label`, a wrapping `label` or a text with a letter in it; a tooltip, a placeholder or a symbol alone is no name), the
  status is a live region, and what holds the focus when its zone is drawn again gets it back. Text colours are tokens that reach
  4.5:1 on the panel, the page and the code background in both themes, and a solid fill (`--accent`, `--bad`, `--warn`) carries
  `--on-solid`, never a literal white. `[local: page_smoke.mjs keyboard — the tree's names and the contrast of what the screens draw]`
- **A drawer tab's actions never scroll and never leave the screen.** A tab draws its content, which scrolls, and its actions,
  which sit in a bar under it (`tabOf` in `dom.js`; a tab with no action gives its content alone), so a new tab inherits the rule
  by using it. The drawer's floor (`SIZE_LIMITS.drawer`) holds the tabs, a few lines and the bar, and the canvas keeps its own
  (`CANVAS_MIN`); both reach the layout as `--drawer-min` and `--canvas-min`, so a window too short for the size asked shrinks the
  drawer and the size kept in `view.json` stays what the person chose. The handle's drag and keys are bounded by what is
  laid out (`drawerRoom`, measured). **The rule holds for every panel that holds buttons.** A dialog is a head and a body that
  scrolls (`.dialog-body`, `.run-body`), the dialog itself never: the `.dialog-actions` that end a body stick at its foot, so a
  builder puts them last and nothing else does the work. The agent's input is `flex: none` under a log that keeps a small floor,
  and what a card or a plan waits for (`.agent-actions`) sticks at the log's foot.
  `[local: page_smoke.mjs drawer-actions, dialog-actions, agent-actions]`
- **A YAML text not applied holds the cards, so the two never say different things.** The YAML tab edits the composed
  job; what the person types is `state.cards.text`, never read off the editor, so a redraw keeps it. While it differs from
  the composed text (`editingText`), the canvas, inspector, palette and Undo are inert, Save, Preview and a message
  to the agent refuse, the agent's plan waits behind its notice (`moved`), and a run or a publication refuses and leaving the job asks, as with unsaved
  cards (`holdsEdits`); a text typed back to the composed one is none. *Apply* or
  *Revert* frees them. The tab's light is the composition's verdict on the cards and says only "not applied" while a text
  differs: a verdict on the cards would vouch for a text not on screen. `[local: page_smoke.mjs journey]`
- **What removes or replaces cards is undone, never asked first.** Deleting a card, the YAML tab's *Apply* and
  the agent's plan put on the cards go through one function (`remember` in `designer.js`), which keeps the
  cards before the change in `state.cards.history`; Undo puts them back through the step an open takes
  (`putCards`), unsaved unless they were saved and the file has not been written since. Undo waits
  while the cards differ from what the change left, so an edit made since is never lost. The history
  holds job values: it is bounded, no request carries it, nothing keeps it, and any other open empties
  it. A plan names the cards it adds, changes and removes (`cardChanges`), both sides taken apart by
  the server. `[local: page_smoke.mjs undo, agent-edit]`
  `[local: tests/studio/page_smoke.mjs - Node 22+, Chrome and a built dtpipe; types are checked by the
  editor alone (// @ts-check), no tool runs them]`
- **The agent writes a job through the page's paths, after a card, and no output at all.** A connected model gives the
  studio a `StudioAgent` (one conversation, in memory, a turn in the background read by polling `GET /api/agent?after=N`)
  over `StudioAgentTools`: dtpipe's tools as `McpToolProvider` offers them (F1) and the studio's own. `save-job` first asks
  `validate-yaml-job` (the tool's own check, never a second validator) and answers its refusal, with no card and no write,
  because composing cards keeps a branch no card describes as written, an option key the engine does not know included; a job
  in which a branch references a brick skips the check, as the page's own save does. It then takes the
  model's text apart and composes it back (`Decompose`, `Compose`) and writes it with `WriteJob` against the hash read when
  the card was made; it waits for `POST /api/agent/answer` (`AskAsync`), with no delay: no answer, no write, and Stop, a new
  conversation or the quit ends the wait. No tool runs a job for real: that is the page's `Run for real…`, which the role
  prompt names. A tool marked `[RunsPipeline]` waits for the engine slot (`TakeSlotAsync`), and a refusal of the slot names
  who holds it (`TakeSlot`); a turn and a person's run refuse each other. **A job in which a branch references a brick is bound before either tool sees it** (`StudioAgentTools.InvokeBrickJobAsync`,
  through `DtPipeMcpTools.ValidateBoundAsync` and `SampleBoundAsync`, the functions `dtpipe mcp` calls, with `AgentRoutes` as the
  `IBrickJobHost`): `validate-yaml-job` judges the YAML `RunnableHere` binds and gives its refusals as the tool's own failure
  (nobody signed in, a brick the catalog lacks, a reference used as none), and `dry-run` goes through `SampleCoreAsync`, the page's
  one sample path, with the slot the agent waited for held once (`slotHeld`: never two holders, so the model meets no 409 from its
  own turn) and the sample worded for a model (`IStudioEngine.SampleForModelAsync`, the `dry-run` tool's own wording), never the page's. A completed turn that called `validate-yaml-job` and never `dry-run` ends with a notice (`TurnSummaryModel.Caveat`),
  since that check reads neither a connection string nor a column. A turn has no step bound (`AgentExecutor.Unbounded`):
  the model's answer, Stop and the loop's own guards end it. `meter` of the status gives the conversation's turn, the steps of
  the turn and the prompt tokens the provider reported for the last call, against `num_ctx` where the provider takes one.
  The open job always goes with a message, with no opt-out (the agent works on what the person sees): the page sends it as
  cards, the server composes its text into the system message (`AgentExecutor.Context`), as data, under
  `StudioAgent.MaxJobChars`, or a line says none is open. A job a tool call carries as `yamlContent` is the plan:
  `StudioAgent.OfferPlan` keeps the last differing one as a revision (a save is read back from the folder instead),
  `GET /api/agent?rev=N` answers its text only above `N`, and the page puts it on the open job's cards unsaved
  (`followPlan`), or opens it as a new job; a person's edit since the agent last read the cards is never overwritten, by a
  plan or by a save read back (`moved` in `agent.js`, the one comparison): what the agent gave then waits behind the notice's
  Apply, which asks before it replaces an unsaved edit. A plan whose state the server gives as refused or failed never lands on
  the cards by itself (`follow` reads the server's `plan.state` and never revalidates the text): its buttons stay, the refused
  one disabled. `[unchecked: that guard, which no page_smoke scenario plays: its refused plan does not take apart into cards]`
  A plan with no header comment keeps the header comments of the steps it replaces (`openJob`). A turn that ends without a result gives
  the person's text back to an empty prompt. A text that `JobSecrets.Literals` flags reaches the model, open job or `read-job`, only
  after a card that names `branch.path`, never the value; the answer holds for that text, by hash, for the session.
  **The panel shows what the trace holds, never more**: every text of the conversation the page reads (the person's message, the
  model's words and question, a call's arguments and results, the plan's message) goes through `AgentTrace.Safe`, the trace's own
  mask, while the model keeps the words as typed; a message that spells a credential out is told so by a notice and is never held
  back. A job (a plan, a save card) is shown as written: it is the text to save. **The model's words are drawn from their Markdown
  as nodes, never as HTML** (`markdown.js`, every piece of text through `el`): a link opens an http(s) address only, in another tab
  with no referrer, and any other stays as written; a run of three asterisks stays text, since it is the mask; an error is the
  studio's own words and is shown as written. `[local: page_smoke.mjs agent]` A refusal's words go through the same mask in
  `HandleAsync`'s catch. `[CI: StudioAgentTests — the conversation]` `[unchecked: a refusal's mask]` The
  panel's width is the `agent` pane, resized and kept as the designer's (`bindSplit`, `applySizes`).
  `[CI: StudioAgentTests]` `[local: page_smoke.mjs agent, agent-edit — a scripted endpoint that speaks Ollama's API]`
  `[unchecked: Quit and Ctrl+C during a turn]`
- **The agent reads the coordinator and never writes to it.** The reads of the link (catalog, a brick's preview, the library's list
  and a job, the judgment of a candidate job's edges) are dtpipe's tools (`CoordinatorReads`, reflected off `DtPipeMcpTools` as
  `dtpipe mcp` offers them), offered whether or not a coordinator is connected, since the role prompt is a constant and the
  connection changes during a session; each is one `CoordinatorLink` call the page already makes, so the contract number is
  untouched. `StudioAgentTools` answers them through `CoordinatorReads.Answer`, the table `dtpipe mcp`'s tools call too, before the
  catalogue's own answer, with `AgentRoutes` as the host (`ICoordinatorReadHost`): `ReadAsync` is the one way in, which reads the link from `CoordinatorSlot.Hold()`
  for the whole exchange, never from a field, and refuses before any request when no coordinator is connected (`StudioHttp.NoCoordinator`)
  or nobody is signed in, in words the model relays (a `CoordinatorRefusal`, whose kind the page's routes map to a status). A library job is held to the card of `read-job` (`WithheldAsync`, `MaySendAsync`), and the link is
  released before that card, which waits for the person as long as it takes; a candidate job that holds a credential as a value is not sent
  (`JobSecrets.LibraryRefusal`). None of them takes the engine slot or is a `[RunsPipeline]` tool, and none publishes, deploys or starts a run: a
  new one writes nothing to the coordinator. `[CI: StudioAgentTests]`
- **The page connects the agent; a key stays bound to its address and no answer holds one.** At start the agent is the one
  `--llm-provider` names (its key a reference, read once, kept in the client) or, with no flag, the connection remembered in
  `studio.json` (`StudioSettings`, under `UserStatePaths.Root()`, never `~/.dtpipe`: a `.dtpipe/` is a project's store); a flag
  never writes the file, and a file that cannot be read or is of another version is ignored with a warning. The page connects,
  tests, replaces and disconnects the model through `/api/agent/connection` (`GET`, `POST …/test`, `PUT`,
  `POST …/disconnect`), under the session's token. `AgentSlot` holds the agent: a replacement closes the old one in a
  single step with the check that no turn runs and no card waits (`StudioAgent.TryClose`, 409 otherwise), so a turn that starts
  after is refused, and opens a new conversation. **Disconnecting is not forgetting**: `AgentSlot.CloseAsync` closes the agent under
  the same check and leaves none, keeping the connection's description, the file and the keyring's key, so a studio started again
  connects it; only a key the client alone held (flag, typed) goes with it. The context window is a field of the connection (`AgentConnection.NumCtx`, `AgentSettings.NumCtx`,
  `StudioAgentSetup.NumCtx`), read only from an Ollama connection, null for `AgentOptions.DefaultNumCtx`, bounded by
  `StudioAgentClients.IsNumCtx` on the route and on the file (a value out of bounds ignores the remembered agent, with a warning). The file holds no secret: keyring operations live in `StudioSecretStore`, and a key is kept under `studio.llm:<normalized address>`, so another address
  finds none and asks again. The page sends a value, never an alias or a `keyring://` reference, and reads back only whether a
  key is kept and where (`none`, `stored`, `flag`, `session`); a typed key the keyring refuses lasts the session and the page
  says so. No answer, refusal or message of these routes holds the key (`Mask`, then the sanitizer), and a provider that needs a
  key it cannot find at start builds no agent: the panel offers to connect it again. `ReservedAliases` keeps `studio.` aliases
  out of every list of aliases, `dtpipe secret list` included.
  `[CI: StudioConnectionTests, StudioSettingsTests]` `[local: page_smoke.mjs agent-connect]` `[unchecked: the dialog's wording of a key's state]`
- **The recent lists are histories the person edits, never the connection.** `studio.json` keeps three lists beside the agent and
  the coordinator to connect at start: the agents, the coordinators and the folders (`ReadAgents`, `ReadCoordinators`,
  `ReadFolders`), no bound, most recent first, each identity once (an agent: provider and normalized address, carrying
  the model, delay and context last used for it; a coordinator: its normalized origin; a folder: its full path), through one
  `Distinct` on read and one `Recent` on write, and never a secret. An entry is added where the use succeeded and *Remember* is
  ticked, by the one function of its list (`WriteAgent`, `RememberCoordinator`, `RememberFolder`): an agent once the connection
  is in place, a coordinator once `CheckAsync` answered (`RecognisedAsync`, bounded by `ProbeBound`, asked before the link goes
  in place and only to be remembered), a folder once opened. With the box unticked nothing is written, list or key. A click on
  a row of the page fills the form and does nothing else. **A list never shows the value in place**: an agent or a coordinator that is
  connected, whatever its source, and the open folder are left out of `history` and `recents` by the identity of their list
  (`SameAgent`, `SameCoordinator`, `SameFolder`), once the connection is closed they show again. It is a display rule: the file keeps
  the entry first and the rule of addition is the same. **Forgetting is the list's alone**: the × of an entry, after *Disconnect* for
  the value in place; no route clears the remembered connection otherwise, and a connection request carries no instruction to forget a key: a key typed in the form wins over the one kept, and nothing else sets it aside. The page draws what it is given, says where forgetting is
  above the list and in an empty list, and scrolls a long one inside the dialog. `DELETE …/history` (`/api/agent/connection`,
  `/api/coordinator/connection`) takes the identity the page shows, never an alias or a reference, removes the entries at that
  address (`RemoveAgent`, `RemoveCoordinator`) and deletes the key of each by its alias: the keyring is asked to delete, never
  to read. The remembered agent or coordinator is cleared when it is that entry, so the next start does not connect an address
  the person erased; a connection in place is not closed, and its key, if the keyring held it, reads `session`. The views mark
  the entries that have a key kept (`keyKept`) from one listing of the keyring's aliases (`KeptAliases`: names only, values never
  leave it), made only when a list is not empty. `[CI: StudioSettingsTests, StudioConnectionTests, StudioCoordinatorConnectionTests,
  StudioWorkspaceTests]` `[local: page_smoke.mjs agent-connect, coordinator-connect, workspace-switch]`
  `[unchecked: the badge of a key kept, which the page bench plays without a keyring]`
- Quit from the page exits 0, Ctrl+C 130. A quit is refused while a run goes on; Ctrl+C cancels
  the run and the studio then exits.

`[CI: StudioServerTests (no script writes HTML or an inline style), StudioSampleTests,
StudioCoordinatorTests, StudioBrickTests, StudioPublishTests, StudioRunTests, StudioDebugTests, StudioAgentTests, DesignServiceTests, LocalEndpointCardTests]` `[unchecked: the page's behaviour beyond page_smoke.mjs - no CI test drives a
browser]`
