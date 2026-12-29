using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Cursors;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;

namespace DtPipe.Coordinator.Server.Runs;

/// <summary>A run <see cref="RunQueue.Launch"/> answered, and whether an earlier request had already made it.</summary>
public sealed record LaunchedRun(RunView Run, bool Replayed);

/// <summary>
/// The runs: queued, sent to the coordinator's own <see cref="IRunOrchestrator"/>, which places, launches, wires and
/// judges, and journaled as they go; this class only asks. A run is sent once <see cref="RunDispatch"/> admits it:
/// up to <c>maxPerDataNode</c> distinct pipelines with disjoint sink bricks may share a data node, while same-pipeline runs,
/// shared sink bricks, and whole-node exclusive claims stay serialized first come first served; a runner never counts.
/// A run sent holds its claim until it finishes. A run is journaled when it is queued, when it starts and when it ends.
/// </summary>
internal sealed class RunQueue
{
    private readonly DeploymentLedger _ledger;
    private readonly DeploymentService _deployments;
    private readonly LaunchPlanner _planner;
    private readonly NodeInventory _inventory;
    private readonly IRunOrchestrator _orchestrator;
    private readonly EventBus _bus;
    private readonly RunJournal _journal;
    private readonly CursorKeeper _cursors;
    private readonly ILogger _logger;
    private readonly int _maxPerDataNode;

    public RunQueue(
        DeploymentLedger ledger, DeploymentService deployments, LaunchPlanner planner, NodeInventory inventory, IRunOrchestrator orchestrator,
        EventBus bus, RunJournal journal, CursorKeeper cursors, ILogger logger, int maxPerDataNode = 1)
    {
        (_ledger, _deployments, _planner, _inventory, _orchestrator, _bus, _journal, _cursors, _logger, _maxPerDataNode) =
            (ledger, deployments, planner, inventory, orchestrator, bus, journal, cursors, logger, maxPerDataNode);
    }

    /// <summary>The oldest run in flight, else the next waiting, else the last finished: of one pipeline, or of any.</summary>
    public RunView? CurrentRun(string? pipelineId = null)
    {
        lock (_ledger.Lock)
            return _ledger.Active().FirstOrDefault(t => pipelineId is null || t.View.PipelineId == pipelineId)?.View
                ?? _journal.List(pipelineId, limit: 1).FirstOrDefault();
    }

    /// <summary>The runs in flight, oldest first, then the waiting ones in the order they came.</summary>
    public IReadOnlyList<RunView> Queue
    {
        get { lock (_ledger.Lock) return _ledger.Active().Select(t => t.View).ToList(); }
    }

    /// <summary>
    /// The newest <paramref name="limit"/> runs of <paramref name="pipelineId"/> (every pipeline when it is null) in <paramref name="state"/>
    /// (any when it is null), and how many runs answer those two filters before the limit cuts them: the runs waiting or in flight,
    /// newest queued first, then the runs that are over, newest end first. The ledger's lock is held for the one snapshot, which
    /// is why a run that finishes meanwhile is counted once, and released before anything is written: a run is an immutable record.
    /// </summary>
    public (IReadOnlyList<RunView> Runs, int Total) Page(string? pipelineId, int limit, RunState? state)
    {
        lock (_ledger.Lock)
        {
            var active = _ledger.Active().Select(t => t.View)
                .Where(r => (pipelineId is null || r.PipelineId == pipelineId) && (state is null || r.State == state))
                .OrderByDescending(r => r.QueuedAt ?? r.StartedAt).ToList();
            var taken = active.Take(limit).ToList();
            var (journaled, journaledTotal) = _journal.Page(pipelineId, limit - taken.Count, state);
            return ([.. taken, .. journaled], active.Count + journaledTotal);
        }
    }

    /// <summary>The run <paramref name="runId"/>: in flight or waiting, else journaled.</summary>
    public RunView? Find(string runId)
    {
        lock (_ledger.Lock)
            return _ledger.Active().FirstOrDefault(t => t.View.RunId == runId)?.View ?? _journal.Find(r => r.RunId == runId);
    }

    /// <summary>Queues a run of <paramref name="pipelineId"/>, or of the plan deployed last when it is null, launched by <paramref name="by"/>.</summary>
    public RunView Enqueue(string? pipelineId, string? by = null, IReadOnlyDictionary<string, string>? parameters = null) =>
        Launch(pipelineId, by, null, parameters).Run;

    /// <summary>
    /// <see cref="Enqueue"/> for a caller that may ask twice: a second request from <paramref name="by"/> with the same
    /// <paramref name="idempotencyKey"/> answers the run the first one made, whatever became of it, and queues none. The same
    /// key for another pipeline is refused. The key is looked up where the run is queued, under the ledger's lock, among the runs
    /// in flight and the journaled ones: a run is journaled before it leaves the ledger, so none is missed between the two. The same key
    /// with other <paramref name="parameters"/> than the first request gave is refused, never answered with the first run.
    /// The values are judged where the run starts, against the plan it is made with: the union of what its bricks declare is known
    /// only there, and a plan read earlier may be out of date. The values that key its cursors are read off what the nodes announce of
    /// the bricks its deployment names (<see cref="CursorKeeper.LaunchKey"/>), with no plan, and read again on its plan when it starts.
    /// </summary>
    public LaunchedRun Launch(string? pipelineId, string? by, string? idempotencyKey, IReadOnlyDictionary<string, string>? parameters = null)
    {
        Ticket ticket;
        var given = ParameterSets.Copy(parameters);
        IReadOnlyList<string> bricks;
        lock (_ledger.Lock)
        {
            pipelineId ??= _ledger.LastDeployed ?? throw new ConflictException("Deploy a plan first.");
            bricks = _ledger.Deployments.GetValueOrDefault(pipelineId) is { } deployed ? BricksOf(deployed) : [];
        }
        // Outside the ledger's lock: the catalog reads the inventory. A deployment replaced meanwhile is read again when the run starts.
        var cursorKey = _cursors.LaunchKey(bricks, given);
        lock (_ledger.Lock)
        {
            if (idempotencyKey is not null && EarlierRun(by, idempotencyKey) is { } earlier)
            {
                if (earlier.PipelineId != pipelineId)
                    throw new ConflictException($"The key '{idempotencyKey}' started a run of '{earlier.PipelineId}', not of '{pipelineId}'.");
                if (!ParameterSets.Same(earlier.Parameters, given))
                    throw new ConflictException(
                        $"The key '{idempotencyKey}' started a run of '{pipelineId}' with {ParameterSets.Show(earlier.Parameters)}, not with {ParameterSets.Show(given)}: launch with another key to run with other values.");
                return new LaunchedRun(earlier, true);
            }
            var deployment = _ledger.Deployments.GetValueOrDefault(pipelineId) ?? throw new ConflictException($"'{pipelineId}' is not deployed.");
            if (deployment.State == DeploymentState.Failed) throw new ConflictException($"The deployment of '{pipelineId}' failed: {deployment.Message}");
            // A cursor is read when a run starts and kept when it ends: a second run of the same key beside the first would read the value
            // it is about to replace. It is refused, never queued, and the caller tries again when the run is over. A run of another key
            // reads other entries, and the dispatch sends it after.
            if (Beside(pipelineId, cursorKey) is { } running && _cursors.Has(pipelineId, cursorKey))
                throw new ConflictException(BesideRefusal(pipelineId, cursorKey, running));
            var now = DateTimeOffset.UtcNow;
            ticket = new Ticket(new RunView(
                _journal.NextRunId(), deployment.PlanId, RunState.Queued, now, null, null, null, null, pipelineId, now, LaunchedBy: by, IdempotencyKey: idempotencyKey, Parameters: given))
            {
                CursorKey = cursorKey,
            };
            // On disk before the ticket is visible: a restart finds the run, and its id is never given again.
            _journal.Record(ticket.View);
            _ledger.Queued.Add(ticket);
        }
        var view = ticket.View;
        _bus.Publish("run", view);
        _deployments.PublishDeployments();
        Dispatch();
        return new LaunchedRun(view, false);
    }

    /// <summary>The run of <paramref name="pipelineId"/> queued or in flight, if any. Under the ledger's lock.</summary>
    private RunView? InFlightOf(string pipelineId) => _ledger.Active().Select(t => t.View).FirstOrDefault(v => v.PipelineId == pipelineId);

    /// <summary>The run of <paramref name="pipelineId"/> queued or in flight whose cursors <paramref name="key"/> keys, other than <paramref name="except"/>. Under the ledger's lock.</summary>
    private RunView? Beside(string pipelineId, IReadOnlyDictionary<string, string> key, Ticket? except = null) =>
        _ledger.Active().Where(t => t != except && t.View.PipelineId == pipelineId && ParameterSets.Same(t.CursorKey, key)).Select(t => t.View).FirstOrDefault();

    private static string BesideRefusal(string pipelineId, IReadOnlyDictionary<string, string> key, RunView running) =>
        $"Run {running.RunId} of '{pipelineId}'{(key.Count == 0 ? "" : $" with {ParameterSets.Show(key)}")} is {(running.State == RunState.Queued ? "waiting" : "in flight")} and advances its cursor when it ends: launch again then.";

    /// <summary>The bricks a deployment names, as <c>node/brick</c>: the references of its armed bindings, or what its fixed plan composes.</summary>
    private static IReadOnlyList<string> BricksOf(Deployment deployment) =>
        deployment.Armed is { } armed
            ? [.. armed.Bindings.Values.Where(b => b.Brick is not null).Select(b => $"{b.Node}/{b.Brick}")]
            : [.. (deployment.Plan?.Fragments ?? []).SelectMany(f => (f.Composition ?? []).Where(u => u.Brick is not null).Select(u => $"{f.Node}/{u.Brick}"))];

    /// <summary>
    /// Forgets a kept cursor on behalf of <paramref name="by"/>: the one entry of <paramref name="key"/> when it names one, every entry of the
    /// alias when it is empty. Publishes <c>cursors</c> when one was forgotten. With no key it is refused while a run of the pipeline is
    /// queued or in flight: its end would keep a value over the reset. With a key it is refused while a run that reads the entry is, and a run
    /// of another key does not hold it.
    /// </summary>
    public bool ResetCursor(string pipelineId, string alias, IReadOnlyDictionary<string, string> key, string by)
    {
        bool forgotten;
        lock (_ledger.Lock)
        {
            if (key.Count == 0) RefuseWhileRunning(pipelineId);
            else RefuseBesideReader(pipelineId, key);
            forgotten = key.Count == 0 ? _cursors.Reset(pipelineId, alias, by) : _cursors.Reset(pipelineId, alias, key, by);
        }
        if (forgotten) PublishCursor(pipelineId, alias, key);
        return forgotten;
    }

    /// <summary>
    /// Sets the value of the entry of <paramref name="key"/>, which <see cref="CursorKeeper.SetRefusal"/> must admit on the plan the pipeline is
    /// deployed with: a key that is not the one a run would read, or that cannot be known, is refused by name. It creates the entry when there
    /// is none. With no key (a cursor no parameter keys) it is refused while a run of the pipeline is queued or in flight, since every run
    /// reads that entry; with a key, while a run that reads the entry is, and a run of another key does not hold it. Publishes <c>cursors</c>.
    /// </summary>
    public async Task<CursorRecord> SetCursorAsync(string pipelineId, string alias, IReadOnlyDictionary<string, string> key, string? type, string value, string by, CancellationToken ct)
    {
        // A plan made now when the deployment holds none, and the catalog, are read outside the ledger's lock; a deployment replaced
        // meanwhile is a plan read a moment late.
        var (plan, noPlan) = await _deployments.PlanForNamesAsync(pipelineId, ct);
        if (_cursors.SetRefusal(pipelineId, alias, plan, noPlan, key) is { } refusal) throw new ConflictException(refusal);
        CursorRecord record;
        lock (_ledger.Lock)
        {
            if (key.Count == 0) RefuseWhileRunning(pipelineId);
            else RefuseBesideReader(pipelineId, key);
            record = _cursors.Set(pipelineId, alias, key, type, value, by);
        }
        PublishCursor(pipelineId, alias, key);
        return record;
    }

    /// <summary>Says a pipeline's cursor moved: a page lists it and the health of the pipeline judges it, so both read again.</summary>
    private void PublishCursor(string pipelineId, string alias, IReadOnlyDictionary<string, string> key) =>
        _bus.Publish("cursors", new { pipeline = pipelineId, alias, key });

    private void RefuseWhileRunning(string pipelineId)
    {
        if (InFlightOf(pipelineId) is { } running)
            throw new ConflictException($"Run {running.RunId} of '{pipelineId}' is {(running.State == RunState.Queued ? "waiting" : "in flight")} and keeps its cursor when it ends: change it then.");
    }

    /// <summary>
    /// Refuses a change to the entry of <paramref name="key"/> while a run of the pipeline that would read it is queued or in flight: the run
    /// whose key gives the values <paramref name="key"/> names (<see cref="CursorKeeper.Agree"/>), by its ticket's key. Under the ledger's lock.
    /// </summary>
    private void RefuseBesideReader(string pipelineId, IReadOnlyDictionary<string, string> key)
    {
        if (_ledger.Active().FirstOrDefault(t => t.View.PipelineId == pipelineId && CursorKeeper.Agree(key, t.CursorKey))?.View is { } running)
            throw new ConflictException(
                $"Run {running.RunId} of '{pipelineId}' is {(running.State == RunState.Queued ? "waiting" : "in flight")} and reads the entry for {ParameterSets.Show(key)}, which it keeps when it ends: change it then.");
    }

    private RunView? EarlierRun(string? by, string key)
    {
        bool Matches(RunView r) => r.IdempotencyKey == key && r.LaunchedBy == by;
        return _ledger.Active().Select(t => t.View).FirstOrDefault(Matches) ?? _journal.Find(Matches);
    }

    /// <summary>
    /// Cancels a run in flight or still waiting. With no id, the one in flight: several in flight must
    /// be named, and none leaves everything as it is.
    /// </summary>
    public void Cancel(string? runId = null)
    {
        Ticket? waiting;
        RunView? cancelled = null;
        lock (_ledger.Lock)
        {
            if (runId is null)
            {
                var running = _ledger.Sent.Where(t => t.Running).ToList();
                if (running.Count > 1)
                    throw new ConflictException($"{running.Count} runs are in flight: name the one to stop.");
                if (running.SingleOrDefault() is { } only) RequestCancel(only);
                return;
            }
            // A run sent ends through its token: the orchestrator cancels it in flight, and a wait on
            // its deployment's gate ends it before it starts.
            if (_ledger.Sent.FirstOrDefault(t => t.View.RunId == runId) is { } sent)
            {
                RequestCancel(sent);
                return;
            }
            // Out of the queue under the lock, so the dispatcher can no longer send it.
            waiting = _ledger.Queued.FirstOrDefault(t => t.View.RunId == runId);
            if (waiting is not null)
            {
                // Journaled before it leaves the ledger, as Finish does, so a retry of its key finds it in one or the other.
                cancelled = waiting.View with { State = RunState.Cancelled, StartedAt = DateTimeOffset.UtcNow, FinishedAt = DateTimeOffset.UtcNow, Refusal = "Stopped while queued." };
                _journal.Record(cancelled);
                _ledger.Queued.Remove(waiting);
            }
        }
        if (waiting is not null && cancelled is not null) Finish(waiting, cancelled);
    }

    /// <summary>Ends the run through its token and records the request, which the node channel reads to tell a teardown the requester asked for.</summary>
    private void RequestCancel(Ticket ticket)
    {
        _inventory.CancelRequested(ticket.View.RunId);
        ticket.Cancel.Cancel();
    }

    /// <summary>
    /// Sends every waiting run that may start now (<see cref="RunDispatch"/>); runs when a run is
    /// queued and when one finishes, the only two moments a run can become free to start.
    /// </summary>
    private void Dispatch()
    {
        var roles = new Dictionary<string, NodeRole>(StringComparer.Ordinal);
        var brickKinds = new Dictionary<string, BrickKind>(StringComparer.Ordinal);
        foreach (var node in _inventory.Snapshot())
        {
            roles[node.Name] = node.Role;
            foreach (var brick in node.Bricks)
                brickKinds[$"{node.Name}/{brick.Id}"] = brick.Kind;
        }

        var start = new List<Ticket>();
        lock (_ledger.Lock)
        {
            // A run whose pipeline is gone holds nothing: it is sent at once and refused.
            var waiting = _ledger.Queued.Select(t => (Ticket: t, Claim: _ledger.Deployments.GetValueOrDefault(t.View.PipelineId!) is { } d
                ? _deployments.HeldResources(d, roles, brickKinds)
                : new RunDispatch.ResourceClaim(t.View.PipelineId ?? "", new HashSet<string>(), new HashSet<string>()))).ToList();
            var startable = RunDispatch.Startable(
                _ledger.Sent.Select(t => t.Claim),
                waiting.Select(w => new RunDispatch.WaitingClaim(w.Ticket.View.RunId, w.Claim)).ToList(),
                _maxPerDataNode);
            foreach (var (ticket, claim) in waiting.Where(w => startable.Contains(w.Ticket.View.RunId)))
            {
                ticket.Claim = claim;
                _ledger.Queued.Remove(ticket);
                _ledger.Sent.Add(ticket);
                start.Add(ticket);
            }
        }
        foreach (var ticket in start) _ = Task.Run(() => StartAsync(ticket));
    }

    private async Task StartAsync(Ticket ticket)
    {
        try
        {
            await RunOneAsync(ticket);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Run {RunId} could not be handled", ticket.View.RunId);
            // Its data nodes are released only when it finishes.
            bool sent;
            lock (_ledger.Lock) sent = _ledger.Sent.Contains(ticket);
            if (sent) Finish(ticket, ticket.View with { State = RunState.Error, Refusal = ex.Message });
        }
    }

    private async Task RunOneAsync(Ticket ticket)
    {
        var view = ticket.View;
        var pipelineId = view.PipelineId!;
        Deployment? deployment;
        lock (_ledger.Lock)
        {
            if (!_ledger.Sent.Contains(ticket)) return;
            deployment = _ledger.Deployments.GetValueOrDefault(pipelineId);
        }

        // The deployment's gate is passed to read its state, not held: it is held while it is deployed or removed.
        // The plan is computed here, once the run is sent and outside the ledger's lock: it asks no node, but it reads the library.
        DistributionPlan plan;
        RunPlan journaled;
        IReadOnlyList<RunFragment> fragments;
        IReadOnlyDictionary<string, string> values;
        IReadOnlyDictionary<string, Binding> bindings;
        try
        {
            if (deployment is null) throw new ConflictException($"'{pipelineId}' is no longer deployed.");
            await deployment.Gate.WaitAsync(ticket.Cancel.Token);
            try
            {
                if (deployment.State != DeploymentState.Ready) throw new ConflictException($"'{pipelineId}' is not ready: {deployment.State.Word()} {deployment.Message}".Trim());
            }
            finally
            {
                deployment.Gate.Release();
            }
            (var launch, bindings, var verdicts) = await _deployments.PlanForRunAsync(deployment, ticket.Cancel.Token);
            if (!launch.Ok) throw new ConflictException(launch.Refusal);
            plan = launch.Plan;
            var roles = new Dictionary<string, NodeRole>(StringComparer.Ordinal);
            foreach (var node in _inventory.Snapshot()) roles[node.Name] = node.Role;
            if (RunDispatch.Unheld(plan, ticket.Held, roles) is { Count: > 0 } unheld)
                throw new ConflictException($"The plan of '{pipelineId}' reaches {string.Join(", ", unheld)}, which the run does not hold: it is not run.");
            // The values are judged against the plan this run is made with, before a cursor or a node is asked for anything.
            var (resolved, refusal) = ParameterValuesOf(plan, view.Parameters);
            if (refusal is not null) throw new ConflictException($"The run of '{pipelineId}' is refused: {refusal}");
            values = resolved;
            // The key read at the launch is read again on the plan: a brick announced since may key its cursors otherwise, and two runs of
            // one pipeline and one key are never queued or in flight together once a cursor is kept under it.
            var cursorKey = CursorKeeper.RunKey(plan, values);
            lock (_ledger.Lock)
            {
                if (!ParameterSets.Same(ticket.CursorKey, cursorKey) && Beside(pipelineId, cursorKey, ticket) is { } beside && _cursors.Has(pipelineId, cursorKey))
                    throw new ConflictException($"The run of '{pipelineId}' is refused: its bricks now key its cursors as another run's. {BesideRefusal(pipelineId, cursorKey, beside)}");
                ticket.CursorKey = cursorKey;
            }
            var ofFragment = ParameterValuesByFragment(plan, values);
            journaled = _planner.Describe(plan, launch.Runner, bindings, verdicts);
            journaled = journaled with
            {
                Fragments = [.. journaled.Fragments.Select(f => ofFragment.TryGetValue(f.Name, out var ran) ? f with { Parameters = ran } : f)],
            };
            var starts = _cursors.Launches(pipelineId, plan, values);
            var contracts = ContractsByFragment(plan, bindings, verdicts);
            fragments = _deployments.RunFragmentsOf(plan)
                .Select(f => starts.TryGetValue(f.Name, out var cursor) ? f with { Cursor = cursor } : f)
                .Select(f => ofFragment.TryGetValue(f.Name, out var given) ? f with { Parameters = given } : f)
                .Select(f => contracts.TryGetValue(f.Name, out var held) ? f with { Contracts = held } : f).ToList();
        }
        catch (Exception ex)
        {
            lock (_ledger.Lock) if (!_ledger.Sent.Contains(ticket)) return;
            var cancelled = ex is OperationCanceledException;
            Finish(ticket, view with { State = cancelled ? RunState.Cancelled : RunState.Refused, StartedAt = DateTimeOffset.UtcNow, Refusal = cancelled ? "Stopped while queued." : ex.Message });
            return;
        }

        view = view with { State = RunState.Running, StartedAt = DateTimeOffset.UtcNow, PlanId = plan.Id, Plan = journaled };
        lock (_ledger.Lock) ticket.View = view;
        _journal.Record(view);
        _bus.Publish("run", view);
        _deployments.PublishDeployments();
        // A value is never a secret: it is logged with the run.
        foreach (var fragment in fragments.Where(f => f.Parameters is { Count: > 0 }))
            _logger.LogInformation("Run {RunId}: {Fragment} runs with {Parameters}", view.RunId, fragment.Name, ParameterSets.Show(fragment.Parameters));

        var spec = new RunSpec(
            view.RunId, fragments,
            plan.Edges.Select(e => new RunEdge(e.ProducerFragment, e.ProducerAlias, e.ConsumerFragment, e.ConsumerAlias)).ToList());

        RunView final;
        try
        {
            var result = await _orchestrator.RunAsync(spec, ticket.Cancel.Token);
            final = view with { State = StateOf(result.Outcome), Result = result, Description = result.Describe() };
            // A fragment that failed by itself while held to what was observed: its source may have moved since, so it is observed again.
            _deployments.Outdate(fragments
                .Where(f => f.Contracts is not null && result.Reports.GetValueOrDefault(f.Name) is { Origin: FaultOrigin.Local })
                .SelectMany(f => f.Contracts!.Keys).Select(alias => bindings[alias]));
            // Kept at the verdict of the whole run, before the run leaves the ledger: the next run of the pipeline reads it.
            if (result.Outcome == RunOutcome.Succeeded && _cursors.Commit(spec.RunId, pipelineId, plan, result, values) is { Count: > 0 } kept)
            {
                final = final with { Cursors = kept };
                foreach (var outcome in kept.Where(o => o.Kept)) PublishCursor(pipelineId, outcome.Alias, _cursors.KeyFor(plan, outcome.Alias, values));
            }
        }
        catch (Exception ex) when (ex is NoEligibleReplicaException or UnboundFragmentException)
        {
            final = view with { State = RunState.Refused, Refusal = ex.Message };
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Run {RunId} failed unexpectedly", spec.RunId);
            final = view with { State = RunState.Error, Refusal = ex.Message };
        }
        Finish(ticket, final);
    }

    /// <summary>
    /// The value every parameter of the plan's union takes in a run the launcher <paramref name="given"/> these values: the given value
    /// by <see cref="ParameterValues.ResolveAll"/>, else the declared default. Or why the run is refused, by the name of the value.
    /// </summary>
    private static (IReadOnlyDictionary<string, string> Values, string? Refusal) ParameterValuesOf(
        DistributionPlan plan, IReadOnlyDictionary<string, string>? given) =>
        ParameterValues.ResolveAll(
            (plan.Parameters ?? []).ToDictionary(p => p.Name, p => p.ToDeclaration(), StringComparer.Ordinal), given, $"'{plan.PipelineId}'");

    /// <summary>
    /// What each fragment's launch gives the parameters its bricks declare, by fragment: only the names that fragment's bricks declare,
    /// each its value in <paramref name="values"/>. A fragment whose bricks declare none is not in it.
    /// </summary>
    private static Dictionary<string, IReadOnlyDictionary<string, string>> ParameterValuesByFragment(
        DistributionPlan plan, IReadOnlyDictionary<string, string> values) =>
        plan.Fragments.Where(f => f.ParameterNames is { Count: > 0 }).ToDictionary(
            f => f.Name,
            f => (IReadOnlyDictionary<string, string>)f.ParameterNames!.ToDictionary(n => n, n => values[n], StringComparer.Ordinal),
            StringComparer.Ordinal);

    /// <summary>
    /// What each fragment's launch holds its source bricks to, by fragment and by alias: the contract the verdict of the binding was given on
    /// (<see cref="BindingVerdict.Contract"/>), under the rule of its mode, said to be the pinned one when nothing was observed. A fragment with none
    /// is not in it.
    /// </summary>
    private static Dictionary<string, IReadOnlyDictionary<string, ContractLaunch>> ContractsByFragment(
        DistributionPlan plan, IReadOnlyDictionary<string, Binding> bindings, IReadOnlyDictionary<string, BindingVerdict> verdicts)
    {
        var byFragment = new Dictionary<string, IReadOnlyDictionary<string, ContractLaunch>>(StringComparer.Ordinal);
        foreach (var fragment in plan.Fragments)
        {
            var held = new Dictionary<string, ContractLaunch>(StringComparer.Ordinal);
            foreach (var unit in (fragment.Composition ?? []).Where(u => u.Kind is FragmentUnitKind.Source or FragmentUnitKind.SourceSend))
                if (verdicts.GetValueOrDefault(unit.Key) is { Contract: { } contract } verdict && Bindings.RuleOf(bindings[unit.Key]) is { } rule)
                    held[unit.Key] = new ContractLaunch(contract, rule, Unobserved: verdict.Verdict == BindingVerdicts.Unobserved);
            if (held.Count > 0) byFragment[fragment.Name] = held;
        }
        return byFragment;
    }

    private static RunState StateOf(RunOutcome outcome) => outcome switch
    {
        RunOutcome.Succeeded => RunState.Succeeded,
        RunOutcome.Failed => RunState.Failed,
        RunOutcome.Cancelled => RunState.Cancelled,
        _ => throw new ArgumentOutOfRangeException(nameof(outcome), outcome, "No state for this outcome."),
    };

    private void Finish(Ticket ticket, RunView final)
    {
        final = final with { FinishedAt = DateTimeOffset.UtcNow };
        _inventory.CancelSettled(final.RunId);
        lock (_ledger.Lock)
        {
            // Journaled before it leaves the ledger, under the one lock, so a launch, a find or a key's retry sees the run in one or the other.
            _journal.Record(final);
            _ledger.Queued.Remove(ticket);
            _ledger.Sent.Remove(ticket);
        }
        // The token source is left to the collector: a run finished here may still be waiting on
        // its deployment's gate with that token.
        _bus.Publish("run", final);
        _deployments.PublishDeployments();
        Dispatch();
    }
}
