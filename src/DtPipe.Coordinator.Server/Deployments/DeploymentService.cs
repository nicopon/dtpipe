using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Coordinator.Server.Runs;
using DtPipe.Coordinator.Server.Stores;
using DtPipe.Jobs.Coordinator;

namespace DtPipe.Coordinator.Server.Deployments;

/// <summary>
/// The deployments: what is deployed, where it came from, and its state. A library pipeline is <em>armed</em> at a commit with
/// its bindings (<see cref="ArmedDeployment"/>), kept in <see cref="DeploymentStore"/> and read back at start; its plan is
/// computed at each launch, so a deployment holds none. A plan fixed by hand lives in memory. Deploying asks every
/// connected replica of each node whether it would run its fragments (<c>Check</c>), for an early answer; it is ready when every
/// fragment has a replica that says so and that admission could place a run on. Nothing is left on a node, so a replica that
/// arrives later is as good as one that was asked, and one that goes away takes nothing with it. What decides a run is
/// admission, at the run. Each deployment has a gate, held while it is deployed or removed; a run passes it to read the state
/// and does not hold it while it runs. The store is written before memory is changed and before a deployment is ready, and never
/// under the ledger's lock: a store that refuses leaves memory as it was, or removes the deployment that could not be kept.
/// </summary>
internal sealed class DeploymentService
{
    private static readonly TimeSpan RegistrationTimeout = TimeSpan.FromSeconds(30);

    private readonly DeploymentLedger _ledger;
    private readonly NodeInventory _inventory;
    private readonly INodeLink _link;
    private readonly ReplicaAdmission _admission;
    private readonly IPlanRegistry _planRegistry;
    private readonly LaunchPlanner _planner;
    private readonly BindingVerifier _verifier;
    private readonly DeploymentStore _store;
    private readonly IJobSource _jobs;
    private readonly EventBus _bus;
    private readonly ILogger _logger;

    public DeploymentService(
        DeploymentLedger ledger, NodeInventory inventory, INodeLink link, ReplicaAdmission admission,
        IPlanRegistry planRegistry, LaunchPlanner planner, BindingVerifier verifier, DeploymentStore store, IJobSource jobs, EventBus bus, ILogger logger)
    {
        (_ledger, _inventory, _link, _admission, _planRegistry, _planner, _verifier, _store, _jobs, _bus, _logger) =
            (ledger, inventory, link, admission, planRegistry, planner, verifier, store, jobs, bus, logger);
        // An armed deployment is an intention: it is ready as it comes back, and a run decides at admission whether it can go.
        foreach (var armed in _store.Load().OrderBy(a => a.ArmedAt))
        {
            _ledger.Deployments[armed.PipelineId] = new Deployment
            {
                PipelineId = armed.PipelineId, Armed = armed, Origin = "library", DeployedAt = armed.ArmedAt, State = DeploymentState.Ready,
            };
            _ledger.LastDeployed = armed.PipelineId;
        }
    }

    /// <summary>The plan fixed by hand and deployed last: what a run naming no pipeline runs. Null when that is an armed pipeline.</summary>
    public DistributionPlan? ActivePlan
    {
        get
        {
            lock (_ledger.Lock)
                return _ledger.LastDeployed is not null && _ledger.Deployments.TryGetValue(_ledger.LastDeployed, out var d) && d.Armed is null ? d.Plan : null;
        }
    }

    /// <summary>The deployments, each fragment with the number of replicas that could run it now.</summary>
    public async Task<IReadOnlyList<DeploymentView>> DeploymentsAsync()
    {
        List<Deployment> deployments;
        lock (_ledger.Lock) deployments = _ledger.Deployments.Values.OrderByDescending(d => d.DeployedAt).ToList();
        var views = new List<DeploymentView>();
        foreach (var deployment in deployments)
        {
            IReadOnlyDictionary<string, FragmentEligibility>? eligibility = null;
            try { if (deployment.Plan is { } plan) eligibility = await _admission.EvaluateAsync(RunFragmentsOf(plan)); }
            catch (Exception ex) when (ex is ConflictException) { /* its node has no identity, or a disabled one: no replica can run it */ }
            lock (_ledger.Lock) views.Add(View(deployment, eligibility));
        }
        return views;
    }

    /// <summary>The plan id a pipeline is deployed from, or null when it is not deployed.</summary>
    public string? DeployedPlanId(string pipelineId)
    {
        lock (_ledger.Lock) return _ledger.Deployments.GetValueOrDefault(pipelineId)?.PlanId;
    }

    /// <summary>The fixed plan of a pipeline, or the last plan computed for it when it is armed.</summary>
    public DistributionPlan? PlanOf(string pipelineId)
    {
        lock (_ledger.Lock) return _ledger.Deployments.GetValueOrDefault(pipelineId)?.Plan;
    }

    /// <summary>
    /// The plan a pipeline's cursor names are read from: the one the deployment holds, else, for an armed deployment that holds none (a
    /// coordinator restarted before any run planned it), the plan of its armed job under its armed bindings, made now by the planner as
    /// <c>GET /api/library/{id}/plan</c> makes it. Nothing is written: the deployment, the store and the bus stay as they were, and the
    /// planning holds no lock. <c>Why</c> says, when there is no plan, what the deployment or the planner lacks.
    /// </summary>
    public async Task<(DistributionPlan? Plan, string? Why)> PlanForNamesAsync(string pipelineId, CancellationToken ct)
    {
        Deployment? deployment;
        lock (_ledger.Lock) deployment = _ledger.Deployments.GetValueOrDefault(pipelineId);
        if (deployment is null) return (null, $"'{pipelineId}' is not deployed");
        if (deployment.Plan is { } held) return (held, null);
        if (deployment.Armed is not { } armed) return (null, $"'{pipelineId}' holds no plan");
        var job = deployment.Job ?? await _jobs.JobAtAsync(armed.PipelineId, armed.Commit, ct);
        if (job is null) return (null, $"the job of '{pipelineId}' cannot be read at its armed commit");
        var launch = await _planner.ChooseAsync(armed.PipelineId, job, armed.Bindings, ct);
        return launch.Ok ? (launch.Plan, null) : (null, $"its plan cannot be made now ({launch.Refusal.ReplaceLineEndings(" ")})");
    }

    /// <summary>Every library pipeline that is armed, with where its deployment stands.</summary>
    public IReadOnlyList<(ArmedDeployment Armed, DeploymentState State, string? Message)> ArmedDeployments()
    {
        lock (_ledger.Lock)
            return _ledger.Deployments.Values.Where(d => d.Armed is not null).Select(d => (d.Armed!, d.State, d.Message)).ToList();
    }

    /// <summary>What a library pipeline is armed with, or null when it is not armed.</summary>
    public ArmedDeployment? ArmedOf(string pipelineId)
    {
        lock (_ledger.Lock) return _ledger.Deployments.GetValueOrDefault(pipelineId)?.Armed;
    }

    /// <summary>
    /// Deploys a plan fixed by hand: in memory only, and it replaces whatever the pipeline was deployed with. Its edges are judged
    /// as a launch's plan is: against the matrix as it is now, then against the protection of the data plane the replicas connected
    /// now announce. Its runner is fixed, so an edge it refuses is refused at once, where a launch would try another runner.
    /// </summary>
    public async Task DeployAsync(DistributionPlan plan, string origin, CancellationToken ct)
    {
        if (!plan.Deployable)
            throw new ConflictException("This plan cannot be deployed: " +
                string.Join(" ", plan.Errors.Append(plan.FlowRejection ?? "").Where(s => s.Length > 0)));
        if (PlanFlow.Judge(_planRegistry, plan.Id, plan.Edges).Rejection is { } rejection) throw new ConflictException(rejection);
        if (_planner.ProtectionRefusals(plan) is { Count: > 0 } apart) throw new ConflictException(string.Join(" ", apart));
        var offline = plan.Fragments.Where(f => _inventory.ReplicasOf(f.Node).Count == 0).Select(f => f.Node).Distinct().ToList();
        if (offline.Count > 0) throw new ConflictException($"Offline: {string.Join(", ", offline)}.");

        await InstallAsync(new Deployment { PipelineId = plan.PipelineId, Plan = plan, Origin = origin, DeployedAt = DateTimeOffset.UtcNow }, ct);
    }

    /// <summary>
    /// Arms a library pipeline: <paramref name="armed"/> and its <paramref name="job"/>. The plan a launch would make now must
    /// hold and every node must answer for its fragments; a refused arming is not kept, and the pipeline's earlier deployment
    /// goes with it, as for a fixed plan.
    /// </summary>
    public async Task ArmAsync(ArmedDeployment armed, string job, CancellationToken ct)
    {
        var launch = await _planner.ChooseAsync(armed.PipelineId, job, armed.Bindings, ct);
        if (!launch.Ok) throw new ConflictException(launch.Refusal);
        await InstallAsync(new Deployment
        {
            PipelineId = armed.PipelineId, Plan = launch.Plan, Armed = armed, Job = job, Origin = "library", DeployedAt = armed.ArmedAt,
        }, ct);
    }

    private async Task InstallAsync(Deployment deployment, CancellationToken ct)
    {
        var pipelineId = deployment.PipelineId;
        Deployment? previous;
        lock (_ledger.Lock)
        {
            _ledger.ThrowIfBusy(pipelineId);
            previous = _ledger.Deployments.GetValueOrDefault(pipelineId);
        }
        if (previous is not null) await previous.Gate.WaitAsync(ct);

        await deployment.Gate.WaitAsync(ct);
        try
        {
            // The store first: a store that refuses leaves the earlier deployment as it was, and what replaces an armed
            // deployment leaves no record behind whether or not the new one is kept.
            _store.Delete(pipelineId);
            try
            {
                lock (_ledger.Lock)
                {
                    _ledger.Deployments[pipelineId] = deployment;
                    _ledger.LastDeployed = pipelineId;
                }
                Publish(deployment);

                await CheckAsync(deployment, ct);
                // Ready only once the store has it: an armed deployment that could not be kept is not kept.
                if (deployment.Armed is { } armed) _store.Save(armed);
                deployment.State = DeploymentState.Ready;
                Publish(deployment);
            }
            catch (Exception ex)
            {
                // A deployment is all of its fragments or none: a refused one is not kept.
                deployment.State = DeploymentState.Failed;
                // A store's own message names its endpoints: the pages get the server's words.
                deployment.Message = ex is StoreUnavailableException ? "The coordinator's store is unavailable, so the deployment could not be kept." : ex.Message;
                Publish(deployment);
                Forget(deployment);
                throw;
            }
        }
        finally
        {
            deployment.Gate.Release();
            previous?.Gate.Release();
        }
    }

    /// <summary>
    /// The plan a launch of <paramref name="deployment"/> runs: the fixed plan, or, for an armed deployment, the one computed now
    /// from its job and its bindings at the armed commit. <c>Bindings</c> are those the plan was made under and <c>Verdicts</c> what
    /// each non-strict one found of its brick (<see cref="BindingVerifier"/>): a plan that is deployable is refused, naming the binding,
    /// when one of them is breaking or could not be read.
    /// </summary>
    public async Task<(Launch Launch, IReadOnlyDictionary<string, Binding> Bindings, IReadOnlyDictionary<string, BindingVerdict> Verdicts)> PlanForRunAsync(
        Deployment deployment, CancellationToken ct)
    {
        var none = new Dictionary<string, BindingVerdict>();
        if (deployment.Armed is not { } armed) return (new Launch(deployment.Plan!, null, []), new Dictionary<string, Binding>(), none);
        var job = deployment.Job ??= await _jobs.JobAtAsync(armed.PipelineId, armed.Commit, ct)
            ?? throw new ConflictException($"The job of '{armed.PipelineId}' cannot be read at {armed.Commit[..Math.Min(8, armed.Commit.Length)]}.");
        var launch = await _planner.ChooseAsync(armed.PipelineId, job, armed.Bindings, ct);
        if (!launch.Ok) return (launch, armed.Bindings, none);

        var held = armed.Bindings.Where(b => !Bindings.IsStrict(b.Value)).ToList();
        var found = await Task.WhenAll(held.Select(async b => (b.Key, Verdict: await _verifier.VerdictAsync(armed.PipelineId, armed.Commit, b.Key, b.Value, ct))));
        var verdicts = found.ToDictionary(f => f.Key, f => f.Verdict, StringComparer.Ordinal);
        var refusals = held.Where(b => verdicts[b.Key].Blocking).Select(b => Refusal(b.Key, b.Value, verdicts[b.Key])).ToList();
        if (refusals.Count > 0) return (launch with { Plan = launch.Plan with { Errors = [.. launch.Plan.Errors, .. refusals] } }, armed.Bindings, verdicts);

        deployment.Plan = launch.Plan;
        return (launch, armed.Bindings, verdicts);
    }

    /// <summary>Why a run is refused for a binding: the alias, what it is bound to, its mode, and what the mode found.</summary>
    private static string Refusal(string alias, Binding binding, BindingVerdict verdict) => verdict.Verdict == BindingVerdicts.Unread
        ? $"'{alias}' is bound to brick '{binding.Brick}' on {binding.Node} in mode '{Bindings.ModeOf(binding)}', and its brick could not be checked: {verdict.Report}".TrimEnd()
        : $"'{alias}' is bound to brick '{binding.Brick}' on {binding.Node} in mode '{Bindings.ModeOf(binding)}', and its brick changed beyond it: {verdict.Report}".TrimEnd();

    /// <summary>The nodes a run of <paramref name="deployment"/> holds, runners excepted: those its bindings name, or its fixed plan's.</summary>
    public IReadOnlySet<string> HeldNodes(Deployment deployment, IReadOnlyDictionary<string, NodeRole> roles) =>
        deployment.Armed is { } armed
            ? RunDispatch.DataNodes(armed.Bindings.Values.Select(b => b.Node), roles)
            : RunDispatch.DataNodes(deployment.Plan!, roles);

    /// <summary>
    /// The resource claim of <paramref name="deployment"/>: its pipeline id, its data nodes, its exclusive sink bricks,
    /// and any data nodes requiring full exclusive access (fail-closed when a binding names no brick, a brick is absent
    /// from <paramref name="brickKinds"/>, or a fixed plan contains raw YAML or an unnamed brick unit).
    /// </summary>
    public RunDispatch.ResourceClaim HeldResources(
        Deployment deployment,
        IReadOnlyDictionary<string, NodeRole> roles,
        IReadOnlyDictionary<string, BrickKind> brickKinds)
    {
        var dataNodes = HeldNodes(deployment, roles);
        var exclusiveResources = new HashSet<string>(StringComparer.Ordinal);
        var exclusiveNodes = new HashSet<string>(StringComparer.Ordinal);
        if (deployment.Armed is { } armed)
        {
            foreach (var binding in armed.Bindings.Values)
            {
                if (!dataNodes.Contains(binding.Node)) continue;
                if (binding.Brick is null)
                {
                    exclusiveNodes.Add(binding.Node);
                    continue;
                }
                var key = $"{binding.Node}/{binding.Brick}";
                if (!brickKinds.TryGetValue(key, out var kind))
                    exclusiveNodes.Add(binding.Node);
                else if (kind == BrickKind.Sink)
                    exclusiveResources.Add(key);
            }
        }
        else if (deployment.Plan is { } plan)
        {
            foreach (var fragment in plan.Fragments)
            {
                if (!dataNodes.Contains(fragment.Node)) continue;
                if (fragment.Composition is { Count: > 0 } units)
                {
                    foreach (var unit in units)
                    {
                        if (unit.Kind == FragmentUnitKind.Sink)
                        {
                            if (unit.Brick is not null)
                                exclusiveResources.Add($"{fragment.Node}/{unit.Brick}");
                            else
                                exclusiveNodes.Add(fragment.Node);
                        }
                        else if (unit.Kind is FragmentUnitKind.Source or FragmentUnitKind.SourceSend && unit.Brick is null)
                        {
                            exclusiveNodes.Add(fragment.Node);
                        }
                    }
                }
                else
                {
                    exclusiveNodes.Add(fragment.Node);
                }
            }
        }
        return new RunDispatch.ResourceClaim(deployment.PipelineId, dataNodes, exclusiveResources, exclusiveNodes);
    }

    /// <summary>Drops the deployment, if it is still the one registered for its pipeline.</summary>
    private void Forget(Deployment deployment)
    {
        lock (_ledger.Lock)
        {
            if (!_ledger.Deployments.TryGetValue(deployment.PipelineId, out var current) || current != deployment) return;
            _ledger.Deployments.Remove(deployment.PipelineId);
            if (_ledger.LastDeployed == deployment.PipelineId)
                _ledger.LastDeployed = _ledger.Deployments.Values.OrderByDescending(d => d.DeployedAt).FirstOrDefault()?.PipelineId;
        }
        // Called on the way out of a failure: a store that cannot forget it must not hide why the deployment was refused.
        try { _store.Delete(deployment.PipelineId); }
        catch (StoreUnavailableException ex) { _logger.LogWarning(ex, "The store could not forget the refused deployment of {Pipeline}", deployment.PipelineId); }
        PublishDeployments();
    }

    public async Task UndeployAsync(string pipelineId, CancellationToken ct)
    {
        Deployment deployment;
        lock (_ledger.Lock)
        {
            deployment = _ledger.Deployments.GetValueOrDefault(pipelineId) ?? throw new ConflictException($"'{pipelineId}' is not deployed.");
            _ledger.ThrowIfBusy(pipelineId);
        }
        await deployment.Gate.WaitAsync(ct);
        try
        {
            // The store first: a store that refuses leaves the deployment in place, and the removal is asked again.
            _store.Delete(pipelineId);
            lock (_ledger.Lock)
            {
                _ledger.Deployments.Remove(pipelineId);
                if (_ledger.LastDeployed == pipelineId) _ledger.LastDeployed = _ledger.Deployments.Values.OrderByDescending(d => d.DeployedAt).FirstOrDefault()?.PipelineId;
            }
            _bus.Publish("deploy", new { planId = deployment.PlanId, pipelineId, state = "undeployed" });
            PublishDeployments();
        }
        finally
        {
            deployment.Gate.Release();
        }
    }

    private static FragmentSpec SpecOf(PlannedFragment fragment) => LaunchPlanner.SpecOf(fragment);

    /// <summary>
    /// The plan's fragments as a run names them, read from the rights as they are now: the subject each node connects
    /// under, which admission binds a fragment to, and the groups its replicas' data plane clients must hold.
    /// </summary>
    public IReadOnlyList<RunFragment> RunFragmentsOf(DistributionPlan plan) => _planner.RunFragmentsOf(plan);

    /// <summary>
    /// Asks every connected replica of each node whether it would run its fragments, then waits, up to the registration
    /// timeout, until each fragment has a replica that said yes and that a run could be placed on. This is an early
    /// word and nothing stays on any replica. A replica that refuses is not the answer while another may do (a rolling
    /// update leaves some at the old brick): a fragment fails at once only when every replica asked has answered and none
    /// said yes, naming the node and why the first said no; otherwise it waits for one that did.
    /// </summary>
    private async Task CheckAsync(Deployment deployment, CancellationToken ct)
    {
        var plan = deployment.Plan!;
        var fragments = RunFragmentsOf(plan);

        using var bound = CancellationTokenSource.CreateLinkedTokenSource(ct);
        bound.CancelAfter(RegistrationTimeout);
        var asks = plan.Fragments
            .SelectMany(f => _inventory.ReplicasOf(f.Node).Select(r => (Fragment: f, r.Key, Answer: _link.CheckAsync(r.Key, SpecOf(f), bound.Token))))
            .ToList();
        foreach (var ask in asks)
            try { await ask.Answer; } catch (Exception) { /* told below, by fragment */ }

        bool Said(PlannedFragment f, bool yes) =>
            asks.Any(a => a.Fragment == f && a.Answer.IsCompletedSuccessfully && a.Answer.Result.Ok == yes);

        // Every replica answered and none said yes, at least one saying why not: that is the answer, at once.
        var refusals = plan.Fragments.Where(f => !Said(f, true) && Said(f, false)).Select(f =>
            $"{f.Name} was not registered: refused by {f.Node}: " +
            asks.Where(a => a.Fragment == f && a.Answer.IsCompletedSuccessfully && !a.Answer.Result.Ok).Select(a => a.Answer.Result.Reason).First()).ToList();
        if (refusals.Count > 0) throw new ConflictException(string.Join(" ", refusals));

        var deadline = DateTime.UtcNow + RegistrationTimeout;
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            var eligibility = await _admission.EvaluateAsync(fragments);
            var missing = plan.Fragments.Where(f =>
            {
                var said = asks.Where(a => a.Fragment == f && a.Answer.IsCompletedSuccessfully && a.Answer.Result.Ok).Select(a => a.Key).ToHashSet();
                return !eligibility[f.Name].Eligible.Any(said.Contains);
            }).ToList();
            if (missing.Count == 0) return;
            if (DateTime.UtcNow > deadline)
                throw new ConflictException("No replica could run: " + string.Join(" ", missing.Select(f =>
                    $"{f.Name} ({eligibility[f.Name].Reason ?? "no replica that was asked is eligible."})")));
            await Task.Delay(200, ct);
        }
    }

    private DeploymentView View(Deployment d, IReadOnlyDictionary<string, FragmentEligibility>? eligibility) => new(
        d.PipelineId, d.PlanId, d.Origin, d.State, d.DeployedAt, d.Message,
        (d.Plan?.Fragments ?? []).Select(f => new DeployedFragment(f.Name, f.Node, f.Version, eligibility?.GetValueOrDefault(f.Name)?.Eligible.Count ?? 0)).ToList(),
        d.Plan?.Edges.Count ?? 0,
        _ledger.Sent.Where(t => !t.Running).Concat(_ledger.Queued).Count(t => t.View.PipelineId == d.PipelineId),
        _ledger.Sent.FirstOrDefault(t => t.Running && t.View.PipelineId == d.PipelineId)?.View.RunId,
        d.Armed?.Commit, d.Armed?.Bindings.Values.Select(b => b.Node).Distinct().Order(StringComparer.Ordinal).ToList());

    private void Publish(Deployment deployment)
    {
        _bus.Publish("deploy", new { planId = deployment.PlanId, pipelineId = deployment.PipelineId, state = deployment.State.Word(), message = deployment.Message });
        PublishDeployments();
    }

    // One snapshot at a time, each taken when its turn comes: a later one is never overtaken by an earlier one.
    private readonly SemaphoreSlim _publishing = new(1, 1);

    public void PublishDeployments() => _ = Task.Run(async () =>
    {
        await _publishing.WaitAsync();
        try { _bus.Publish("deployments", await DeploymentsAsync()); }
        catch (Exception ex) { _logger.LogWarning(ex, "The deployments could not be published"); }
        finally { _publishing.Release(); }
    });
}
