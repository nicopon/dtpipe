using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Jobs;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Coordinator.Server.Nodes;

public sealed record TopologyPipeline(string Id, string? Header, bool Armed, bool ViaRunner);

public sealed record TopologyEdge(string From, string To, bool MatrixAllowed, IReadOnlyList<TopologyPipeline> Pipelines);

public sealed record TopologyMatrixEdge(string From, string To);

public sealed record NodeTopologyView(IReadOnlyList<TopologyEdge> Edges, IReadOnlyList<TopologyMatrixEdge> MatrixEdges);

/// <summary>
/// Derives the logical node-to-node pipeline graph from the library and evaluates each link against
/// the flow matrix, cached across <see cref="Subjects"/> events.
/// </summary>
public sealed class NodeTopology
{
    public static readonly IReadOnlyList<string> Subjects = ["nodes", "rights", "library", "deployments"];

    private readonly PipelineLibrary _library;
    private readonly NodeInventory _inventory;
    private readonly DeploymentManager _deployments;
    private readonly RightsStore _rights;
    private readonly EventBus _bus;
    private readonly SemaphoreSlim _computing = new(1, 1);
    private readonly object _lock = new();
    private (long Generation, NodeTopologyView View)? _kept;

    public NodeTopology(
        PipelineLibrary library,
        NodeInventory inventory,
        DeploymentManager deployments,
        RightsStore rights,
        EventBus bus)
    {
        (_library, _inventory, _deployments, _rights, _bus) = (library, inventory, deployments, rights, bus);
    }

    public async Task<NodeTopologyView> ReadAsync(CancellationToken ct)
    {
        var generation = _bus.CountOf(Subjects);
        lock (_lock)
        {
            if (_kept is { } kept && kept.Generation == generation) return kept.View;
        }

        await _computing.WaitAsync(ct);
        try
        {
            generation = _bus.CountOf(Subjects);
            lock (_lock)
            {
                if (_kept is { } kept && kept.Generation == generation) return kept.View;
            }

            var view = await ComputeAsync(ct);
            lock (_lock)
            {
                _kept = (generation, view);
            }
            return view;
        }
        finally
        {
            _computing.Release();
        }
    }

    private async Task<NodeTopologyView> ComputeAsync(CancellationToken ct)
    {
        var jobs = await _library.JobsAsync(ct);
        var byEdge = new Dictionary<(string From, string To), Dictionary<string, (string? Header, bool Armed, bool ViaRunner)>>();

        foreach (var (id, header, yaml) in jobs)
        {
            YamlMappingNode root;
            try { root = JobYaml.Parse(yaml); }
            catch (Exception) { continue; }

            var branches = JobYaml.Branches(root);
            var brickByAlias = new Dictionary<string, BrickReference>(StringComparer.Ordinal);
            var upstreamByAlias = new Dictionary<string, List<string>>(StringComparer.Ordinal);
            foreach (var (alias, branch) in branches)
            {
                if (BrickRef.Of(alias, branch) is { } brick) brickByAlias[alias] = brick;
                upstreamByAlias[alias] = [.. JobYaml.Aliases(branch, JobKeys.From), .. JobYaml.Aliases(branch, JobKeys.Ref)];
            }

            var armed = _deployments.ArmedOf(id) is not null;
            foreach (var sink in brickByAlias.Values.Where(b => b.IsSink))
            {
                foreach (var (sourceNode, viaRunner) in TraceSources(sink.Alias, brickByAlias, upstreamByAlias))
                {
                    var key = (sourceNode, sink.Node);
                    if (!byEdge.TryGetValue(key, out var pipelines))
                        byEdge[key] = pipelines = new Dictionary<string, (string?, bool, bool)>(StringComparer.Ordinal);
                    if (pipelines.TryGetValue(id, out var existing))
                        pipelines[id] = (header, armed, existing.ViaRunner || viaRunner);
                    else
                        pipelines[id] = (header, armed, viaRunner);
                }
            }
        }

        var (doc, _, runnerGroups) = _rights.View();
        var nodes = _inventory.Snapshot();
        var groupsByNode = new Dictionary<string, IReadOnlySet<string>>(StringComparer.Ordinal);
        foreach (var identity in doc.Identities.Where(i => i.IsNode && i.Enabled))
            groupsByNode[identity.Name] = identity.Groups.ToHashSet(StringComparer.Ordinal);
        foreach (var node in nodes)
            groupsByNode.TryAdd(node.Name, node.Groups.ToHashSet(StringComparer.Ordinal));

        var runnerGroupSets = new List<IReadOnlySet<string>>();
        foreach (var identity in doc.Identities.Where(i => i.IsNode && i.Enabled && i.Runner))
            runnerGroupSets.Add(identity.Groups.ToHashSet(StringComparer.Ordinal));
        foreach (var node in nodes.Where(n => n.Role == NodeRole.Runner))
        {
            if (groupsByNode.TryGetValue(node.Name, out var g)) runnerGroupSets.Add(g);
        }
        if (runnerGroups.Count > 0)
            runnerGroupSets.Add(runnerGroups);

        bool DirectAllowed(string from, string to) =>
            groupsByNode.TryGetValue(from, out var fg) && groupsByNode.TryGetValue(to, out var tg) && _rights.CanSend(fg, tg);

        bool ViaRunnerAllowed(string from, string to) =>
            groupsByNode.TryGetValue(from, out var fg) && groupsByNode.TryGetValue(to, out var tg)
            && runnerGroupSets.Any(rg => _rights.CanSend(fg, rg) && _rights.CanSend(rg, tg));

        var edges = byEdge
            .OrderBy(kv => kv.Key.From, StringComparer.Ordinal)
            .ThenBy(kv => kv.Key.To, StringComparer.Ordinal)
            .Select(kv =>
            {
                var list = kv.Value
                    .OrderBy(p => p.Key, StringComparer.Ordinal)
                    .Select(p => new TopologyPipeline(p.Key, p.Value.Header, p.Value.Armed, p.Value.ViaRunner))
                    .ToList();
                var allowed = (!list.Any(p => !p.ViaRunner) || DirectAllowed(kv.Key.From, kv.Key.To))
                    && (!list.Any(p => p.ViaRunner) || ViaRunnerAllowed(kv.Key.From, kv.Key.To));
                return new TopologyEdge(kv.Key.From, kv.Key.To, allowed, list);
            })
            .ToList();

        var dataNodes = nodes.Where(n => n.Role != NodeRole.Runner).OrderBy(n => n.Name, StringComparer.Ordinal).ToList();
        var matrixEdges = new List<TopologyMatrixEdge>();
        foreach (var a in dataNodes)
        {
            var fg = a.Groups.ToHashSet(StringComparer.Ordinal);
            foreach (var b in dataNodes)
            {
                if (string.Equals(a.Name, b.Name, StringComparison.Ordinal)) continue;
                var tg = b.Groups.ToHashSet(StringComparer.Ordinal);
                if (_rights.CanSend(fg, tg))
                    matrixEdges.Add(new TopologyMatrixEdge(a.Name, b.Name));
            }
        }

        return new NodeTopologyView(edges, matrixEdges);
    }

    private static IEnumerable<(string SourceNode, bool ViaRunner)> TraceSources(
        string sinkAlias,
        IReadOnlyDictionary<string, BrickReference> brickByAlias,
        IReadOnlyDictionary<string, List<string>> upstreamByAlias)
    {
        var seen = new HashSet<(string Alias, bool CrossedNonBrick)>();
        var queue = new Queue<(string Alias, bool CrossedNonBrick)>();
        foreach (var up in upstreamByAlias.GetValueOrDefault(sinkAlias) ?? [])
        {
            if (seen.Add((up, false))) queue.Enqueue((up, false));
        }

        while (queue.Count > 0)
        {
            var (alias, crossed) = queue.Dequeue();
            if (brickByAlias.TryGetValue(alias, out var brick) && !brick.IsSink)
            {
                yield return (brick.Node, crossed);
                continue;
            }
            var nextCrossed = crossed || !brickByAlias.ContainsKey(alias);
            foreach (var up in upstreamByAlias.GetValueOrDefault(alias) ?? [])
            {
                if (seen.Add((up, nextCrossed))) queue.Enqueue((up, nextCrossed));
            }
        }
    }
}
