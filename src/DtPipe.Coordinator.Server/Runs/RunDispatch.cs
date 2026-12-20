using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Deployments;

namespace DtPipe.Coordinator.Server.Runs;

/// <summary>
/// Pure. Which waiting runs start now, first come first served.
/// Runs of the same pipeline, or sharing an exclusive resource (a sink brick or an unknown brick), never overlap.
/// Each data node admits at most <c>maxPerDataNode</c> concurrent runs; a runner never counts, as it hosts no data
/// and each fragment is its own child process.
/// </summary>
public static class RunDispatch
{
    /// <summary>
    /// What a run claims on data nodes. <see cref="ExclusiveResources"/> are sink bricks that cannot overlap across runs.
    /// <see cref="ExclusiveNodes"/> are data nodes where the run requires full exclusive access (fail-closed when a brick
    /// kind is unknown, a binding names no brick, or a fragment runs raw YAML).
    /// </summary>
    public sealed record ResourceClaim(
        string PipelineId,
        IReadOnlySet<string> DataNodes,
        IReadOnlySet<string> ExclusiveResources,
        IReadOnlySet<string>? ExclusiveNodes = null);

    public sealed record WaitingClaim(string RunId, ResourceClaim Claim);

    /// <summary>
    /// The runs of <paramref name="waiting"/>, oldest first, that start now while allowing up to <paramref name="maxPerDataNode"/>
    /// distinct pipelines with disjoint exclusive resources on each data node.
    /// </summary>
    public static IReadOnlyList<string> Startable(
        IEnumerable<ResourceClaim> sent,
        IReadOnlyList<WaitingClaim> waiting,
        int maxPerDataNode = 1)
    {
        if (maxPerDataNode < 1) throw new ArgumentOutOfRangeException(nameof(maxPerDataNode), "Must be at least 1.");

        var runningPipelines = new HashSet<string>(StringComparer.Ordinal);
        var runningExclusive = new HashSet<string>(StringComparer.Ordinal);
        var runningExclusiveNodes = new HashSet<string>(StringComparer.Ordinal);
        var nodeLoad = new Dictionary<string, int>(StringComparer.Ordinal);
        var blockedNodes = new HashSet<string>(StringComparer.Ordinal);

        foreach (var claim in sent)
        {
            if (claim.PipelineId.Length > 0) runningPipelines.Add(claim.PipelineId);
            runningExclusive.UnionWith(claim.ExclusiveResources);
            if (claim.ExclusiveNodes is { Count: > 0 } exNodes) runningExclusiveNodes.UnionWith(exNodes);
            foreach (var node in claim.DataNodes)
                nodeLoad[node] = nodeLoad.GetValueOrDefault(node) + 1;
        }

        var start = new List<string>();
        foreach (var item in waiting)
        {
            var claim = item.Claim;
            var pipelineBusy = claim.PipelineId.Length > 0 && runningPipelines.Contains(claim.PipelineId);
            var exclusiveBusy = claim.ExclusiveResources.Overlaps(runningExclusive);
            var wantsExclusiveNode = claim.ExclusiveNodes is { Count: > 0 } exNodes
                && exNodes.Any(n => nodeLoad.GetValueOrDefault(n) > 0 || blockedNodes.Contains(n));
            var nodeBusy = wantsExclusiveNode
                || claim.DataNodes.Any(n => blockedNodes.Contains(n) || runningExclusiveNodes.Contains(n) || nodeLoad.GetValueOrDefault(n) >= maxPerDataNode);

            if (!pipelineBusy && !exclusiveBusy && !nodeBusy)
            {
                start.Add(item.RunId);
                if (claim.PipelineId.Length > 0) runningPipelines.Add(claim.PipelineId);
                runningExclusive.UnionWith(claim.ExclusiveResources);
                if (claim.ExclusiveNodes is { Count: > 0 } claimedEx) runningExclusiveNodes.UnionWith(claimedEx);
                foreach (var node in claim.DataNodes)
                    nodeLoad[node] = nodeLoad.GetValueOrDefault(node) + 1;
            }
            else
            {
                // Keep FIFO ordering: an older waiting run reserves its pipeline and exclusive resources,
                // and blocks any data node where it waited for capacity (or exclusive ownership) so younger runs never starve it.
                if (claim.PipelineId.Length > 0) runningPipelines.Add(claim.PipelineId);
                runningExclusive.UnionWith(claim.ExclusiveResources);
                if (nodeBusy)
                {
                    foreach (var node in claim.DataNodes)
                        blockedNodes.Add(node);
                    if (claim.ExclusiveNodes is { Count: > 0 } waitedEx)
                        blockedNodes.UnionWith(waitedEx);
                }
            }
        }
        return start;
    }

    /// <summary>
    /// The nodes of a plan's fragments, runners excepted. A node the inventory does not know is a
    /// data node: an offline runner then serialises runs, never lets two share a data node.
    /// </summary>
    public static IReadOnlySet<string> DataNodes(DistributionPlan plan, IReadOnlyDictionary<string, NodeRole> roles) =>
        DataNodes(plan.Fragments.Select(f => f.Node), roles);

    /// <summary>The data nodes among <paramref name="nodes"/>: what an armed deployment's bindings name.</summary>
    public static IReadOnlySet<string> DataNodes(IEnumerable<string> nodes, IReadOnlyDictionary<string, NodeRole> roles) =>
        nodes
            .Where(node => !roles.TryGetValue(node, out var role) || role != NodeRole.Runner)
            .ToHashSet(StringComparer.Ordinal);

    /// <summary>
    /// The data nodes of <paramref name="plan"/> that the run does not hold, empty when it holds them all. A run holds its data
    /// nodes from the bindings of its deployment, before its plan exists, and a plan that reaches another data node would run
    /// beside a run it was never ordered after: it is refused.
    /// </summary>
    public static IReadOnlyList<string> Unheld(DistributionPlan plan, IReadOnlySet<string> held, IReadOnlyDictionary<string, NodeRole> roles) =>
        DataNodes(plan, roles).Where(node => !held.Contains(node)).Order(StringComparer.Ordinal).ToList();
}
