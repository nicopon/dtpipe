using System.Text.Json.Serialization;

namespace DtPipe.Coordinator.Server.Runs;

/// <summary>
/// What a supervisor reads of a run (<c>/health/runs</c>, a monitor's token): who the run is, when it was queued, started and ended,
/// the plan it ran, what each fragment reported and how many rows crossed each edge. <see cref="Of"/> names every field it writes;
/// a field of <see cref="RunView"/> it does not name is never read by a monitor: <see cref="RunView.LaunchedBy"/>,
/// <see cref="RunView.IdempotencyKey"/>, <see cref="RunView.Parameters"/>, <see cref="RunView.Cursors"/>, the replicas and their
/// origin, and the result's cause and consequences. <see cref="Refusal"/> and <see cref="Reason"/> are the server's sentences, copied
/// whole: one may name a parameter's value, which is never a secret, though <see cref="RunView.Parameters"/> is not written. A queued run has no start and no plan, a run in flight has its plan and no
/// report or count: both come from the fragments' <c>Exited</c>. There is no total of rows for a run, since a row crosses several edges.
/// </summary>
internal sealed record MonitorRun(
    string RunId, string? PipelineId, string PlanId, [property: JsonConverter(typeof(WireEnumConverter<RunState>))] RunState State, string? Description,
    DateTimeOffset? QueuedAt, DateTimeOffset? StartedAt, DateTimeOffset? FinishedAt, string? Reason, string? Refusal, bool SinkMayBePartial,
    IReadOnlyList<MonitorEdgeCount>? EdgeCounts, IReadOnlyList<MonitorFragmentReport>? Reports, MonitorPlan? Plan)
{
    /// <summary>The longest <see cref="MonitorFragmentReport.FirstFault"/> a monitor reads, in characters.</summary>
    public const int MaxFirstFaultLength = 1000;

    public static MonitorRun Of(RunView run) => new(
        run.RunId, run.PipelineId, run.PlanId, run.State, run.Description,
        run.QueuedAt, run.State == RunState.Queued ? null : run.StartedAt, run.FinishedAt, run.Reason, run.Refusal, run.SinkMayBePartial,
        run.Result?.EdgeCounts.Select(MonitorEdgeCount.Of).ToList(),
        run.Result?.Reports.Values.Select(MonitorFragmentReport.Of).ToList(),
        run.Plan is { } plan ? MonitorPlan.Of(plan) : null);
}

/// <summary>One edge's counts, each end's as that end's fragment reported it (null: it did not), and the protection each end applied, a word or null.</summary>
internal sealed record MonitorEdgeCount(
    string ProducerFragment, string ProducerAlias, string ConsumerFragment, string ConsumerAlias,
    long? Sent, long? Received, string? ProducerProtection, string? ConsumerProtection)
{
    public static MonitorEdgeCount Of(EdgeCount edge) => new(
        edge.ProducerFragment, edge.ProducerAlias, edge.ConsumerFragment, edge.ConsumerAlias,
        edge.Sent, edge.Received, edge.ProducerProtection, edge.ConsumerProtection);
}

/// <summary>
/// What a fragment reported when its process ended. <see cref="Origin"/> is <c>local</c> or <c>remote</c> and null for a fragment that
/// exited with 0. <see cref="FirstFault"/> is the coordinator's and the transport's own words, cut to
/// <see cref="MonitorRun.MaxFirstFaultLength"/>; the engine's message never reaches the coordinator.
/// </summary>
internal sealed record MonitorFragmentReport(
    string Fragment, int ExitCode, string? Origin, IReadOnlyDictionary<string, long> RowCounts, string? FirstFault)
{
    public static MonitorFragmentReport Of(FragmentExitReport report) => new(
        report.Fragment, report.ExitCode,
        report.Origin switch { FaultOrigin.Local => "local", FaultOrigin.Remote => "remote", _ => null },
        report.RowCounts, Cut(report.FirstFault));

    private static string? Cut(string? text)
    {
        if (text is null || text.Length <= MonitorRun.MaxFirstFaultLength) return text;
        // Never half of a surrogate pair.
        var end = char.IsHighSurrogate(text[MonitorRun.MaxFirstFaultLength - 1]) ? MonitorRun.MaxFirstFaultLength - 1 : MonitorRun.MaxFirstFaultLength;
        return text[..end];
    }
}

/// <summary>The plan a run ran: the runner it used, each fragment at its version, each binding with the brick version it met and its mode's verdict.</summary>
internal sealed record MonitorPlan(
    string PlanId, string? Runner, IReadOnlyList<MonitorPlanFragment> Fragments, IReadOnlyList<MonitorPlanBinding> Bindings)
{
    public static MonitorPlan Of(RunPlan plan) => new(
        plan.PlanId, plan.Runner,
        plan.Fragments.Select(f => new MonitorPlanFragment(f.Name, f.Node, f.Version)).ToList(),
        plan.Bindings.Select(b => new MonitorPlanBinding(b.Alias, b.Node, b.Brick, b.BrickVersion, b.Mode, b.Verdict)).ToList());
}

/// <summary>A fragment of the plan: its name, its node and its version, never the values its bricks ran with.</summary>
internal sealed record MonitorPlanFragment(string Name, string Node, string Version);

internal sealed record MonitorPlanBinding(string Alias, string Node, string Brick, string BrickVersion, string Mode, string Verdict);
