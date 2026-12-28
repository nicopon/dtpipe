using System.Collections.Concurrent;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Coordinator.Server.Runs;
using DtPipe.Jobs.Coordinator;
using DtPipe.Tests.Shared;
using Microsoft.AspNetCore.SignalR;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// The contract of a bound brick, observed by its node when a health read or a launch asks for it: a brick whose text did not move
/// and whose source did goes red and refuses the launch, and an observation nothing renews loses its worth with its age.
/// </summary>
public sealed partial class ArmedDeploymentTests
{
    private const string PinnedHash = "aaaaaaaaaaaaaaaaaaaaaaaa";
    private const string OtherHash = "bbbbbbbbbbbbbbbbbbbbbbbb";

    private static string ContractOf(string hash) => $$$"""{"version":1,"hash":"{{{hash}}}","schema":{"fields":[]}}""";

    /// <summary>The replica of <c>n</c> as the coordinator reaches it: what its brick produces now, how it judges it, and what it was asked.</summary>
    private sealed class ObservedNode : ISingleClientProxy, IHubClients, IHubContext<NodeChannelHub>
    {
        public string? Produces { get; set; } = ContractOf(PinnedHash);
        public string? Error { get; set; }
        public string? Refuses { get; set; }

        /// <summary>Whether <see cref="Error"/> is a read that time ended.</summary>
        public bool TimedOut { get; set; }

        /// <summary>What reaching the node ends with in place of an answer.</summary>
        public Exception? Fails { get; set; }
        public SourceCheck Judges { get; set; } = new(SourceVerdicts.Unread, "The node was not expected to be asked.");
        public ConcurrentQueue<string> Calls { get; } = new();

        public Task<T> InvokeCoreAsync<T>(string method, object?[] args, CancellationToken cancellationToken = default)
        {
            Calls.Enqueue(method);
            if (Fails is { } failure) return Task.FromException<T>(failure);
            object answer = method switch
            {
                NodeChannel.SampleBrick => new BrickSample(Error is null ? [] : null, Error, Error is null ? Produces : null),
                NodeChannel.ObserveBrick => new BrickObservation(Error is null && Refuses is null ? Produces : null, Error, Refuses, TimedOut),
                NodeChannel.CheckSource => Judges,
                NodeChannel.CheckSink => new SinkCheck(Error is null, Error ?? "", TimedOut),
                _ => throw new NotSupportedException(method),
            };
            return Task.FromResult((T)answer);
        }

        public Task SendCoreAsync(string method, object?[] args, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        IHubClients IHubContext<NodeChannelHub>.Clients => this;
        public IGroupManager Groups => throw new NotSupportedException();
        public ISingleClientProxy Client(string connectionId) => this;
        IClientProxy IHubClients<IClientProxy>.Client(string connectionId) => this;
        public IClientProxy All => throw new NotSupportedException();
        public IClientProxy AllExcept(IReadOnlyList<string> excludedConnectionIds) => throw new NotSupportedException();
        public IClientProxy Clients(IReadOnlyList<string> connectionIds) => throw new NotSupportedException();
        public IClientProxy Group(string groupName) => throw new NotSupportedException();
        public IClientProxy GroupExcept(string groupName, IReadOnlyList<string> excludedConnectionIds) => throw new NotSupportedException();
        IClientProxy IHubClients<IClientProxy>.Groups(IReadOnlyList<string> groupNames) => throw new NotSupportedException();
        public IClientProxy User(string userId) => throw new NotSupportedException();
        public IClientProxy Users(IReadOnlyList<string> userIds) => throw new NotSupportedException();
    }

    /// <summary>A pipeline armed on a brick at the version and the contract its pin holds, whose node answers as the result says.</summary>
    private async Task<ObservedNode> ArmedObservedAsync(string mode, params string[] capabilities)
    {
        var node = new ObservedNode();
        _hub = node;
        Restart();
        await NodeAsync("n", "crm", NodeRole.Data, capabilities: capabilities);
        await NodeAsync("r1", "crm", NodeRole.Runner);
        await _deployments.ArmAsync(ArmedWith(new Binding("n", "src", mode, BindingPin.Of(VersionOf(Brick()), ContractOf(PinnedHash)))), Job, CancellationToken.None);
        await SettledAsync();
        return node;
    }

    private async Task<RunView> LaunchedAsync()
    {
        var run = _deployments.Enqueue("p");
        await RanAsync(run);
        return Journaled(run.RunId);
    }

    [Theory]
    [InlineData("strict")]
    [InlineData("contract")]
    [InlineData("compatible")]
    public async Task A_Brick_Whose_Text_Did_Not_Move_And_Whose_Contract_Broke_Is_A_Drift_And_Refuses_The_Launch(string mode)
    {
        var node = await ArmedObservedAsync(mode);
        node.Produces = ContractOf(OtherHash);
        node.Judges = new SourceCheck(SourceVerdicts.Breaking, "city: was in the contract, is gone");

        var view = await ViewWhenAsync(v => v.Status == HealthStatus.Critical);
        var refused = await LaunchedAsync();

        var cause = Cause(view, HealthCauses.ContractDrift);
        Assert.Equal(("src", "n", HealthSeverity.Critical), (cause.Alias, cause.Node, cause.Severity));
        Assert.Contains("city: was in the contract, is gone", cause.Message);
        Assert.Equal(RunState.Refused, refused.State);
        Assert.Contains($"'src' is bound to brick 'src' on n in mode '{mode}'", refused.Refusal);
        Assert.Contains("city: was in the contract, is gone", refused.Refusal);
        Assert.Empty(_runs.Specs);
    }

    /// <summary>
    /// A run is held to what the node observed, never to the pin, under the rule of the mode; a pin the hash alone agrees with, and a mode
    /// that observes nothing, hand nothing. A source that refused its contract is observed again before the next run.
    /// </summary>
    [Theory]
    [InlineData("strict", ContractRules.Same)]
    [InlineData("contract", ContractRules.Same)]
    [InlineData("compatible", ContractRules.Compatible)]
    [InlineData("tolerant", null)]
    public async Task A_Run_Hands_Its_Source_The_Contract_Last_Observed_Under_The_Rule_Of_Its_Mode(string mode, string? rule)
    {
        var node = await ArmedObservedAsync(mode);
        node.Produces = ContractOf(OtherHash);
        node.Judges = new SourceCheck(SourceVerdicts.Same, "");

        await LaunchedAsync();
        var asked = node.Calls.Count;
        _runs.Refuses = "p@n";
        await LaunchedAsync();
        _runs.Refuses = null;
        node.Produces = ContractOf(PinnedHash);
        await LaunchedAsync();

        var handed = _runs.Specs.Select(s => s.Fragments.Single(f => f.Name == "p@n").Contracts).ToList();
        Assert.All(_runs.Specs, s => Assert.Null(s.Fragments.Single(f => f.Name == "p@r1").Contracts));
        if (rule is null)
        {
            Assert.Equal([null, null, null], handed);
            return;
        }
        Assert.Equal(
            [(ContractOf(OtherHash), rule), (ContractOf(OtherHash), rule), (ContractOf(PinnedHash), rule)],
            handed.Select(h => (h!["src"].Contract, h["src"].Rule)));
        Assert.True(node.Calls.Count > asked, "the source that refused its contract was not observed again");
    }

    [Fact]
    public async Task An_Observation_That_Cannot_Be_Renewed_Goes_From_Ok_To_Warning_To_Critical_With_Its_Age()
    {
        var node = await ArmedObservedAsync("compatible");
        _time.Advance(TimeSpan.FromHours(1));
        // The coordinator asks nothing of its own accord, however old what it knows is.
        Assert.Empty(node.Calls);
        await ViewWhenAsync(v => v.Status == HealthStatus.Ok);
        node.Error = "╰────╯\nError: -> InvalidOperationException: The query gives no name to columns 2, 4.\n[09:20:11 ERR] The run failed.";

        _time.Advance(TimeSpan.FromMinutes(14));
        Assert.Equal(HealthStatus.Ok, (await ViewAsync()).Status);
        _time.Advance(TimeSpan.FromMinutes(6));
        var warned = await ViewWhenAsync(v => v.Status != HealthStatus.Ok);
        var held = await LaunchedAsync();
        _time.Advance(TimeSpan.FromMinutes(30));
        var lost = await ViewWhenAsync(v => v.Status != HealthStatus.Warning);
        var refused = await LaunchedAsync();

        Assert.Equal(HealthStatus.Warning, warned.Status);
        Assert.EndsWith("still counts: The query gives no name to columns 2, 4.", Cause(warned, HealthCauses.ContractUnobserved).Message);
        Assert.Equal(RunState.Succeeded, held.State);
        Assert.Equal(HealthStatus.Critical, lost.Status);
        Assert.Contains("The query gives no name to columns 2, 4.", Cause(lost, HealthCauses.ContractUnobserved).Message);
        Assert.Equal(RunState.Refused, refused.State);
        Assert.Contains("The query gives no name to columns 2, 4.", refused.Refusal);
    }

    public static TheoryData<string, Exception?, bool, bool> Unanswered() => new()
    {
        { "dtpipe did not answer within 35s.", null, true, true },
        { "n did not answer within 40s.", new OperationCanceledException(), false, true },
        { "The table is gone.", null, false, false },
        { "the connection of its replica", new IOException("closed"), false, false },
    };

    /// <summary>
    /// Time says nothing of a source: its run goes ahead, held to the pinned contract, the health telling it. An error of the source and a node
    /// that cannot be reached refuse it.
    /// </summary>
    [Theory]
    [MemberData(nameof(Unanswered))]
    public async Task Time_Alone_Lets_A_Run_Go_Unobserved_Held_To_The_Pin(string said, Exception? fails, bool timedOut, bool goes)
    {
        var node = await ArmedObservedAsync("contract", NodeChannel.ObserveBrick);
        (node.Error, node.Fails, node.TimedOut) = (said, fails, timedOut);

        var run = await LaunchedAsync();
        var view = await ViewWhenAsync(v => v.Causes.Any(c => c.Code == HealthCauses.ContractUnobserved));

        var cause = Cause(view, HealthCauses.ContractUnobserved);
        Assert.Contains(said, cause.Message);
        Assert.Equal(goes ? HealthSeverity.Warning : HealthSeverity.Critical, cause.Severity);
        if (!goes)
        {
            Assert.Equal(RunState.Refused, run.State);
            Assert.Contains(said, run.Refusal);
            return;
        }
        Assert.Equal(RunState.Succeeded, run.State);
        Assert.Equal(BindingVerdicts.Unobserved, Assert.Single(run.Plan!.Bindings).Verdict);
        Assert.Equal(
            new ContractLaunch(ContractOf(PinnedHash), ContractRules.Same, Unobserved: true),
            Assert.Single(_runs.Specs).Fragments.Single(f => f.Name == "p@n").Contracts!["src"]);
    }

    [Theory]
    [InlineData(true, BindingVerdicts.Unobserved, false)]
    [InlineData(false, BindingVerdicts.Unread, true)]
    public async Task A_Sink_That_Time_Kept_From_Telling_Lets_The_Run_Go(bool timedOut, string verdict, bool blocking)
    {
        _hub = new ObservedNode { Error = "dtpipe did not answer within 35s.", TimedOut = timedOut };
        BindingVerifier? verifier = null;
        _verifier = (bricks, nodes) => verifier = new BindingVerifier(bricks, nodes, _bus, _options, _time);
        Restart();
        var sink = TestBricks.Announced("dst", BrickKind.Sink, """{"output":"sqlite:a"}""", "sink");
        await NodeAsync("n", "crm", NodeRole.Data, sink);

        var found = await verifier!.VerdictAsync(new Binding("n", "dst", "compatible", BindingPin.Of(sink.Version, ContractOf(PinnedHash))), CancellationToken.None);

        Assert.Equal((verdict, blocking, null), (found.Verdict, found.Blocking, found.Contract));
    }

    [Theory]
    [InlineData("strict")]
    [InlineData("contract")]
    [InlineData("compatible")]
    public async Task The_Pinned_Structure_Under_Another_Hash_Is_No_Drift(string mode)
    {
        var node = await ArmedObservedAsync(mode);
        node.Produces = ContractOf(OtherHash);
        node.Judges = new SourceCheck(SourceVerdicts.Compatible, "");

        var view = await ViewWhenAsync(v => v.Status != HealthStatus.Warning);
        var run = await LaunchedAsync();

        Assert.Equal(HealthStatus.Ok, view.Status);
        Assert.DoesNotContain(view.Causes, c => c.Code == HealthCauses.ContractDrift);
        Assert.Equal(RunState.Succeeded, run.State);
        Assert.Contains(NodeChannel.CheckSource, node.Calls);
    }

    [Fact]
    public async Task A_Tolerant_Binding_Whose_Contract_Broke_Is_Told_And_Runs()
    {
        var node = await ArmedObservedAsync("tolerant");
        node.Produces = ContractOf(OtherHash);
        node.Judges = new SourceCheck(SourceVerdicts.Breaking, "city: was in the contract, is gone");

        var view = await ViewWhenAsync(v => v.Causes.Any(c => c.Code == HealthCauses.ContractDrift));
        var asked = node.Calls.Count;
        var run = await LaunchedAsync();

        Assert.Equal(HealthStatus.Ok, view.Status);
        Assert.Equal(HealthSeverity.Info, Cause(view, HealthCauses.ContractDrift).Severity);
        Assert.Equal(RunState.Succeeded, run.State);
        Assert.Equal(asked, node.Calls.Count);
    }

    [Fact]
    public async Task A_Host_That_Observes_Is_Asked_To_And_An_Earlier_One_Gives_The_Contract_Of_Its_Sample()
    {
        var node = await ArmedObservedAsync("compatible", NodeChannel.ObserveBrick);
        await ViewWhenAsync(v => v.Status == HealthStatus.Ok);
        Assert.Equal([NodeChannel.ObserveBrick], node.Calls);

        var earlier = await ArmedObservedAsync("compatible");
        await ViewWhenAsync(v => v.Status == HealthStatus.Ok);
        Assert.Equal([NodeChannel.SampleBrick], earlier.Calls);
    }

    [Fact]
    public async Task A_Brick_A_Sample_Run_Refuses_Is_Told_Not_Watched_And_Runs()
    {
        var node = await ArmedObservedAsync("contract", NodeChannel.ObserveBrick);
        node.Refuses = "Sample mode refuses this pipeline: its source could modify data.";

        var view = await ViewWhenAsync(v => v.Status != HealthStatus.Warning);
        var run = await LaunchedAsync();

        Assert.Equal(HealthStatus.Ok, view.Status);
        var cause = Cause(view, HealthCauses.ContractUnwatched);
        Assert.Equal(HealthSeverity.Info, cause.Severity);
        Assert.Contains("its source could modify data", cause.Message);
        Assert.Equal(RunState.Succeeded, run.State);
        Assert.Equal([NodeChannel.ObserveBrick], node.Calls);
    }
}
