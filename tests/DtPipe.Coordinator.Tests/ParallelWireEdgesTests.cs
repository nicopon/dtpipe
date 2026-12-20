using System.Collections.Concurrent;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Tests.Infrastructure;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.Extensions.DependencyInjection;
using TransportR.Hub;
using Xunit;

namespace DtPipe.Coordinator.Tests;

/// <summary>
/// Edge wiring runs every edge's transfer initiation and both ends' Wire calls concurrently,
/// while reporting the first failing edge in declaration order and terminating all opened transfers.
/// </summary>
public sealed class ParallelWireEdgesTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    private static RunFragment Frag(string name, params FragmentEdge[] edges) =>
        new(new FragmentSpec(name, "v1", edges, Yaml: "x:\n  input: generate:1\n"), name, ["test"]);

    [Fact]
    public async Task Multiple_Edges_Are_Initiated_Concurrently()
    {
        var initiator = new BarrierInitiator(expected: 2);
        var terminator = new RecordingTerminator();

        await using var host = await CoordinatorTestHost.StartAsync(_ => { }, services =>
        {
            services.AddSingleton(new RunOrchestratorOptions
            {
                AdmissionTimeout = TimeSpan.FromSeconds(5),
                ReadyTimeout = TimeSpan.FromSeconds(5),
                TransferTimeoutMs = 5000,
                LinkTimeout = TimeSpan.FromSeconds(5),
                ExitTimeout = TimeSpan.FromSeconds(5),
            });
            services.AddSingleton<ITransferInitiator>(initiator);
            services.AddSingleton<ITransferTerminator>(terminator);
        });

        await using var prod = await FakeNode.StartAsync(host, "p");
        await using var cons = await FakeNode.StartAsync(host, "c");

        var spec = new RunSpec(
            "run-par-wire",
            [
                Frag("p", new FragmentEdge("e1", FragmentEdgeDirection.Outbound), new FragmentEdge("e2", FragmentEdgeDirection.Outbound)),
                Frag("c", new FragmentEdge("e1", FragmentEdgeDirection.Inbound), new FragmentEdge("e2", FragmentEdgeDirection.Inbound)),
            ],
            [
                new RunEdge("p", "e1", "c", "e1"),
                new RunEdge("p", "e2", "c", "e2"),
            ]);

        var runTask = host.Host.Services.GetRequiredService<IRunOrchestrator>().RunAsync(spec).WaitAsync(Wait);

        // Both edges must enter InitTransferAsync at the same time (would time out if sequential).
        await initiator.BothEntered.Task.WaitAsync(Wait);
        initiator.Release.SetResult();

        await Task.WhenAll(prod.Launched.Task, cons.Launched.Task).WaitAsync(Wait);
        await prod.ExitAsync(0, runId: "run-par-wire", fragment: "p", rowCounts: new Dictionary<string, long> { ["e1"] = 1, ["e2"] = 1 });
        await cons.ExitAsync(0, runId: "run-par-wire", fragment: "c", rowCounts: new Dictionary<string, long> { ["e1"] = 1, ["e2"] = 1 });

        var result = await runTask;
        Assert.Equal(RunOutcome.Succeeded, result.Outcome);
        Assert.Equal(2, initiator.Count);
    }

    [Fact]
    public async Task First_Failing_Edge_Wins_Ignores_Secondary_Failure_And_Terminates_Open_Transfers()
    {
        var edge1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var edge2Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var initiator = new ScriptedInitiator(async (callIndex, ct) =>
        {
            if (callIndex == 1)
            {
                edge1Started.TrySetResult();
                await edge2Started.Task;
                return "t-open";
            }
            edge2Started.TrySetResult();
            await edge1Started.Task;
            // Wait until edge 1 aborts wiring, then throw a non-cancellation secondary error.
            var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var _ = ct.Register(() => tcs.TrySetResult());
            await tcs.Task;
            throw new InvalidOperationException("secondary edge-2 failure");
        });
        var terminator = new RecordingTerminator();

        await using var host = await CoordinatorTestHost.StartAsync(_ => { }, services =>
        {
            services.AddSingleton(new RunOrchestratorOptions
            {
                AdmissionTimeout = TimeSpan.FromSeconds(5),
                ReadyTimeout = TimeSpan.FromSeconds(5),
                TransferTimeoutMs = 5000,
                LinkTimeout = TimeSpan.FromSeconds(5),
                ExitTimeout = TimeSpan.FromMilliseconds(300),
            });
            services.AddSingleton<ITransferInitiator>(initiator);
            services.AddSingleton<ITransferTerminator>(terminator);
        });

        await using var p1 = await FakeNode.StartAsync(host, "p1");
        await using var c1 = await FakeNode.StartAsync(host, "c1");
        await using var p2 = await FakeNode.StartAsync(host, "p2");
        await using var c2 = await FakeNode.StartAsync(host, "c2");

        p1.Channel.Remove(NodeChannel.Wire);
        p1.Channel.On<string, string, string, string, bool>(NodeChannel.Wire, (_, _, _, _) => Task.FromResult(false));

        var spec = new RunSpec(
            "run-par-fail",
            [
                Frag("p1", new FragmentEdge("e1", FragmentEdgeDirection.Outbound)),
                Frag("c1", new FragmentEdge("e1", FragmentEdgeDirection.Inbound)),
                Frag("p2", new FragmentEdge("e2", FragmentEdgeDirection.Outbound)),
                Frag("c2", new FragmentEdge("e2", FragmentEdgeDirection.Inbound)),
            ],
            [
                new RunEdge("p1", "e1", "c1", "e1"),
                new RunEdge("p2", "e2", "c2", "e2"),
            ]);

        var result = await host.Host.Services.GetRequiredService<IRunOrchestrator>().RunAsync(spec).WaitAsync(Wait);

        Assert.Equal(RunOutcome.Failed, result.Outcome);
        Assert.Contains("transfer p1 -> c1 could not be opened by the hub", result.Cause);
        Assert.DoesNotContain("p2 -> c2", result.Cause);
        Assert.Contains("t-open", terminator.Terminated);
    }

    [Fact]
    public async Task Wired_Edges_After_A_Failing_Edge_Are_Still_Counted_During_Teardown()
    {
        var edge2Wired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var edge1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var initiator = new ScriptedInitiator(async (callIndex, _) =>
        {
            if (callIndex == 1)
            {
                edge1Started.TrySetResult();
                await edge2Wired.Task;
                // Let edge 2's Wire response complete on the coordinator before edge 1 aborts wiring.
                await Task.Delay(100);
                throw new InvalidOperationException("edge-1 failed after edge-2 wired");
            }
            await edge1Started.Task;
            return "t-2";
        });
        var terminator = new RecordingTerminator();

        await using var host = await CoordinatorTestHost.StartAsync(_ => { }, services =>
        {
            services.AddSingleton(new RunOrchestratorOptions
            {
                AdmissionTimeout = TimeSpan.FromSeconds(5),
                ReadyTimeout = TimeSpan.FromSeconds(5),
                TransferTimeoutMs = 5000,
                LinkTimeout = TimeSpan.FromSeconds(5),
                ExitTimeout = TimeSpan.FromMilliseconds(300),
            });
            services.AddSingleton<ITransferInitiator>(initiator);
            services.AddSingleton<ITransferTerminator>(terminator);
        });

        await using var p1 = await FakeNode.StartAsync(host, "p1");
        await using var c1 = await FakeNode.StartAsync(host, "c1");
        await using var p2 = await FakeNode.StartAsync(host, "p2");
        await using var c2 = await FakeNode.StartAsync(host, "c2");

        var wiredCount = 0;
        foreach (var node in new[] { p2, c2 })
        {
            node.Channel.Remove(NodeChannel.Wire);
            node.Channel.On<string, string, string, string, bool>(NodeChannel.Wire, (_, _, _, _) =>
            {
                if (Interlocked.Increment(ref wiredCount) == 2)
                    edge2Wired.TrySetResult();
                return Task.FromResult(true);
            });
        }

        // p2/c2 were fully wired before edge 1 failed, so teardown must NOT put them in _cancelledFragments.
        // Leaving p2 silent must therefore be reported as unresponsive instead of ignored; c2 exits cleanly.
        c2.Channel.Remove(NodeChannel.Cancel);
        c2.Channel.On<string, string, bool>(NodeChannel.Cancel, async (runId, fragment) =>
        {
            await c2.ExitAsync(1, origin: ExitOrigins.Remote, runId: runId, fragment: fragment,
                rowCounts: new Dictionary<string, long> { ["e2"] = 0 });
            return true;
        });
        p2.Channel.Remove(NodeChannel.Cancel);
        p2.Channel.On<string, string, bool>(NodeChannel.Cancel, (_, _) => Task.FromResult(true));

        var spec = new RunSpec(
            "run-par-bookkeeping",
            [
                Frag("p1", new FragmentEdge("e1", FragmentEdgeDirection.Outbound)),
                Frag("c1", new FragmentEdge("e1", FragmentEdgeDirection.Inbound)),
                Frag("p2", new FragmentEdge("e2", FragmentEdgeDirection.Outbound)),
                Frag("c2", new FragmentEdge("e2", FragmentEdgeDirection.Inbound)),
            ],
            [
                new RunEdge("p1", "e1", "c1", "e1"),
                new RunEdge("p2", "e2", "c2", "e2"),
            ]);

        var result = await host.Host.Services.GetRequiredService<IRunOrchestrator>().RunAsync(spec).WaitAsync(Wait);

        Assert.Equal(RunOutcome.Failed, result.Outcome);
        Assert.Equal("p2", result.Cause);
        Assert.True(result.CauseIsUnresponsive);
        Assert.Contains("c2", result.Consequences);
        Assert.Contains("t-2", terminator.Terminated);
    }

    [Fact]
    public async Task Unreachable_Edge_After_A_Failing_Edge_Takes_Precedence()
    {
        var edge1Failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var edge2Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lostKey = default(ReplicaKey);

        var initiator = new ScriptedInitiator(async (callIndex, _) =>
        {
            if (callIndex == 1)
            {
                await edge2Entered.Task;
                edge1Failed.TrySetResult();
                throw new InvalidOperationException("edge-1 failed");
            }
            edge2Entered.TrySetResult();
            await edge1Failed.Task;
            throw new ReplicaUnreachableException(lostKey);
        });
        var terminator = new RecordingTerminator();

        await using var host = await CoordinatorTestHost.StartAsync(_ => { }, services =>
        {
            services.AddSingleton(new RunOrchestratorOptions
            {
                AdmissionTimeout = TimeSpan.FromSeconds(5),
                ReadyTimeout = TimeSpan.FromSeconds(5),
                TransferTimeoutMs = 5000,
                LinkTimeout = TimeSpan.FromSeconds(5),
                ExitTimeout = TimeSpan.FromMilliseconds(300),
            });
            services.AddSingleton<ITransferInitiator>(initiator);
            services.AddSingleton<ITransferTerminator>(terminator);
        });

        await using var p1 = await FakeNode.StartAsync(host, "p1");
        await using var c1 = await FakeNode.StartAsync(host, "c1");
        await using var p2 = await FakeNode.StartAsync(host, "p2");
        await using var c2 = await FakeNode.StartAsync(host, "c2");

        lostKey = host.Host.Services.GetRequiredService<ReplicaRegistry>().Replicas("p2").Single().Key;

        var spec = new RunSpec(
            "run-par-unreach",
            [
                Frag("p1", new FragmentEdge("e1", FragmentEdgeDirection.Outbound)),
                Frag("c1", new FragmentEdge("e1", FragmentEdgeDirection.Inbound)),
                Frag("p2", new FragmentEdge("e2", FragmentEdgeDirection.Outbound)),
                Frag("c2", new FragmentEdge("e2", FragmentEdgeDirection.Inbound)),
            ],
            [
                new RunEdge("p1", "e1", "c1", "e1"),
                new RunEdge("p2", "e2", "c2", "e2"),
            ]);

        var result = await host.Host.Services.GetRequiredService<IRunOrchestrator>().RunAsync(spec).WaitAsync(Wait);

        Assert.Equal(RunOutcome.Failed, result.Outcome);
        Assert.Equal("p2", result.Cause);
        Assert.True(result.CauseIsUnresponsive);
    }

    private sealed class BarrierInitiator(int expected) : ITransferInitiator
    {
        private int _count;
        public int Count => Volatile.Read(ref _count);
        public TaskCompletionSource BothEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task<string> InitTransferAsync(Guid producerClientId, Guid consumerClientId, TimeSpan timeout, CancellationToken ct)
        {
            var n = Interlocked.Increment(ref _count);
            if (n == expected) BothEntered.TrySetResult();
            await Release.Task.WaitAsync(ct);
            return $"t-{n}";
        }
    }

    private sealed class ScriptedInitiator(Func<int, CancellationToken, Task<string>> handler) : ITransferInitiator
    {
        private int _count;
        public Task<string> InitTransferAsync(Guid producerClientId, Guid consumerClientId, TimeSpan timeout, CancellationToken ct) =>
            handler(Interlocked.Increment(ref _count), ct);
    }

    private sealed class RecordingTerminator : ITransferTerminator
    {
        public ConcurrentBag<string> Terminated { get; } = [];
        public Task TerminateAsync(string transferId, CancellationToken ct = default)
        {
            Terminated.Add(transferId);
            return Task.CompletedTask;
        }
    }
}
