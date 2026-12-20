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
    public async Task When_Two_Edges_Fail_The_First_In_Declaration_Order_Wins_And_Open_Transfers_Are_Terminated()
    {
        var secondFailed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var initiator = new ScriptedInitiator((callIndex, _) =>
        {
            if (callIndex == 1)
                return Task.FromResult("t-open");
            secondFailed.TrySetResult();
            throw new InvalidOperationException("edge-2 failed first");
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
                ExitTimeout = TimeSpan.FromSeconds(5),
            });
            services.AddSingleton<ITransferInitiator>(initiator);
            services.AddSingleton<ITransferTerminator>(terminator);
        });

        await using var prod = await FakeNode.StartAsync(host, "p");
        await using var cons = await FakeNode.StartAsync(host, "c");

        prod.Channel.Remove(NodeChannel.Wire);
        prod.Channel.On<string, string, string, string, bool>(NodeChannel.Wire, async (_, _, alias, _) =>
        {
            if (alias == "e1")
            {
                await secondFailed.Task;
                return false;
            }
            return true;
        });

        var spec = new RunSpec(
            "run-par-fail",
            [
                Frag("p", new FragmentEdge("e1", FragmentEdgeDirection.Outbound), new FragmentEdge("e2", FragmentEdgeDirection.Outbound)),
                Frag("c", new FragmentEdge("e1", FragmentEdgeDirection.Inbound), new FragmentEdge("e2", FragmentEdgeDirection.Inbound)),
            ],
            [
                new RunEdge("p", "e1", "c", "e1"),
                new RunEdge("p", "e2", "c", "e2"),
            ]);

        var result = await host.Host.Services.GetRequiredService<IRunOrchestrator>().RunAsync(spec).WaitAsync(Wait);

        Assert.Equal(RunOutcome.Failed, result.Outcome);
        Assert.Contains("transfer p -> c could not be opened by the hub", result.Cause);
        Assert.Contains("t-open", terminator.Terminated);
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
