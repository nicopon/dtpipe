using System.Collections.Concurrent;
using System.Diagnostics;
using DtPipe.Coordinator;
using DtPipe.Coordinator.Tests.Infrastructure;
using DtPipe.PipelineNode.Tests.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using TransportR.Hub;
using Xunit;

namespace DtPipe.PipelineNode.Tests;

/// <summary>
/// The one clock a run has: once a fragment has failed because its transfer failed under it, its peers
/// owe the run their own report within <see cref="RunOrchestratorOptions.RemoteFailureGrace"/>, or the
/// run is torn down naming the ones that did not report. A run in which nothing has failed has no clock.
/// Bounds a child's timing but is not in <see cref="ChildExitTimingCollection"/>: serialising it costs more than the exposure, and a
/// timing failure here is a finding, not noise.
/// </summary>
public class RemoteFailureGraceTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    private static Task<TestNode> ConnectNode(
        CoordinatorTestHost host, string jobPath, string fragmentName, params EdgeBinding[] edges) =>
        TestNode.StartAsync(host, fragmentName, jobPath, edges);

    private static Task<CoordinatorTestHost> StartHost(TimeSpan grace) =>
        CoordinatorTestHost.StartAsync(
            o => o.Groups["test"] = new GroupAccess { CanSendTo = ["test"] },
            services =>
            {
                services.AddSingleton(new RunOrchestratorOptions { RemoteFailureGrace = grace });
                RecordingInitiator.Decorate(services);
            });

    /// <summary>
    /// The hub offers no public listing of its transfers, and the coordinator's own path to open one is
    /// <see cref="ITransferInitiator"/>: wrapping it keeps the identifier of each transfer a run opens.
    /// </summary>
    private sealed class RecordingInitiator(ITransferInitiator inner) : ITransferInitiator
    {
        public ConcurrentQueue<string> Opened { get; } = new();

        public async Task<string> InitTransferAsync(
            Guid senderClientId, Guid receiverClientId, TimeSpan handshakeTimeout, CancellationToken cancellationToken = default)
        {
            var transferId = await inner.InitTransferAsync(senderClientId, receiverClientId, handshakeTimeout, cancellationToken);
            Opened.Enqueue(transferId);
            return transferId;
        }

        public static void Decorate(IServiceCollection services)
        {
            var original = services.Last(d => d.ServiceType == typeof(ITransferInitiator));
            services.Remove(original);
            services.AddSingleton(sp => new RecordingInitiator(
                (ITransferInitiator)(original.ImplementationFactory?.Invoke(sp)
                    ?? ActivatorUtilities.CreateInstance(sp, original.ImplementationType!))));
            services.AddSingleton<ITransferInitiator>(sp => sp.GetRequiredService<RecordingInitiator>());
        }
    }

    private static RunSpec PairSpec(string runId, TestNode a, TestNode b) => new(
        runId, [a.Fragment, b.Fragment], [new RunEdge("A", "out", "B", "in")]);

    private static async Task WaitLaunched(params TestNode[] nodes)
    {
        var deadline = DateTime.UtcNow + Bound;
        while (!nodes.All(n => n.IsLaunched))
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("the fragments were never launched");
            await Task.Delay(10);
        }
    }

    private static async Task<string> WaitForTheTransfer(CoordinatorTestHost host)
    {
        var opened = host.Host.Services.GetRequiredService<RecordingInitiator>().Opened;
        var deadline = DateTime.UtcNow + Bound;
        while (true)
        {
            if (opened.TryPeek(out var transferId)) return transferId;
            if (DateTime.UtcNow > deadline) throw new TimeoutException("the run never opened its transfer");
            await Task.Delay(20);
        }
    }

    /// <summary>
    /// Returns once the receiver's client holds bytes of the transfer: a fixed delay alone can end the transfer before a producer
    /// slow to start has written anything, and that producer, waiting on its child, never touches the transfer to fail.
    /// </summary>
    private static async Task WaitForData(TestNode receiver, string transferId)
    {
        var deadline = DateTime.UtcNow + Bound;
        while (!receiver.Node.Transfers.Any(t => t.TransferId == transferId && t.BytesTransferred > 0))
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("no data reached the receiver");
            await Task.Delay(20);
        }
    }

    // Throttled on purpose: these tests only need data in flight, and a producer running flat out takes the CPU
    // from every timing-sensitive test running beside them.
    private const string Producer =
        "main:\n  input: generate:100000000\n  output: arrow:-\n  provider-options:\n    generate:\n      rows-per-second: 50000\n";

    /// <summary>
    /// A consumer whose sink never reads (its child blocks opening a FIFO nobody reads): its node reports
    /// nothing, whatever happens to its transfer. The transfer is torn down under the producer, which
    /// fails remotely and reports. Nothing else would end this run; after the grace it is torn down, and
    /// the verdict names the consumer, not the producer that failed because of it.
    /// </summary>
    [Fact]
    public async Task APeerThatStaysSilentAfterAFragmentFailsRemotely_IsNamedAndTornDownAfterTheGrace()
    {
        var grace = TimeSpan.FromSeconds(3);
        var dir = Directory.CreateTempSubdirectory("pnode-grace-");
        try
        {
            var producerJob = Path.Combine(dir.FullName, "producer.yaml");
            File.WriteAllText(producerJob, Producer);
            var fifo = Path.Combine(dir.FullName, "sink.fifo");
            using (var mkfifo = Process.Start("mkfifo", fifo)!) mkfifo.WaitForExit();
            var consumerJob = Path.Combine(dir.FullName, "consumer.yaml");
            File.WriteAllText(consumerJob, $"main:\n  input: arrow:-\n  output: csv:{fifo}\n");

            await using var host = await StartHost(grace);
            var orchestrator = host.Host.Services.GetRequiredService<IRunOrchestrator>();
            await using var a = await ConnectNode(host, producerJob, "A", new EdgeBinding("out", EdgeDirection.Outbound));
            await using var b = await ConnectNode(host, consumerJob, "B", new EdgeBinding("in", EdgeDirection.Inbound));

            var runTask = orchestrator.RunAsync(PairSpec("run-silent-peer", a, b));
            await WaitLaunched(a, b);
            var transferId = await WaitForTheTransfer(host);
            await WaitForData(b, transferId);
            await Task.Delay(1500); // the consumer's sink blocked

            var sw = Stopwatch.StartNew();
            await host.Host.Services.GetRequiredService<ITransferTerminator>().TerminateAsync(transferId);
            var result = await runTask.WaitAsync(Bound);
            sw.Stop();

            Assert.Equal(RunOutcome.Failed, result.Outcome);
            Assert.Equal("B", result.Cause);
            Assert.True(result.CauseIsUnresponsive);
            Assert.Equal(["A"], result.Consequences);
            Assert.Equal(Coordinator.FaultOrigin.Remote, result.Reports["A"].Origin);
            Assert.True(sw.Elapsed >= grace - TimeSpan.FromSeconds(1), $"the run ended after {sw.Elapsed.TotalSeconds:F1}s, before its grace");
            Assert.True(sw.Elapsed < grace + TimeSpan.FromSeconds(25), $"the run took {sw.Elapsed.TotalSeconds:F1}s to end");

            // The silent fragment was told to cancel, not left behind: its child is gone and it reports.
            await b.Completion.WaitAsync(Bound);
            Assert.True(b.ChildHasExited);
        }
        finally
        {
            dir.Delete(recursive: true);
        }
    }

    /// <summary>
    /// Both peers fail remotely and report at once: the run ends as soon as the second report arrives, long
    /// before the grace, and no fragment is called unresponsive.
    /// </summary>
    [Fact]
    public async Task PeersThatReportInsideTheGrace_EndTheRunAtOnce_WithoutBeingNamedUnresponsive()
    {
        var grace = TimeSpan.FromSeconds(30);
        var dir = Directory.CreateTempSubdirectory("pnode-grace-");
        try
        {
            var producerJob = Path.Combine(dir.FullName, "producer.yaml");
            File.WriteAllText(producerJob, Producer);
            var consumerJob = Path.Combine(dir.FullName, "consumer.yaml");
            File.WriteAllText(consumerJob, $"main:\n  input: arrow:-\n  output: csv:{Path.Combine(dir.FullName, "out.csv")}\n");

            await using var host = await StartHost(grace);
            var orchestrator = host.Host.Services.GetRequiredService<IRunOrchestrator>();
            await using var a = await ConnectNode(host, producerJob, "A", new EdgeBinding("out", EdgeDirection.Outbound));
            await using var b = await ConnectNode(host, consumerJob, "B", new EdgeBinding("in", EdgeDirection.Inbound));

            var runTask = orchestrator.RunAsync(PairSpec("run-prompt-peers", a, b));
            await WaitLaunched(a, b);
            var transferId = await WaitForTheTransfer(host);
            await WaitForData(b, transferId);
            await Task.Delay(1500);

            var sw = Stopwatch.StartNew();
            await host.Host.Services.GetRequiredService<ITransferTerminator>().TerminateAsync(transferId);
            var result = await runTask.WaitAsync(Bound);
            sw.Stop();

            Assert.Equal(RunOutcome.Failed, result.Outcome);
            Assert.False(result.CauseIsUnresponsive);
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(15), $"the run took {sw.Elapsed.TotalSeconds:F1}s: it waited on the grace");
        }
        finally
        {
            dir.Delete(recursive: true);
        }
    }

    /// <summary>
    /// A transfer that simply takes longer than the grace is never reported failed for it: nothing has failed,
    /// so nothing is timed.
    /// </summary>
    [Fact]
    public async Task ARunInWhichNoFragmentFails_IsNeverBoundedByTheGrace()
    {
        var grace = TimeSpan.FromMilliseconds(500);
        var dir = Directory.CreateTempSubdirectory("pnode-grace-");
        try
        {
            var producerJob = Path.Combine(dir.FullName, "producer.yaml");
            File.WriteAllText(producerJob,
                "main:\n  input: generate:3000\n  output: arrow:-\n  provider-options:\n    generate:\n      rows-per-second: 1000\n");
            var consumerJob = Path.Combine(dir.FullName, "consumer.yaml");
            File.WriteAllText(consumerJob, $"main:\n  input: arrow:-\n  output: csv:{Path.Combine(dir.FullName, "out.csv")}\n");

            await using var host = await StartHost(grace);
            var orchestrator = host.Host.Services.GetRequiredService<IRunOrchestrator>();
            await using var a = await ConnectNode(host, producerJob, "A", new EdgeBinding("out", EdgeDirection.Outbound));
            await using var b = await ConnectNode(host, consumerJob, "B", new EdgeBinding("in", EdgeDirection.Inbound));

            var sw = Stopwatch.StartNew();
            var result = await orchestrator.RunAsync(PairSpec("run-no-failure", a, b)).WaitAsync(Bound);
            sw.Stop();

            Assert.Equal(RunOutcome.Succeeded, result.Outcome);
            Assert.True(sw.Elapsed > TimeSpan.FromSeconds(2), $"the run took {sw.Elapsed.TotalSeconds:F1}s: it should outlive the grace several times over");
        }
        finally
        {
            dir.Delete(recursive: true);
        }
    }
}
