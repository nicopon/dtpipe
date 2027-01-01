using System.Threading.Channels;
using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Abstractions.Dag;
using Microsoft.Extensions.Logging;

namespace DtPipe.Core.Pipelines.Dag;

/// <summary>
/// Executes a DAG of pipeline branches by spawning concurrent Tasks for each branch
/// and wiring their memory channels for zero-copy data flow.
///
/// Fan-out branches (declared via <c>--from &lt;alias&gt;</c>) are supported through a Broadcast
/// Multiplexer: if N branches consume the same upstream alias, the orchestrator creates N
/// distinct sub-channels and a background <c>BroadcastTask</c> that reads the source channel
/// once and clones each message into all N sub-channels. This is analogous to Unix <c>tee</c>.
///
/// Stream-transformer branches (<c>--sql</c> / <c>--merge</c>) read from Arrow channels directly
/// via their <see cref="IStreamTransformerFactory"/>. The orchestrator does NOT inject <c>-i</c>
/// for these branches; instead it registers their upstream channels as Arrow channels.
/// </summary>
public class DagOrchestrator : IDagOrchestrator
{
    private readonly ILogger<DagOrchestrator> _logger;
    private readonly IMemoryChannelRegistry _channelRegistry;
    private static readonly Schema _emptySchema = new Schema(System.Array.Empty<Field>(), null);

    // Constants for DAG execution
    private const int DefaultArrowChannelCapacity = 3;

    public Action<DagLogEvent>? OnLogEvent { get; set; }

    public DagOrchestrator(
        ILogger<DagOrchestrator> logger,
        IMemoryChannelRegistry channelRegistry)
    {
        _logger = logger;
        _channelRegistry = channelRegistry;
    }

    /// <summary>A task of the run: its name in the logs, the aliases it reads and its exit code.</summary>
    private sealed record RunTask(string Id, IReadOnlyList<string> Reads, Task<int> ExitCode);

    public async Task<int> ExecuteAsync(JobDagDefinition dag, Func<BranchDefinition, BranchChannelContext, CancellationToken, Task<int>> branchExecutor, CancellationToken cancellationToken = default)
    {
        if (dag.Branches.Count == 0)
        {
            _logger.LogWarning("Cannot execute an empty DAG.");
            return 1;
        }

        // A run starts on an empty registry. Clearing it is safe only because a process runs one run at a
        // time (JobExecutor): a second run beside this one would clear its channels and trade its rows.
        _channelRegistry.Clear();

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var fanOuts = FanOutsOf(dag);
        // Every task the run started, waited for at the exit whatever the verdict.
        var started = new List<Task>();

        _logger.LogInformation("Orchestrating DAG execution with {BranchCount} branches.", dag.Branches.Count);

        try
        {
            RegisterChannels(dag, fanOuts);

            var tasks = new List<RunTask>();
            // What stops the branch behind each channel.
            var producers = new Dictionary<string, CancellationTokenSource>(StringComparer.OrdinalIgnoreCase);
            var unread = fanOuts.ToDictionary(fanOut => fanOut.Key, fanOut => new Queue<string>(fanOut.Value), StringComparer.OrdinalIgnoreCase);

            foreach (var branch in dag.Branches)
            {
                var stop = CancellationTokenSource.CreateLinkedTokenSource(linkedCts.Token);
                if (WritesToAChannel(branch)) producers.TryAdd(branch.Alias, stop);

                var task = StartBranchAsync(branch, unread, branchExecutor, stop.Token);
                tasks.Add(new RunTask($"branch:{branch.Alias}", InputsOf(branch), task));
                started.Add(task);
            }

            foreach (var (alias, channels) in fanOuts)
            {
                var broadcast = StartArrowBroadcastAsync(alias, channels, linkedCts.Token);
                // Canceled with the run, while the multiplexer may still be reading.
                var exitCode = broadcast.ContinueWith(t => t.IsFaulted ? throw t.Exception! : 0, linkedCts.Token);
                tasks.Add(new RunTask($"broadcast:{alias}", [alias], exitCode));
                started.Add(broadcast);
                started.Add(exitCode);
            }

            _logger.LogInformation("All tasks started, waiting for completion...");
            return await VerdictAsync(tasks, producers, ReadersOf(dag), linkedCts);
        }
        catch (OperationCanceledException)
        {
            _logger.LogWarning("DAG execution was canceled.");
            OnLogEvent?.Invoke(new DagLogEvent(DagLogSeverity.Warning, "DAG execution was canceled."));
            return 1;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unexpected error during DAG orchestration.");
            OnLogEvent?.Invoke(new DagLogEvent(DagLogSeverity.Error, $"Unexpected error during DAG orchestration: {ex.Message}"));
            return 1;
        }
        finally
        {
            // A verdict reached while a branch still runs would let the next run clear the registry under that
            // branch, which completes its channel by alias: it returns only once every task has ended.
            if (started.Exists(t => !t.IsCompleted))
                await linkedCts.CancelAsync();
            await WaitForEndAsync(started);
        }
    }

    /// <summary>
    /// Waits for every task to end, however it ends. The verdict is already given, so a task that fails or is
    /// canceled now does not change it; its exception is observed here instead of surfacing at finalization.
    /// </summary>
    private async Task WaitForEndAsync(IReadOnlyList<Task> started)
    {
        foreach (var task in started)
        {
            try
            {
                await task;
            }
            catch (OperationCanceledException)
            {
                // Cancellation is how the verdict stops the remaining tasks.
            }
            catch (Exception ex)
            {
                _logger.LogDebug(ex, "A task ended with an error after the DAG gave its verdict.");
            }
        }
    }

    private static bool WritesToAChannel(BranchDefinition branch) => string.IsNullOrEmpty(branch.Output);

    private static List<string> InputsOf(BranchDefinition branch) => [.. branch.StreamingAliases, .. branch.RefAliases];

    /// <summary>How many times the branches read each alias.</summary>
    private static Dictionary<string, int> ReadersOf(JobDagDefinition dag)
        => dag.Branches.SelectMany(InputsOf).CountBy(alias => alias, StringComparer.OrdinalIgnoreCase).ToDictionary(StringComparer.OrdinalIgnoreCase);

    /// <summary>The aliases several branches read, with the channel each of these branches gets.</summary>
    private static Dictionary<string, List<string>> FanOutsOf(JobDagDefinition dag)
        => dag.Branches
            .SelectMany(branch => InputsOf(branch).Distinct(StringComparer.OrdinalIgnoreCase))
            .CountBy(alias => alias, StringComparer.OrdinalIgnoreCase)
            .Where(readers => readers.Value > 1)
            .ToDictionary(
                readers => readers.Key,
                readers => Enumerable.Range(0, readers.Value).Select(i => $"{readers.Key}{IChannelNaming.FanPrefix}{i}").ToList(),
                StringComparer.OrdinalIgnoreCase);

    private void RegisterChannels(JobDagDefinition dag, Dictionary<string, List<string>> fanOuts)
    {
        foreach (var branch in dag.Branches.Where(WritesToAChannel))
            _channelRegistry.RegisterArrowChannel(branch.Alias, Channel.CreateBounded<RecordBatch>(
                new BoundedChannelOptions(DefaultArrowChannelCapacity) { FullMode = BoundedChannelFullMode.Wait }), _emptySchema);

        foreach (var channel in fanOuts.Values.SelectMany(channels => channels))
            _channelRegistry.RegisterArrowChannel(channel, Channel.CreateBounded<RecordBatch>(
                new BoundedChannelOptions(DefaultArrowChannelCapacity) { SingleWriter = true, SingleReader = true, FullMode = BoundedChannelFullMode.Wait }), _emptySchema);
    }

    /// <summary>
    /// Starts a branch on the channels it reads. A stream-transformer branch keeps the aliases of its job and finds each
    /// channel through the alias map; a fan-out consumer receives its channel through its typed endpoint.
    /// </summary>
    private Task<int> StartBranchAsync(
        BranchDefinition branch,
        Dictionary<string, Queue<string>> unread,
        Func<BranchDefinition, BranchChannelContext, CancellationToken, Task<int>> branchExecutor,
        CancellationToken ct)
    {
        string ChannelOf(string alias) => unread.TryGetValue(alias, out var channels) ? channels.Dequeue() : alias;
        var streams = branch.StreamingAliases.Select(ChannelOf).ToArray();
        var references = branch.RefAliases.Select(ChannelOf).ToArray();

        var aliasMap = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (alias, channel) in InputsOf(branch).Zip([.. streams, .. references]))
            if (!string.Equals(alias, channel, StringComparison.OrdinalIgnoreCase))
                aliasMap[alias] = channel;

        return ExecuteBranchAsync(branch with { RefAliases = references }, streams.FirstOrDefault(), branchExecutor, ct, new BranchChannelContext { AliasMap = aliasMap });
    }

    /// <summary>
    /// Waits for the tasks one by one, up to the first that fails, whose code is the run's. A branch whose channel has lost
    /// its last reader is stopped: nobody waits for its rows.
    /// </summary>
    private async Task<int> VerdictAsync(List<RunTask> tasks, Dictionary<string, CancellationTokenSource> producers, Dictionary<string, int> readers, CancellationTokenSource run)
    {
        while (tasks.Count > 0)
        {
            var ended = await Task.WhenAny(tasks.Select(task => task.ExitCode));
            var finished = tasks.Find(task => task.ExitCode == ended)!;
            tasks.Remove(finished);

            if (ended.IsFaulted)
            {
                // Preserve the full causal chain in logs instead of only the outermost message.
                var fault = ended.Exception!;
                _logger.LogError(fault, "A task failed. Cancelling the entire DAG.\n{Chain}",
                    Infrastructure.Diagnostics.ExceptionChainFlattener.Format(fault));
                OnLogEvent?.Invoke(new DagLogEvent(DagLogSeverity.Error, fault.GetBaseException().Message));
                await run.CancelAsync();
                return 1;
            }

            if (ended.IsCanceled)
                continue;

            var exitCode = await ended;
            if (exitCode != 0)
            {
                _logger.LogError("Task {Id} returned exit code {ExitCode}. Cancelling DAG.", finished.Id, exitCode);
                await run.CancelAsync();
                return exitCode;
            }

            _logger.LogDebug("Task {Id} finished. Updating dependencies...", finished.Id);
            foreach (var alias in finished.Reads)
            {
                if (--readers[alias] > 0) continue;
                _logger.LogInformation("Alias '{Alias}' has no more consumers. Triggering producer termination check.", alias);
                if (!producers.TryGetValue(alias, out var stop)) continue;
                _logger.LogInformation("Producer {Id} is now orphaned. Cancelling.", $"branch:{alias}");
                await stop.CancelAsync();
            }
        }

        // Cancellation that raced with branch completion must not be reported as success:
        // if every branch was orphaned by a global cancel, the run did not complete cleanly.
        if (run.IsCancellationRequested)
        {
            _logger.LogWarning("DAG canceled during branch completion; returning 1.");
            return 1;
        }

        _logger.LogInformation("DAG execution completed successfully.");
        return 0;
    }

    private async Task<int> ExecuteBranchAsync(
        BranchDefinition branch,
        string? resolvedFromAlias,
        Func<BranchDefinition, BranchChannelContext, CancellationToken, Task<int>> branchExecutor,
        CancellationToken ct,
        BranchChannelContext ctx)
    {
        await Task.Yield();

        _logger.LogInformation("Starting branch '{Alias}' [HasStreamTransformer={HasST}, From={From}]",
            branch.Alias, branch.HasStreamTransformer, branch.StreamingAliases.FirstOrDefault() ?? "(none)");

        try
        {
            // Typed channel endpoints instead of a routing plan the CLI re-interprets.
            var readsAChannel = !branch.HasStreamTransformer && string.IsNullOrEmpty(branch.Input) && !string.IsNullOrEmpty(resolvedFromAlias);
            var enrichedCtx = ctx with
            {
                InputEndpoint = readsAChannel ? new InternalChannelEndpoint(resolvedFromAlias!, InternalChannelKind.Arrow) : null,
                OutputEndpoint = WritesToAChannel(branch) ? new InternalChannelEndpoint(branch.Alias, InternalChannelKind.Arrow) : null,
                SuppressStats = WritesToAChannel(branch)
            };

            try
            {
                int exitCode = await branchExecutor(branch, enrichedCtx, ct);

                if (exitCode != 0)
                {
                    _logger.LogError("Branch '{Alias}' failed with exit code {ExitCode}.", branch.Alias, exitCode);
                    OnLogEvent?.Invoke(new DagLogEvent(DagLogSeverity.Error, $"Branch '{branch.Alias}' failed with exit code {exitCode}.", branch.Alias));
                    return exitCode;
                }

                _channelRegistry.GetArrowChannel(branch.Alias)?.Channel.Writer.TryComplete();

                _logger.LogInformation("Branch '{Alias}' completed.", branch.Alias);
                return 0;
            }
            // Only a cancellation this orchestrator issued is swallowed: ct is the branch's own token, cancelled
            // by the orphaned-producer logic or by the run ending.
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                _channelRegistry.GetArrowChannel(branch.Alias)?.Channel.Writer.TryComplete();
                _logger.LogInformation("Branch '{Alias}' terminated due to cancellation (orphaned producer).", branch.Alias);
                return 0;
            }
            // Any other cancellation (a timeout inside an adapter) is a fault. It becomes an ordinary exception
            // because a task that ends in an OperationCanceledException reads as cancelled, not faulted, and the
            // monitor loop skips a cancelled task.
            catch (OperationCanceledException ex)
            {
                throw new InvalidOperationException($"Branch '{branch.Alias}' was cancelled without the run asking for it: {ex.Message}", ex);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Branch '{Alias}' encountered a fatal error.", branch.Alias);
            _channelRegistry.GetArrowChannel(branch.Alias)?.Channel.Writer.TryComplete(ex);
            throw;
        }
    }

    private Task StartArrowBroadcastAsync(string sourceAlias, IReadOnlyList<string> subAliases, CancellationToken ct)
    {
        var source = (_channelRegistry.GetArrowChannel(sourceAlias)
            ?? throw new InvalidOperationException($"Arrow Broadcast: source channel '{sourceAlias}' not found in registry.")).Channel.Reader;
        var targets = subAliases
            .Select(s => (_channelRegistry.GetArrowChannel(s)?.Channel ?? throw new InvalidOperationException($"Arrow Broadcast: sub channel '{s}' not found.")).Writer)
            .ToList();
        _logger.LogInformation("Starting broadcast multiplexer for '{SourceAlias}' → [{Subs}]",
            sourceAlias, string.Join(", ", subAliases));
        return BroadcastAsync(source, targets, sourceAlias, _logger, ct);
    }

    /// <summary>
    /// Reads each upstream batch once and hands every consumer its own independently-disposable
    /// view via <see cref="ArrowOwnership.RetainAll"/> (a reference-count bump, not a deep copy),
    /// then disposes the broadcaster's own reference. Each consumer disposes the batch it receives
    /// (.claude/rules/engine-invariants.md › "RecordBatch ownership").
    /// </summary>
    private static Task BroadcastAsync(
        ChannelReader<RecordBatch> source,
        IReadOnlyList<ChannelWriter<RecordBatch>> targets,
        string sourceAlias,
        ILogger logger,
        CancellationToken ct)
        => Task.Run(async () =>
        {
            try
            {
                await foreach (var item in source.ReadAllAsync(ct))
                {
                    foreach (var t in targets)
                        await t.WriteAsync(ArrowOwnership.RetainAll(item), ct);
                    item.Dispose();
                }
            }
            finally
            {
                foreach (var t in targets) t.TryComplete();
                logger.LogInformation("Broadcast multiplexer for '{Alias}' completed.", sourceAlias);
            }
        }, ct);
}
