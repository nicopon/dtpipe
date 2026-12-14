using System.Threading.Channels;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Cli.Infrastructure;
using DtPipe.Core.Options;
using DtPipe.Core.Security;
using DtPipe.Core.Validation;
using Microsoft.Extensions.Logging;
using Apache.Arrow;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Pipelines;
using DtPipe.Configuration;
using Apache.Arrow.Types;
using DtPipe.Services;

namespace DtPipe.Engine;

/// <summary>
/// Carries the per-run state of one export execution through its phases:
/// Preflight → Schema → Execution → Hooks/Cursor/Metrics. Phases are partial methods
/// spread across ExportRunState.*.cs so each concern stays a readable unit.
/// </summary>
internal sealed partial class ExportRunState
{
    private readonly ExportRunServices _svc;
    internal readonly PipelineOptions Options;
    internal readonly string ProviderName;
    internal readonly string OutputPath;
    internal readonly List<IDataTransformer> Pipeline;
    internal readonly IStreamReaderFactory ReaderFactory;
    internal readonly IDataWriterFactory WriterFactory;
    internal readonly OptionsRegistry Registry;
    internal readonly string? Alias;
    internal readonly System.Collections.Concurrent.ConcurrentQueue<DtPipe.Feedback.BranchSummary>? ResultsCollector;
    internal readonly bool SilenceInternal;
    internal readonly bool OutputIsStdio;

    // Shared phase outputs
    internal IStreamReader Reader = null!;
    internal IDataWriter Writer = null!;
    internal IDataWriter EffectiveWriter = null!;
    private ISampleModeSink? SampleSink;
    internal DtPipe.Core.Cursor.ICursorTracker? CursorTracker;
    internal IReadOnlyList<PipeColumnInfo> CurrentSchema = System.Array.Empty<PipeColumnInfo>();
    internal Dictionary<IDataTransformer, (IReadOnlyList<PipeColumnInfo> In, IReadOnlyList<PipeColumnInfo> Out)> TransformerSchemas = new();
    internal List<PipelineSegment> Segments = new();
    internal IExportProgress Progress = null!;
    internal DtPipe.Core.Options.IHookAware? WriterHooks;
    internal CancellationTokenSource LinkedCts = null!;

    // ── Sample mode ────────────────────────────────────────────────────────
    // A sample run is the real run on N rows with the writer neutralised, so the state it
    // needs lives here alongside everything else rather than in a parallel object.
    internal DtPipe.DryRun.SampleTapRecorder? SampleTap;
    internal DtPipe.DryRun.SampleRun? SampleResult;
    internal DtPipe.Core.Models.TargetSchemaInfo? InspectedTarget;
    internal string? TargetInspectionError;

    /// <summary>The content-addressed key this run materialises under, when --checkpoint is set.</summary>
    internal string? CheckpointKey;

    /// <summary>Where this run wrote its contract, when --contract-save is set and a stream completed.</summary>
    internal string? ContractPath;

    /// <summary>How far this sample run could guarantee it would not write. Reported, never assumed.</summary>
    internal DtPipe.Sessions.SampleSafetyVerdict? SafetyVerdict;
    // The source's SQL as the refusal resolved it, so the verdict recorded after the open judges the same text.
    private IReadOnlyList<string?>? _sampleSql;

    /// <summary>True when this run reports rather than writes.</summary>
    internal bool IsSampleMode => Options.DryRunCount > 0;

    /// <summary>
    /// Whether a sample run swaps this branch's writer for a sink. The neutralisation aims at
    /// writers that leave the process: a channel to another branch (a capability, never a
    /// provider name) carries rows inside it, and starving it would hand the branch that reads it
    /// an empty stream where the real run hands it the rows.
    /// </summary>
    internal bool NeutralisesWriter => IsSampleMode && WriterFactory.CapabilityKind is null;

    /// <summary>
    /// Rows the reader is allowed to produce. A sample never reads more than it shows, which
    /// is what keeps it cheap against a large source; an explicit --limit still wins if tighter.
    /// The bound belongs to a source: a reader fed by another branch, a processor or a stored
    /// checkpoint reads what was already bounded where it came from, and bounding it again would
    /// cut a one-to-many expansion short.
    /// </summary>
    internal int EffectiveLimit => IsSampleMode && ReaderFactory.IsSource
        ? (Options.Limit > 0 ? Math.Min(Options.Limit, Options.DryRunCount) : Options.DryRunCount)
        : Options.Limit;

    internal ExportRunState(
        ExportRunServices svc,
        PipelineOptions options,
        string providerName,
        string outputPath,
        List<IDataTransformer> pipeline,
        IStreamReaderFactory readerFactory,
        IDataWriterFactory writerFactory,
        OptionsRegistry registry,
        string? alias,
        System.Collections.Concurrent.ConcurrentQueue<DtPipe.Feedback.BranchSummary>? resultsCollector,
        bool silenceInternal,
        bool outputIsStdio)
    {
        _svc = svc;
        Options = options;
        ProviderName = providerName;
        OutputPath = outputPath;
        Pipeline = pipeline;
        ReaderFactory = readerFactory;
        WriterFactory = writerFactory;
        Registry = registry;
        Alias = alias;
        ResultsCollector = resultsCollector;
        SilenceInternal = silenceInternal;
        OutputIsStdio = outputIsStdio;
    }

    private ILogger Logger => _svc.Logger;
    private IExportObserver Observer => _svc.Observer;

    internal async Task RunAsync(CancellationToken ct)
    {
        // ── Preflight ──────────────────────────────────────────────────────
        Logger.LogDebug("[Preflight] starting export from {Provider} branch {Alias}", ProviderName, Alias ?? "(main)");
        await LoadPersistedSchemaAsync(ct);

        var canPushLimit = ReaderFactory.IsSource && EffectiveLimit > 0 && Options.SamplingRate >= 1.0;
        var activePushdown = canPushLimit
            ? new ActiveScanPushdown { Pushdown = new ScanPushdown(EffectiveLimit) }
            : new ActiveScanPushdown();
        Registry.Register(activePushdown);

        Reader = ReaderFactory.Create(Registry);
        ClampBatchSize(Reader, canPushLimit, EffectiveLimit);
        if (activePushdown.Applied)
            Logger.LogDebug("[Pushdown] applied SQL limit pushdown ({Limit} rows, wrapped={Wrapped})", EffectiveLimit, activePushdown.WasWrappedQuery);

        Exception? fault = null;
        try
        {
            // Opening a reader plays what the source runs on its own (--duck-init), so the verdict
            // on the SQL the options carry is given before it: a refusal after the open would
            // report a statement the source had already executed.
            if (IsSampleMode) await RefuseSourceThatCouldMutateAsync(ct);

            try
            {
                await Reader.OpenAsync(ct);
            }
            catch (Exception ex) when (activePushdown is { Applied: true, WasWrappedQuery: true }
                && ex is not OperationCanceledException
                && ex is not TimeoutException
                && ex.InnerException is not TimeoutException)
            {
                Logger.LogDebug(ex, "[Pushdown] wrapped query failed at open; falling back to client-side limit");
                try { await Reader.DisposeAsync(); } catch { }
                Reader = null!;

                Registry.Register(new ActiveScanPushdown());
                Reader = ReaderFactory.Create(Registry);
                ClampBatchSize(Reader, canPushLimit, EffectiveLimit);

                try
                {
                    await Reader.OpenAsync(ct);
                }
                catch (Exception retryEx) when (AutoBuiltQueryHint(retryEx) is { } hint)
                {
                    throw new InvalidOperationException(hint, retryEx);
                }
            }
            catch (Exception ex) when (AutoBuiltQueryHint(ex) is { } hint)
            {
                throw new InvalidOperationException(hint, ex);
            }

            await RunCoreAsync(ct);
        }
        catch (Exception ex)
        {
            fault = ex;
            throw;
        }
        finally
        {
            // Parquet footers and DB writers flush on dispose — never skip it.
            await DisposeEndsAsync(fault);
        }
    }

    private static void ClampBatchSize(IStreamReader reader, bool canPushLimit, int effectiveLimit)
    {
        if (canPushLimit && reader is IBatchSizeConfigurable configurable && configurable.BatchSize > effectiveLimit)
            configurable.BatchSize = effectiveLimit;
    }

    /// <summary>
    /// Disposes the reader, then the writer, each one whatever the other does. The run's own fault is the one
    /// reported, a cancellation included (exit 130): a dispose error that follows it is logged, never put in
    /// its place. With no fault in flight a dispose error is the run's, since a writer whose finalisation
    /// fails must not end in success: the writer's leads and the reader's is logged when both throw.
    /// </summary>
    private async Task DisposeEndsAsync(Exception? fault)
    {
        Exception? readerFault = null;
        Exception? writerFault = null;
        try { if (Reader is not null) await Reader.DisposeAsync(); }
        catch (Exception ex) { readerFault = ex; }
        try { if (Writer is not null) await Writer.DisposeAsync(); }
        catch (Exception ex) { writerFault = ex; }

        var leading = fault is null ? writerFault ?? readerFault : null;
        if (readerFault is not null && !ReferenceEquals(readerFault, leading))
            Logger.LogError(readerFault, "Reader dispose failed");
        if (writerFault is not null && !ReferenceEquals(writerFault, leading))
            Logger.LogError(writerFault, "Writer dispose failed");

        if (leading is not null)
            ExceptionDispatchInfo.Capture(leading).Throw();
    }

    /// <summary>
    /// The message to raise when opening the source failed and its query came from
    /// <c>--table</c>, or <c>null</c> when the user wrote the query themselves and the driver's
    /// own message is already about what they typed.
    /// </summary>
    private string? AutoBuiltQueryHint(Exception ex)
    {
        if (ex is OperationCanceledException) return null;
        if (!Registry.TryGet<AutoBuiltSourceQuery>(out var auto)) return null;

        return $"Reading --table \"{auto.Table}\" failed: {ex.Message.TrimEnd()}" + Environment.NewLine +
               $"dtpipe ran the query it built from that flag: {auto.Query}" + Environment.NewLine +
               "Pass --query to write the statement yourself, or check the name and its schema.";
    }

    private async Task RunCoreAsync(CancellationToken ct)
    {
        var columns = Reader.Columns;
        if (columns is null || columns.Count == 0)
        {
            if (!SilenceInternal) Observer.LogWarning("No columns returned by query.");
            return;
        }

        CurrentSchema = columns;
        SavePersistedSchema();

        if (!SilenceInternal && Reader is IColumnTypeInferenceCapable autoCapable
            && autoCapable.AutoAppliedTypes?.Count > 0)
            Observer.ShowColumnTypeInferenceSuggestion(autoCapable.AutoAppliedTypes, autoCapable.MaxSample, applied: true);

        // ── Schema ─────────────────────────────────────────────────────────
        Logger.LogDebug("[Schema] initializing transformers and segmenting pipeline");
        await InitializeTransformersAsync(ct);
        Segments = PipelineSegmenter.GetSegments(Pipeline);
        FillSegmentSchemas();
        await InferAdvisoryAsync(ct);

        // ── Execution ──────────────────────────────────────────────────────
        // Sample mode is not a branch here. It is the same execution with the writer
        // neutralised and the reader bounded — which is the whole point: a preview that took
        // a different path could disagree with the run it previews.
        Logger.LogDebug("[Execution] target '{Writer}', {Columns} columns", WriterFactory.ComponentName, CurrentSchema.Count);
        await PrepareWriterAsync(ct);
        await ExecutePipelineAsync(ct);

        if (IsSampleMode) await RenderSampleReportAsync(ct);
    }
}
