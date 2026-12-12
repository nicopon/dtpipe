using System.Threading.Channels;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Microsoft.Extensions.Logging;
using Apache.Arrow;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Pipelines;
using DtPipe.Services;

namespace DtPipe.Engine;

// ── Execution phase: writer preparation (cursor decorators, schema validation,
//    pre-hook, progress) and the segmented pipeline execution with hooks/metrics. ──
internal sealed partial class ExportRunState
{
    internal async Task PrepareWriterAsync(CancellationToken ct)
    {
        // What the run took from outside its text: its parameters, and the value each cursor token read and where from. The reader
        // is open, so a command line's tokens are resolved too; the first branch here shows them, once.
        foreach (var input in DtPipe.Cli.Expressions.RunInputs.Take())
            if (!SilenceInternal) Observer.LogMessage($"   {input}", MessageTone.Detail);

        var exportableSchema = CurrentSchema ?? throw new InvalidOperationException("Exportable schema is null.");
        // Constructing a writer does not touch its target — DryRunSafeWriterTests holds that
        // invariant for the catalogue — so a sample run can build the real writer and inspect it.
        Writer = WriterFactory.Create(Registry);

        // Read before the sample branch: two schema flags that cancel each other is a fact about
        // the line, not about the writer, and a sample run never reaches ValidateAndMigrateAsync.
        var writerSchemaSettings = Registry.Get(WriterFactory.OptionsType) as ISchemaValidationAware;

        // Before the paths part: a sample refuses where the run refuses, and neither has touched the target yet.
        RefuseColumnsTheWriterCannotWrite(exportableSchema);
        await RefuseWhatTheTargetCannotTakeAsync(exportableSchema, ct);

        if (IsSampleMode)
        {
            SchemaValidationService.RejectContradictorySettings(writerSchemaSettings);
            ReportSampleEnforcement();
            if (NeutralisesWriter)
            {
                await PrepareSampleWriterAsync(exportableSchema, ct);
                return;
            }
        }

        // Cursor tracking: wrap the writer if --cursor is specified. A sample advances no
        // watermark, including when its writer is the channel to the next branch.
        CursorTracker = null;
        EffectiveWriter = Writer;
        if (!IsSampleMode && !string.IsNullOrEmpty(Options.Cursor) && !string.IsNullOrEmpty(Options.State))
        {
            if (Writer is IColumnarDataWriter columnar)
            {
                var colDecorator = new DtPipe.Core.Cursor.CursorTrackingColumnarDecorator(columnar, Options.Cursor);
                CursorTracker = colDecorator;
                EffectiveWriter = colDecorator;
            }
            else
            {
                var rowDecorator = new DtPipe.Core.Cursor.CursorTrackingRowDecorator(Writer, Options.Cursor);
                CursorTracker = rowDecorator;
                EffectiveWriter = rowDecorator;
            }
        }

        // Read hook settings from writer options
        WriterHooks = Registry.Get(WriterFactory.OptionsType) as IHookAware;

        // Schema Validation
        var targetReport = await _svc.SchemaValidator.ValidateAndMigrateAsync(Writer, exportableSchema, writerSchemaSettings, ct);
        EffectiveWriter = TargetDecimalGuard.Wrap(EffectiveWriter, targetReport, exportableSchema);

        // Execute Pre-Hook (from writer options)
        await _svc.Hooks.ExecuteAsync(Writer, "Pre-Hook", WriterHooks?.PreExec, ct);

        await EffectiveWriter.InitializeAsync(exportableSchema, ct);

        if (IsSampleMode) BeginSampleCapture();

        Progress = CreateProgress();

        LinkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct);

        PropagateSegmentArrowSchemas();
    }

    /// <summary>
    /// Asks the writer which columns its format cannot carry, on the Arrow schema it is about to receive,
    /// and refuses them all at once with the step that would bring each one to a type it accepts. The
    /// question reads the schema only, so a sample asks it as the run does without opening the target.
    /// </summary>
    private void RefuseColumnsTheWriterCannotWrite(IReadOnlyList<PipeColumnInfo> exportableSchema)
    {
        if (Writer is not IColumnTypeGate gate) return;
        var refusals = gate.RefuseColumns(WriterArrowSchema(exportableSchema));
        if (refusals.Count > 0)
            throw ColumnTypeAdvice.Refuse(WriterFactory.ComponentName, refusals);
    }

    /// <summary>
    /// Asks the writer what its target, as it stands, refuses of the Arrow schema it is about to receive, and refuses it
    /// all at once. Asked once, after the gate and before the paths part, so a sample, which never initialises a writer
    /// that leaves the process, refuses what the run refuses; the writer's judgment reads its target and changes nothing.
    /// </summary>
    private async Task RefuseWhatTheTargetCannotTakeAsync(IReadOnlyList<PipeColumnInfo> exportableSchema, CancellationToken ct)
    {
        if (Writer is not ITargetGate gate) return;
        var refusals = await gate.RefuseAgainstTargetAsync(WriterArrowSchema(exportableSchema), ct);
        if (refusals.Count > 0)
            throw ColumnTypeAdvice.RefuseAgainstTarget(WriterFactory.ComponentName, refusals);
    }

    /// <summary>
    /// The Arrow schema the writer receives: the exportable columns, with the zone, decimal width and
    /// extension the reader's own schema carries wherever a transformer left the column's type alone.
    /// </summary>
    private Schema WriterArrowSchema(IReadOnlyList<PipeColumnInfo> exportableSchema)
    {
        Schema? readerArrowSchema = (Reader as IStreamTransformer)?.Schema ?? (Reader as IColumnarStreamReader)?.Schema;
        return readerArrowSchema != null
            ? ArrowSchemaFactory.CreateEnriched(exportableSchema, readerArrowSchema)
            : ArrowSchemaFactory.Create(exportableSchema);
    }

    /// <summary>
    /// Writer preparation for a sample run. Same reader, same transformers, same segmentation —
    /// only the writer boundary differs, and three side effects the ordinary path performs are
    /// deliberately absent:
    ///
    /// <list type="bullet">
    /// <item><b>No schema migration.</b> ValidateAndMigrateAsync can CREATE or ALTER the target
    /// table. The target is inspected instead, which is what feeds the compatibility report.</item>
    /// <item><b>No hooks.</b> Every hook is SQL run on the target connection
    /// (HookExecutor → writer.ExecuteCommandAsync), so a pre-hook is typically
    /// "TRUNCATE TABLE target". None of the four runs here — including on-error, which has no
    /// exception: a rule with an exception is not a rule that can be tested.</item>
    /// <item><b>No cursor decorator.</b> Nothing is written, so there is no watermark to advance.</item>
    /// </list>
    ///
    /// InitializeAsync is called on the SINK, never on the real writer: for a file writer that
    /// call is what creates the file. A writer that does not leave the process (the channel to
    /// another branch) is not replaced: it takes the ordinary path, minus the cursor.
    /// </summary>
    private async Task PrepareSampleWriterAsync(IReadOnlyList<PipeColumnInfo> exportableSchema, CancellationToken ct)
    {
        CursorTracker = null;
        var sink = SampleModeSink.Wrap(Writer);
        SampleSink = sink as ISampleModeSink;
        EffectiveWriter = sink;

        // The real run reads a target only where the writer says it needs to (ValidateAndMigrateAsync): a sample that read more would
        // judge a target the real run never looks at, and a sink would give another verdict once it had served.
        if (Writer is ISchemaInspector { RequiresTargetInspection: false })
        {
            InspectedTarget = new DtPipe.Core.Models.TargetSchemaInfo([], false, null, null, null);
        }
        else if (Writer is ISchemaInspector inspector)
        {
            try
            {
                InspectedTarget = await inspector.InspectTargetAsync(ct);
            }
            catch (Exception ex)
            {
                // Inspection is advisory: an unreachable target must not fail the preview.
                TargetInspectionError = ex.Message;
                Logger.LogDebug(ex, "[Sample] target inspection failed");
            }
        }

        // The run refuses a value its target would round, so a sample of it does too.
        if (InspectedTarget is { } inspected)
            EffectiveWriter = TargetDecimalGuard.Wrap(EffectiveWriter, DtPipe.Core.Validation.SchemaCompatibilityAnalyzer.Analyze(exportableSchema, inspected, (Writer as IHasSqlDialect)?.Dialect), exportableSchema);

        await EffectiveWriter.InitializeAsync(exportableSchema, ct);

        BeginSampleCapture();

        Progress = CreateProgress();
        LinkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct);

        PropagateSegmentArrowSchemas();
    }

    /// <summary>
    /// Starts the capture every branch of a sample run keeps, whatever its writer. The ceiling
    /// guards memory; --dry-run N bounds the source through EffectiveLimit.
    /// </summary>
    private void BeginSampleCapture()
    {
        SampleTap = new DtPipe.DryRun.SampleTapRecorder();
        DeclareSampleStages();
    }

    /// <summary>
    /// Refuses a sample run whose SOURCE could mutate, before the reader opens.
    ///
    /// Neutralising the writer says nothing about the reader: DELETE … RETURNING streams rows
    /// while the server destroys them, --limit bounds what the client reads, never what was
    /// already deleted, and the reader's own init script runs when it opens. The verdict reads
    /// the SQL the options carry and needs no schema, so it waits for nothing the open produces.
    ///
    /// A value is judged by what it designates: an <c>@file</c>, <c>${{NAME}}</c> or <c>keyring://</c>
    /// reference is resolved through the resolver the reader and the processor use at their open, so
    /// the text classified is the text that would run. A reference names nothing a verb scan can read.
    /// </summary>
    private async Task RefuseSourceThatCouldMutateAsync(CancellationToken ct)
    {
        var resolved = new List<string?>();
        foreach (var value in SampleSqlValues())
            resolved.Add(_svc.Resolver is { } resolver ? await resolver.ResolveAsync(value, ct) : value);
        _sampleSql = resolved;

        SafetyVerdict = EvaluateSampleSafety(dialect: null);

        if (!SafetyVerdict.Allowed)
            throw new InvalidOperationException(
                "Sample mode refuses this pipeline: its source could modify data, and neutralising the writer " +
                "does not prevent that. " + string.Join(" ", SafetyVerdict.Violations));
    }

    /// <summary>
    /// Records which guarantee this sample run had. The dialect that answers it is the writer's,
    /// else the reader's, and the writer is built only after the open; the verdict on the SQL does
    /// not depend on it, so the refusal never waited for it.
    /// </summary>
    private void ReportSampleEnforcement()
    {
        var dialect = (Writer as IHasSqlDialect)?.Dialect ?? (Reader as IHasSqlDialect)?.Dialect;

        SafetyVerdict = EvaluateSampleSafety(dialect);

        // Logged, not executed: the statement is not applied to any session here.
        if (dialect?.ReadOnlySessionSql is { } readOnlySql && Reader is IStreamTransformer)
            Logger.LogDebug("[Sample] read-only session statement available: {Sql}", readOnlySql);
    }

    private DtPipe.Sessions.SampleSafetyVerdict EvaluateSampleSafety(ISqlDialect? dialect)
    {
        var policy = new DtPipe.Cli.Security.DefaultSqlSafetyPolicy();

        return DtPipe.Sessions.SampleModeSafetyGate.Evaluate(
            policy, new DtPipe.Cli.Security.SqlSafetyOptions(), _sampleSql ?? SampleSqlValues(), dialect);
    }

    /// <summary>The source's SQL as written: the reader's options, and what a stream processor runs itself.</summary>
    private IEnumerable<string?> SampleSqlValues() =>
        DtPipe.Sessions.SampleModeSafetyGate.CollectSqlBearingValues(Registry, ReaderFactory.OptionsType)
            .Concat((ReaderFactory as ISqlBearing)?.SqlBearingValues ?? []);

    /// <summary>
    /// Names the stages the tap will be offered rows for: 0 is the reader, then the transformers
    /// in pipeline order, each with the schema its InitializeAsync produced and the mode of the
    /// segment it belongs to.
    /// </summary>
    private void DeclareSampleStages()
    {
        if (SampleTap is null) return;

        SampleTap.OnStageSchema(0, ProviderName,
            Reader.Columns ?? System.Array.Empty<PipeColumnInfo>(),
            Reader is IColumnarStreamReader);

        var columnarByTransformer = Segments
            .SelectMany(seg => seg.Transformers.Select(t => (t, seg.IsColumnar)))
            .ToDictionary(x => x.t, x => x.IsColumnar);

        for (var i = 0; i < Pipeline.Count; i++)
        {
            var t = Pipeline[i];
            var outSchema = TransformerSchemas.TryGetValue(t, out var s) ? s.Out : CurrentSchema;
            SampleTap.OnStageSchema(
                i + 1,
                t.GetType().Name.Replace("DataTransformer", ""),
                outSchema,
                columnarByTransformer.TryGetValue(t, out var isCol) && isCol);
        }
    }

    /// <summary>
    /// Propagates InputSchemaArrow for each segment so the row→columnar bridge can preserve complex
    /// Arrow type metadata (Timestamp timezone, Decimal precision/scale, arrow.uuid annotations).
    /// </summary>
    private void PropagateSegmentArrowSchemas()
    {
        Schema? readerArrowSchema = (Reader as IStreamTransformer)?.Schema ?? (Reader as IColumnarStreamReader)?.Schema;
        foreach (var segment in Segments)
        {
            segment.InputSchemaArrow = readerArrowSchema != null
                ? ArrowSchemaFactory.CreateEnriched(segment.InputSchema, readerArrowSchema)
                : ArrowSchemaFactory.Create(segment.InputSchema);
        }
    }

    private IExportProgress CreateProgress()
    {
        var transformerModes = Segments
            .SelectMany(s => s.Transformers.Select(t => (
                Name: t.GetType().Name.Replace("DataTransformer", ""),
                IsColumnar: s.IsColumnar)))
            .ToList();

        return (SilenceInternal && ResultsCollector == null)
            ? (IExportProgress)new DtPipe.Feedback.NullExportProgress()
            : Observer.CreateProgressReporter(
                !Options.NoStats && !SilenceInternal,
                transformerModes,
                suppressLiveTui: OutputIsStdio || SilenceInternal,
                branchName: Alias,
                suppressCompletionOutput: ResultsCollector != null);
    }

    /// <summary>
    /// Whether the run tees its batches to a checkpoint or a contract, for which a chain that ends in rows is bridged
    /// to Arrow at the writer with no field of the reader's.
    /// </summary>
    private bool Materialises => !string.IsNullOrEmpty(Options.Checkpoint) || !string.IsNullOrEmpty(Options.ContractSave);

    internal async Task ExecutePipelineAsync(CancellationToken ct)
    {
        var exportableSchema = CurrentSchema ?? throw new InvalidOperationException("Exportable schema is null.");
        var effectiveCt = LinkedCts.Token;
        var startTime = DateTime.UtcNow;

        try
        {
            Logger.LogDebug("[Execution] running segmented pipeline");
            var effectiveOptions = IsSampleMode ? Options with { Limit = EffectiveLimit } : Options;

            Func<IAsyncEnumerable<Apache.Arrow.RecordBatch>, IAsyncEnumerable<Apache.Arrow.RecordBatch>>? materialise = null;
            DtPipe.Sessions.CheckpointStore? checkpointStore = null;
            if (!string.IsNullOrEmpty(Options.Checkpoint))
            {
                var session = DtPipe.Sessions.SessionStore.Resolve(Options.Session);
                checkpointStore = new DtPipe.Sessions.CheckpointStore(session);
                CheckpointKey = ComputeCheckpointKey();
                var storeRef = checkpointStore;
                var keyRef = CheckpointKey;
                materialise = src => DtPipe.Sessions.CheckpointTee.TeeAsync(src, storeRef, keyRef, effectiveCt);
                // Purge, stamp and notice: once per run, whatever the number of branches that materialise.
                DtPipe.Sessions.SessionHousekeeping.Touch(session, Observer, SilenceInternal);
            }

            // The contract reads the same materialised stream, composed onto whatever is already
            // there rather than replacing it: --checkpoint and --contract-save are independent
            // requests and a branch may carry both.
            DtPipe.Contracts.ContractTee? contractTee = null;
            if (!string.IsNullOrEmpty(Options.ContractSave))
            {
                contractTee = new DtPipe.Contracts.ContractTee();
                var teeRef = contractTee;
                var upstream = materialise;
                materialise = upstream is null
                    ? src => teeRef.TeeAsync(src, effectiveCt)
                    : src => teeRef.TeeAsync(upstream(src), effectiveCt);
            }

            await _svc.PipelineExecutor.ExecuteSegmentedPipelineAsync(
                Reader, EffectiveWriter, Segments, exportableSchema, effectiveOptions, Progress, LinkedCts, effectiveCt, SampleTap, materialise);

            // The tee has committed: the stream was consumed to its end.
            if (CheckpointKey is not null) _svc.Reports?.RecordCheckpoint(Alias, CheckpointKey);

            if (contractTee is not null)
                WriteContract(contractTee, exportableSchema);

            if (IsSampleMode)
            {
                // Nothing was written, so nothing is completed, hooked, tracked or measured.
                // CompleteAsync on a real writer is what flushes a Parquet footer or commits a
                // transaction — the sink's is a no-op and the real writer never sees one. The
                // channel to the next branch is not such a writer: it stays open until completed,
                // and the branch reading it waits for that.
                if (!NeutralisesWriter) await Writer.CompleteAsync(ct);
                SampleResult = SampleTap!.Build(
                    Progress.GetMetrics().ReadCount,
                    SampleSink?.RowsWritten ?? Progress.GetMetrics().WriteCount);
                Progress.Complete();
                return;
            }

            await Writer.CompleteAsync(ct);
            Logger.LogDebug("[Cursor] persisting state if tracked");

            // Persist cursor state after successful CompleteAsync
            if (CursorTracker?.TrackedMaxValue != null && !string.IsNullOrEmpty(Options.State))
            {
                var runMeta = new DtPipe.Core.Cursor.CursorRunMetadata(
                    StartedAt: startTime,
                    CompletedAt: DateTime.UtcNow,
                    RowsTransferred: Progress.GetMetrics().WriteCount,
                    Status: "success");
                DtPipe.Adapters.Shared.Cursor.CursorStateStore.Save(Options.State, CursorTracker.TrackedMaxValue, runMeta, Options.ResolvedParameters, Options.CursorKey);
                if (!SilenceInternal)
                    Observer.LogMessage(
                        $"   Cursor saved: {Options.Cursor} = {CursorTracker.TrackedMaxValue.Value} → {Options.State}"
                        + (Options.CursorKey is { Count: > 0 } key ? $" for {DtPipe.Jobs.ParameterSets.Show(key)}" : ""), MessageTone.Detail);
            }
            else if (CursorTracker is not null && !SilenceInternal)
                Observer.LogMessage($"   Cursor unchanged: no row written, {Options.State} keeps its value", MessageTone.Detail);

            Progress.Complete();

            ResultsCollector?.Enqueue(new DtPipe.Feedback.BranchSummary(
                Alias,
                Progress.GetMetrics(),
                Reader is DtPipe.Core.Abstractions.IColumnarStreamReader,
                GetTransformerModes()));

            var elapsed = DateTime.UtcNow - startTime;
            var rowsPerSecond = elapsed.TotalSeconds > 0 ? Progress.GetMetrics().ReadCount / elapsed.TotalSeconds : 0;
            if (Logger.IsEnabled(LogLevel.Information))
                Logger.LogInformation("Export completed in {Elapsed}. Written {Rows} rows ({Speed:F1} rows/s).", elapsed, Progress.GetMetrics().WriteCount, rowsPerSecond);

            // ── POST-EXEC HOOK + METRICS ──
            await _svc.Hooks.ExecuteAsync(Writer, "Post-Hook", WriterHooks?.PostExec, ct);
            Logger.LogDebug("[Metrics] saving run metrics");
            await _svc.Metrics.SaveMetricsAsync(Progress, Options.MetricsPath, ct);
        }
        catch (OperationCanceledException)
        {
            // F16: cancellation must never mask as success. Re-throw so the caller can
            // discriminate user-initiated shutdown (exit code 130) from internal
            // cancellation. Orphaned producers stay a normal event: they are absorbed
            // by DagOrchestrator.ExecuteBranchAsync's documented orphaned-producer path.
            Progress.Abandon();
            throw;
        }
        catch (Exception ex)
        {
            // No Observer.LogError here: this exception is rethrown, and RunExportAsync's
            // only caller renders the whole causal chain. Reporting it again produced the
            // same fault twice on the console. The hook catches below DO report, because
            // they swallow: nothing downstream would ever show them.
            Logger.LogError(ex, "Export failed");

            try
            {
                if (!IsSampleMode)
                    await _svc.Hooks.ExecuteAsync(Writer, "On-Error Hook", WriterHooks?.OnErrorExec, CancellationToken.None, TimeSpan.FromSeconds(ExportService.HookTimeoutSeconds));
            }
            catch (Exception hookEx)
            {
                Logger.LogError(hookEx, "On-Error Hook failed");
                Observer.LogError(hookEx);
            }

            // A writer that refused at its first batch says what it refused; the advice is the engine's.
            for (var e = ex; e is not null; e = e.InnerException)
                if (e is ColumnTypeRefusedException refused)
                    throw ColumnTypeAdvice.Refuse(WriterFactory.ComponentName, refused.Refusals);

            if (UnfitValue(ex) is { } unfit)
                throw ColumnValueRefusedException.Unfit(
                    unfit, WriterArrowSchema(exportableSchema), unfit.Record is { } record ? $"Record {record}" : "A record",
                    unfit.ArrowType is Apache.Arrow.Types.Decimal128Type or Apache.Arrow.Types.Decimal256Type
                        ? "Cast it in the source query or in a SQL step, to a float (approximate) or to text (exact)."
                        : "Cast it to another type in the source query or in a SQL step.");

            throw;
        }
        finally
        {
            try
            {
                if (!IsSampleMode)
                    await _svc.Hooks.ExecuteAsync(Writer, "Finally Hook", WriterHooks?.FinallyExec, CancellationToken.None, TimeSpan.FromSeconds(ExportService.HookTimeoutSeconds));
            }
            catch (Exception hookEx)
            {
                Logger.LogError(hookEx, "Finally Hook failed");
                Observer.LogError(hookEx);
            }
        }
    }

    /// <summary>
    /// The Arrow library's fault for a value no CLR value of its column holds, met where the writer's side
    /// reads a batch a source or a step produced (a cell of a SQL step past a decimal), which no reader
    /// turned into a refusal: null when a reader or a writer already refused it in the rule's form.
    /// </summary>
    private static Apache.Arrow.Serialization.ArrowValueException? UnfitValue(Exception fault)
    {
        for (var e = fault; e is not null; e = e.InnerException)
        {
            if (e is ColumnValueRefusedException) return null;
            if (e is Apache.Arrow.Serialization.ArrowValueException unfit) return unfit;
        }
        return null;
    }

    /// <summary>
    /// Writes the schema this branch produced to the path <c>--contract-save</c> named.
    /// </summary>
    /// <remarks>
    /// Called after a completed stream and nowhere else. A contract written from a failed run
    /// would describe a shape the pipeline never finished producing while looking exactly like
    /// one that did — and the consumer checking it has no way to tell the two apart.
    ///
    /// <para>
    /// A run that yielded no batch at all still gets a contract, derived from the column list and
    /// marked <c>columns</c>. That schema is FLAT — a struct or a list the reader really publishes
    /// is not in it — so the two sources must stay distinguishable in the file rather than being
    /// quietly equivalent.
    /// </para>
    ///
    /// <para>
    /// <c>Enforcement</c> stays null outside sample mode instead of defaulting to the weakest
    /// value: a real run never asked the question, and "we only scanned verbs" is an answer, not
    /// an absence of one.
    /// </para>
    /// </remarks>
    private void WriteContract(
        DtPipe.Contracts.ContractTee tee,
        IReadOnlyList<DtPipe.Core.Models.PipeColumnInfo> columns)
    {
        var captured = tee.CapturedSchema;
        var schema = captured ?? DtPipe.Core.Infrastructure.Arrow.ArrowSchemaFactory.Create(columns);

        var contract = DtPipe.Contracts.DataContract.FromSchema(
            schema,
            captured is not null ? "batch" : "columns",
            SafetyVerdict?.Enforcement.ToString(),
            Alias);

        contract.Write(Options.ContractSave!);
        ContractPath = Options.ContractSave;

        Logger.LogDebug("[Contract] wrote {Path} ({Source}, {Hash})",
            Options.ContractSave, contract.SchemaSource, contract.Hash);

        // Announced here rather than from a dry-run renderer: this runs for a real run too, and
        // the interactive and non-interactive sample renderings do not share a footer.
        if (!SilenceInternal)
            Observer.LogMessage(
                $"   Contract saved: {contract.Hash[..12]} → {Options.ContractSave}", MessageTone.Detail);
    }

    private List<(string Name, bool IsColumnar)> GetTransformerModes()
        => Segments
            .SelectMany(s => s.Transformers.Select(t => (
                Name: t.GetType().Name.Replace("DataTransformer", ""),
                IsColumnar: s.IsColumnar)))
            .ToList();
}
