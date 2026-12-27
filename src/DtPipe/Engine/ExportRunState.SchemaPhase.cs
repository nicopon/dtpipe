using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Microsoft.Extensions.Logging;
using Apache.Arrow;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Pipelines;
using DtPipe.Configuration;
using DtPipe.Contracts;
using DtPipe.DryRun;

namespace DtPipe.Engine;

// ── Schema phase: transformer initialization, segmentation support,
//    branch schema publication and dry-run inference advisory. ──────────────
internal sealed partial class ExportRunState
{
    /// <summary>The schema the branch declares for its source, or null when it declares none.</summary>
    private DeclaredSchema? _declaredSchema;

    /// <summary>
    /// Reads the schema the branch declares for its source, and gives it to a reader that can read under it. The branch key
    /// says it for every source; a text reader's own options may hold it instead.
    /// </summary>
    private void LoadDeclaredSchema()
    {
        var ofReader = FindReaderOption<ISchemaPersistenceAware>()?.SchemaLoad;
        if (!string.IsNullOrEmpty(Options.SchemaLoad) && !string.IsNullOrEmpty(ofReader))
            throw new InvalidOperationException(
                $"'{BranchName}' declares the schema of its source twice, {DeclaredSchema.Key} '{Options.SchemaLoad}' on the branch and "
                + $"'{ofReader}' in the options of its reader: keep the one on the branch.");
        var name = string.IsNullOrEmpty(Options.SchemaLoad) ? ofReader : Options.SchemaLoad;
        if (string.IsNullOrEmpty(name)) return;

        if (FindReaderOption<IHasColumnTypeHints>() is { } hints
            && (!string.IsNullOrWhiteSpace(hints.ColumnTypes) ? "--column-types" : hints.AutoColumnTypes ? "--auto-column-types" : null) is { } types)
            throw new InvalidOperationException(
                $"'{BranchName}' declares the schema of its source with {DeclaredSchema.Key} '{name}' and gives its types again with "
                + $"'{types}': the schema says every column's type, so keep one of the two.");

        _declaredSchema = DeclaredSchema.Load(name, Options.SchemaLoadMode);
        ExportService.InjectSchema(ReaderFactory, Registry, ArrowSchemaSerializer.SerializeCompact(_declaredSchema.Schema));
    }

    /// <summary>
    /// Holds the source to the schema its branch declares: once for every source, on what its reader publishes once open, in a
    /// sample as in a run, before its first row and before the writer is created.
    /// </summary>
    private void RequireDeclaredSchema()
    {
        var published = Reader.Schema is { FieldsList.Count: > 0 } schema ? schema : ArrowSchemaFactory.Create(Reader.Columns ?? []);
        if (_declaredSchema?.Refusal(BranchName, ProviderName, published) is { } refusal)
            throw new InvalidOperationException(refusal);
    }

    private string BranchName => Alias ?? "main";

    internal void SavePersistedSchema()
    {
        var readerSchemaPersist = FindReaderOption<ISchemaPersistenceAware>();
        var schemaSaveName = readerSchemaPersist?.SchemaSave;
        if (string.IsNullOrEmpty(schemaSaveName) || ReaderFactory is IStreamProcessorSource)
            return;

        var schema = Reader.Schema;
        if (schema is { FieldsList.Count: > 0 })
        {
            SchemaStore.Save(schemaSaveName, ProviderName, schema);
            Logger.LogInformation("Schema saved: {Name}.dtschema ({Count} fields)", schemaSaveName, schema.FieldsList.Count);
        }
        else if (Reader.Columns is { Count: > 0 })
        {
            var fields = Reader.Columns
                .Select(c => ArrowTypeMapper.GetField(c.Name, c.ClrType, c.IsNullable))
                .ToList();
            var rowSchema = new Schema(fields, null);
            SchemaStore.Save(schemaSaveName, ProviderName, rowSchema);
            Logger.LogInformation("Schema saved: {Name}.dtschema ({Count} fields)", schemaSaveName, fields.Count);
        }
    }

    internal T? FindReaderOption<T>() where T : class
    {
        var inputConn = DtPipe.Cli.Infrastructure.ConnectionRoute.In(Registry)?.Input;

        foreach (var optType in ReaderFactory.OptionTypesFor(inputConn))
        {
            if (Registry.Get(optType) is T typed)
                return typed;
        }
        return null;
    }

    internal async Task InitializeTransformersAsync(CancellationToken ct)
    {
        CurrentSchema = Reader.Columns ?? System.Array.Empty<PipeColumnInfo>();
        TransformerSchemas = new Dictionary<IDataTransformer, (IReadOnlyList<PipeColumnInfo> In, IReadOnlyList<PipeColumnInfo> Out)>();

        if (Pipeline.Count == 0) return;

        foreach (var t in Pipeline)
        {
            var inputSchema = CurrentSchema;
            CurrentSchema = await PipelineExecutor.InitializeStepAsync(t, CurrentSchema, ct);
            TransformerSchemas[t] = (inputSchema, CurrentSchema);
        }
    }

    internal void FillSegmentSchemas()
    {
        if (Pipeline.Count == 0) return;
        foreach (var segment in Segments)
        {
            segment.InputSchema = TransformerSchemas.Count > 0 && segment.Transformers.Count > 0
                ? TransformerSchemas[segment.Transformers[0]].In
                : Reader.Columns ?? System.Array.Empty<PipeColumnInfo>();

            segment.OutputSchema = TransformerSchemas.Count > 0 && segment.Transformers.Count > 0
                ? TransformerSchemas[segment.Transformers[^1]].Out
                : CurrentSchema;
        }
    }

    internal async Task InferAdvisoryAsync(CancellationToken ct)
    {
        if (Options.DryRunCount <= 0 || _declaredSchema is not null || Reader is not IColumnTypeInferenceCapable inferCapable) return;
        try
        {
            var sampleCount = Math.Max(Options.DryRunCount, 100);
            var suggested = await inferCapable.InferColumnTypesAsync(sampleCount, ct);
            if (suggested.Count > 0 && !SilenceInternal)
                Observer.ShowColumnTypeInferenceSuggestion(suggested, sampleCount);
        }
        catch { /* inference is best-effort, never fail the dry-run */ }
    }

    /// <summary>
    /// The content-addressed name for this branch's prefix — the definition that produces the
    /// rows, not the alias that labels them (see CheckpointKey). What the run reads (the
    /// connection, the query, the effective limit) comes from the resolved run; what defines the
    /// transformers, a processor and the branches upstream comes from the branch's fingerprint.
    /// </summary>
    internal string ComputeCheckpointKey()
    {
        var route = DtPipe.Cli.Infrastructure.ConnectionRoute.In(Registry);

        var query = (Registry.Get(ReaderFactory.OptionsType) as DtPipe.Core.Options.IQueryAwareOptions)?.Query;

        return DtPipe.Sessions.CheckpointKey.Compute(
            ProviderName,
            // A non-source reader's route is the alias of the channel it reads: a label, and the
            // upstream's definition (the fingerprint) already stands for what it carries.
            ReaderFactory.IsSource ? route?.Input : null,
            query,
            Pipeline.Select(t => t.GetType().FullName ?? t.GetType().Name),
            Options.DefinitionFingerprint,
            Options.SamplingRate,
            Options.SamplingSeed,
            EffectiveLimit,
            Options.BatchSize,
            Options.MaxBatchBytes,
            segmentIndex: Segments.Count);
    }

    /// <summary>
    /// Assembles what the run observed into a report and hands it to the observer to render.
    /// Everything here is derived from the execution that already happened — the target
    /// inspection captured during writer preparation, the tap's capture, and the validators.
    /// Nothing re-reads the source.
    /// </summary>
    internal async Task RenderSampleReportAsync(CancellationToken ct)
    {
        if (SampleResult is null) return;

        var report = SampleReportBuilder.Build(
            SampleResult,
            Pipeline.Select(t => t.GetType().Name.Replace("DataTransformer", "")).ToList(),
            (Writer as IHasSqlDialect)?.Dialect,
            Writer as IKeyValidator,
            InspectedTarget,
            TargetInspectionError,
            SampleTap?.TypeHints,
            SafetyVerdict?.Enforcement ?? DtPipe.Sessions.ReadOnlyEnforcement.VerbScanOnly,
            Alias,
            CheckpointKey,
            ContractPath);

        bool isInteractive = string.IsNullOrEmpty(Options.DryRunInteractiveBranch)
            || string.Equals(Alias, Options.DryRunInteractiveBranch, StringComparison.OrdinalIgnoreCase);

        await Observer.RenderSampleReportAsync(report, isInteractive && !SilenceInternal, ct);
    }
}
