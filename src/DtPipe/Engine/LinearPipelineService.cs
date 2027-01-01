using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Models;
using DtPipe.Core.Helpers;
using DtPipe.Core.Options;
using DtPipe.Core.Security;
using DtPipe.Core.Pipelines.Dag;
using DtPipe.Core.Pipelines;
using DtPipe.Cli.Pipeline;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Services;
using Microsoft.Extensions.DependencyInjection;

namespace DtPipe.Engine;

public class LinearPipelineService
{
    private readonly IEnumerable<ICliContributor> _contributors;
    private readonly IServiceProvider _serviceProvider;
    private readonly IMemoryChannelRegistry _channelRegistry;
    private readonly OptionsRegistry _optionsRegistry;
    private readonly IRunHost _host;
    private readonly IEnumerable<IDataWriterFactory> _writerFactories;
    private readonly IEnumerable<IStreamReaderFactory> _readerFactories;

    // Cancellation sources for user-vs-internal discrimination (F16):
    // user-initiated shutdown reports exit code 130; internal cancellation propagates.
    private CancellationToken _userCancellationToken;
    private CancellationTokenSource? _internalCts;

    public LinearPipelineService(
        IEnumerable<ICliContributor> contributors,
        IServiceProvider serviceProvider,
        IMemoryChannelRegistry channelRegistry,
        OptionsRegistry optionsRegistry,
        IRunHost host)
    {
        _contributors = contributors;
        _serviceProvider = serviceProvider;
        _channelRegistry = channelRegistry;
        _optionsRegistry = optionsRegistry;
        _host = host;
        _writerFactories = _serviceProvider.GetRequiredService<IEnumerable<IDataWriterFactory>>();
        _readerFactories = _serviceProvider.GetRequiredService<IEnumerable<IStreamReaderFactory>>();
    }

    /// <summary>
    /// Why this branch stopped, when it stopped on a fault — the same chain written to the console.
    ///
    /// <para>
    /// One instance runs one branch, so this needs no threading. It exists because the console is
    /// the only place the reason went, and a caller that silenced the console to read a tool result
    /// got <c>exitCode: 1</c> with nothing to act on: a sample run reported failure and an empty
    /// error, while the reason — a projected column absent from the source — was printed where
    /// nobody was listening.
    /// </para>
    /// </summary>
    public string? Failure { get; private set; }

    public async Task<int> ExecuteAsync(BranchRun run, CancellationToken token)
    {
        // Internal cancellation models non-user sources (DAG branch faults, host teardown);
        // the working token honors both so a Ctrl-C still stops the pipeline cooperatively.
        _userCancellationToken = run.UserCancellation;
        using var internalCts = CancellationTokenSource.CreateLinkedTokenSource(token);
        _internalCts = internalCts;
        using var workCts = CancellationTokenSource.CreateLinkedTokenSource(internalCts.Token, run.UserCancellation);
        try
        {
            return await ExecuteCoreAsync(run, workCts.Token);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // A branch stopped before its run: the host still receives the exception, and a caller
            // that reads no console reads the reason here.
            Failure = DtPipe.Core.Infrastructure.Diagnostics.ExceptionChainFlattener.Format(ex);
            throw;
        }
    }

    private async Task<int> ExecuteCoreAsync(BranchRun run, CancellationToken token)
    {
        var context = run.Context;
        var ctx = run.Channels;

        // Resolve the input and the output once (keyring://, ${{NAME}}), before binding: binding
        // gates each flag on factory.CanHandle, which an unresolved indirection fails for every
        // provider, so the bind would be skipped in silence.
        var resolver = _serviceProvider.GetService<DtPipe.Core.Expressions.IStringContentResolver>();
        var job = run.Job;
        if (resolver != null)
        {
            if (job.Input != null)
            {
                var resolvedInput = await resolver.ResolveAsync(job.Input, token);
                if (resolvedInput != null) job = job with { Input = resolvedInput };
            }
            if (job.Output != null)
            {
                var resolvedOutput = await resolver.ResolveAsync(job.Output, token);
                if (resolvedOutput != null) job = job with { Output = resolvedOutput };
            }
        }

        // Bind options from JobDefinition to the registry (for providers/transformers)
        new DtPipe.Cli.Services.ProviderConfigurationService(_contributors, _optionsRegistry, _serviceProvider.GetService<FlagRegistry>())
            .BindOptions(job, context, run.Globals);

        var exportService = _serviceProvider.GetRequiredService<ExportService>();
        var currentRawArgs = context?.Arguments ?? System.Array.Empty<string>();

        if (job.Limit < 0)
            throw new ArgumentException($"--limit value must be >= 0 (got {job.Limit}).");

        // Consume the orchestrator's typed channel endpoints directly — no CLI flag
        // syntax is synthesized; reader/writer factories are selected by capability.
        InternalChannelEndpoint? inputEndpoint = ctx?.InputEndpoint;
        InternalChannelEndpoint? outputEndpoint = ctx?.OutputEndpoint;
        if (ctx?.SuppressStats == true && !job.NoStats)
            job = job with { NoStats = true };

        // 1. Resolve Reader. A typed input endpoint bypasses connection-string resolution
        // entirely: the factory is picked by capability and the channel alias handed over.
        // --from-checkpoint and --from-contract resolve like a typed endpoint, by capability:
        // neither value is a connection string, and letting them into the ComponentSelector
        // grammar is how a hex key gets read as a component prefix — or 'C:\contracts\o.json'
        // as the component 'C'.
        (IStreamReaderFactory? readerFactory, string cleanedInput, string? inputVariant) =
            !string.IsNullOrEmpty(job.FromCheckpoint)
                ? (new DtPipe.Sessions.CheckpointReaderFactory(job.FromCheckpoint, job.Session), job.FromCheckpoint, (string?)null)
            : !string.IsNullOrEmpty(job.FromContract)
                ? (new DtPipe.Contracts.ContractReaderFactory(job.FromContract), job.FromContract, (string?)null)
            : inputEndpoint != null
                ? (PickChannelReader(inputEndpoint.Kind), inputEndpoint.Alias, (string?)null)
                : ResolveFactory<IStreamReaderFactory>(job.Input ?? "", _readerFactories);

        // 2. Resolve Stream Transformer (SQL / Merge / …): CLI args when present, else the YAML JobDefinition.
        //    Each factory owns both surfaces (Create for CLI tokens, CreateFromJob for provider-options);
        //    this dispatcher stays free of any processor-specific knowledge.
        var streamTransformerFactories = _serviceProvider.GetRequiredService<IEnumerable<IStreamTransformerFactory>>();

        IStreamTransformer? streamTransformer = null;
        if (currentRawArgs.Length > 0)
        {
            var cliFactory = streamTransformerFactories.FirstOrDefault(f => f.IsApplicable(currentRawArgs));
            if (cliFactory != null)
                streamTransformer = cliFactory.Create(currentRawArgs, ctx ?? new BranchChannelContext(), _serviceProvider);
        }
        else
        {
            var yamlFactory = streamTransformerFactories.FirstOrDefault(f => f.IsApplicable(job));
            if (yamlFactory != null)
                streamTransformer = yamlFactory.CreateFromJob(job, ctx ?? new BranchChannelContext(), _serviceProvider);
        }

        if (streamTransformer != null)
        {
            readerFactory = new StreamTransformerReaderAdapter(streamTransformer);
            cleanedInput = "";
        }

        if (readerFactory == null)
        {
            if (string.IsNullOrEmpty(cleanedInput))
                throw new InvalidOperationException("No input source specified and no stream transformer detected. When combining multiple branches ('from'/'ref'), specify a stream transformer query under 'provider-options -> sql -> query: \"SELECT ... FROM branch1 JOIN branch2 ON ...\"'.");
            throw new InvalidOperationException(
                $"No reader factory resolved for input '{ConnectionStringSanitizer.Redact(job.Input)}'");
        }

        // 3. Resolve Writer — typed output endpoint first (capability-selected), then
        // connection-string resolution for explicit -o targets.
        IDataWriterFactory? writerFactory = null;
        string cleanedOutput;
        string? outputVariant = null;
        if (outputEndpoint != null)
        {
            writerFactory = PickChannelWriter(outputEndpoint.Kind);
            cleanedOutput = outputEndpoint.Alias;
        }
        else
        {
            cleanedOutput = job.Output ?? "";
            if (!string.IsNullOrEmpty(job.Output))
            {
                (writerFactory, cleanedOutput, outputVariant) = ResolveFactory<IDataWriterFactory>(job.Output, _writerFactories);
            }
        }

        // Universal pipeline options (engine controls only; adapter options are in the registry).
        // Registered BEFORE any factory-options probe below: stream-transformer branches alias
        // their factory OptionsType to PipelineOptions, so an early Get would miss and warn.
        var pipelineOptions = new PipelineOptions
        {
            MetricsPath = job.MetricsPath,
            Limit = job.Limit,
            SamplingRate = job.SamplingRate,
            SamplingSeed = job.SamplingSeed,
            BatchSize = job.BatchSize,
            MaxBatchBytes = job.MaxBatchBytes,
            DryRunCount = job.DryRunCount,
            NoStats = job.NoStats,
            DryRunInteractiveBranch = run.Globals?.DryRunInteractiveBranch,
            Cursor = job.Cursor,
            State = job.State,
            ResolvedParameters = job.ResolvedParameters,
            CursorKey = job.CursorKey,
            Checkpoint = job.Checkpoint,
            FromCheckpoint = job.FromCheckpoint,
            DefinitionFingerprint = ctx?.DefinitionFingerprint
                ?? BranchFingerprint.Of(job, context, System.Array.Empty<(string, string)>(), namesInputs: false),
            ContractSave = job.ContractSave,
            FromContract = job.FromContract,
            SchemaLoad = job.SchemaLoad,
            SchemaLoadMode = job.SchemaLoadMode,
            SchemaRefusal = run.Globals?.SchemaRefusal,
            Session = job.Session
        };
        _optionsRegistry.Register(pipelineOptions);

        // 3b. Query file resolution: OptionBinder sets readerOpts.Query
        // from --query flag or YAML — resolve file refs here.
        // This is separate from 3b because job.Query is null for CLI branches.
        {
            DtPipe.Core.Options.IQueryAwareOptions? readerOptsForLoad = null;
            if (_optionsRegistry.TryGetByType(readerFactory.OptionsType, out var readerOptsRaw))
                readerOptsForLoad = readerOptsRaw as DtPipe.Core.Options.IQueryAwareOptions;
            if (readerOptsForLoad != null && !string.IsNullOrWhiteSpace(readerOptsForLoad.Query))
            {
                var resolved = await (resolver ?? DtPipe.Core.Expressions.DefaultStringContentResolver.Instance).ResolveAsync(readerOptsForLoad.Query, token);
                if (resolved != readerOptsForLoad.Query)
                    readerOptsForLoad.Query = resolved;
            }
        }

        // 3c. Load hook content from files for adapter options (CLI path: already bound by OptionBinder)
        if (writerFactory != null)
        {
            var writerHookOpts = _optionsRegistry.Get(writerFactory.OptionsType) as DtPipe.Core.Options.IHookAware;
            if (writerHookOpts != null)
            {
                if (!string.IsNullOrEmpty(writerHookOpts.PreExec))
                    writerHookOpts.PreExec = await (resolver ?? DtPipe.Core.Expressions.DefaultStringContentResolver.Instance).ResolveAsync(writerHookOpts.PreExec, token);
                if (!string.IsNullOrEmpty(writerHookOpts.PostExec))
                    writerHookOpts.PostExec = await (resolver ?? DtPipe.Core.Expressions.DefaultStringContentResolver.Instance).ResolveAsync(writerHookOpts.PostExec, token);
                if (!string.IsNullOrEmpty(writerHookOpts.OnErrorExec))
                    writerHookOpts.OnErrorExec = await (resolver ?? DtPipe.Core.Expressions.DefaultStringContentResolver.Instance).ResolveAsync(writerHookOpts.OnErrorExec, token);
                if (!string.IsNullOrEmpty(writerHookOpts.FinallyExec))
                    writerHookOpts.FinallyExec = await (resolver ?? DtPipe.Core.Expressions.DefaultStringContentResolver.Instance).ResolveAsync(writerHookOpts.FinallyExec, token);
            }
        }

        // 3d. RequiresQuery auto-build: if the reader needs a SQL query and none was provided,
        // check (in order): reader's own --table, writer's --table, YAML job.Query.
        if (readerFactory.RequiresQuery)
        {
            DtPipe.Core.Options.IQueryAwareOptions? readerOpts = null;
            if (_optionsRegistry.TryGetByType(readerFactory.OptionsType, out var readerOptsObj))
                readerOpts = readerOptsObj as DtPipe.Core.Options.IQueryAwareOptions;
            if (readerOpts != null && string.IsNullOrWhiteSpace(readerOpts.Query))
            {
                // The source dialect, so a qualified name is split and quoted the way this engine
                // spells it — and the way the matching writer already spelled it.
                var dialect = (readerFactory as DtPipe.Core.Abstractions.IHasSqlDialect)?.Dialect;

                // 1. Reader's own --table (e.g. DuckDB reader: --table source_table)
                var readerTable = (readerOpts as ITableAwareOptions)?.Table;
                if (!string.IsNullOrWhiteSpace(readerTable))
                {
                    var quotedTable = SqlIdentifierHelper.QuoteQualifiedName(dialect, readerTable);
                    readerOpts.Query = $"SELECT * FROM {quotedTable}";
                    _optionsRegistry.Register(new AutoBuiltSourceQuery { Table = readerTable, QuotedTable = quotedTable, Query = readerOpts.Query });
                }
                else
                {
                    // 2. Writer's --table (same-name read/write)
                    object? writerOpts = null;
                    if (writerFactory != null)
                        _optionsRegistry.TryGetByType(writerFactory.OptionsType, out writerOpts);
                    var tableVal = (writerOpts as ITableAwareOptions)?.Table;
                    if (!string.IsNullOrWhiteSpace(tableVal))
                    {
                        var quotedTable = SqlIdentifierHelper.QuoteQualifiedName(dialect, tableVal);
                        readerOpts.Query = $"SELECT * FROM {quotedTable}";
                        _optionsRegistry.Register(new AutoBuiltSourceQuery { Table = tableVal, QuotedTable = quotedTable, Query = readerOpts.Query });
                    }
                }
            }
        }

        // 4. Register routing so factory Create() methods can resolve adapter connection strings.
        _optionsRegistry.Register(new DtPipe.Cli.Infrastructure.ConnectionRoute(cleanedInput, cleanedOutput, inputVariant, outputVariant));

        // 5. Build Pipeline (Transformers)
        // For CLI-originated branches (have raw args), always use TransformerPipelineBuilder
        // which calls CreateFromConfiguration — the correct format for CLI flags.
        // BuildPipelineFromYaml is reserved for YAML-only jobs (no raw args) because
        // TransformerConfig.Mappings format doesn't match CLI syntax for expression transformers (--filter).
        var tFactories = _contributors.OfType<IDataTransformerFactory>().ToList();
        List<IDataTransformer> pipeline;

        // Use PipelineArguments (transformer scope only) when available; fall back to full RawArgs.
        var transformerArgs = context?.PipelineArguments is { Length: > 0 }
            ? context.PipelineArguments
            : currentRawArgs;

        if (transformerArgs.Length > 0)
        {
            var pipelineBuilder = new TransformerPipelineBuilder(tFactories);
            pipeline = pipelineBuilder.Build(transformerArgs);
        }
        else if (job.Transformers != null && job.Transformers.Count > 0)
        {
            pipeline = BuildPipelineFromYaml(job, tFactories, strict: run.Globals?.StrictBindings == true);
        }
        else
        {
            pipeline = new List<IDataTransformer>();
        }

        try
        {
            // 6. Final Export Execution
            if (writerFactory == null)
            {
                if (string.IsNullOrEmpty(job.Output))
                {
                    if (run.IsDag)
                    {
                        if (pipelineOptions.DryRunCount <= 0)
                            return 0; // Upstream branch to memory channel handled elsewhere
                    }
                    else
                    {
                        // PipelineValidator refuses a branch with no output that nothing reads
                        // before any branch starts, a lone branch included, so a non-DAG run
                        // reaching here found none configured is a caller that skipped
                        // validation, not a legitimate "no output" job.
                        throw new InvalidOperationException(
                            "Invariant violated: PipelineValidator should have refused a branch with no output "
                          + "before execution reached here.");
                    }

                    (writerFactory, _, _) = ResolveFactory<IDataWriterFactory>("null:", _writerFactories);
                }

                if (writerFactory == null)
                {
                    throw new InvalidOperationException(
                        $"No writer factory resolved for output '{ConnectionStringSanitizer.Redact(job.Output ?? "null:")}'");
                }
            }

            await exportService.RunExportAsync(pipelineOptions, readerFactory.ComponentName, cleanedOutput, token, pipeline, readerFactory, writerFactory, _optionsRegistry, run.IsDag ? run.Alias : null, run.Results, quiet: run.Globals?.Quiet ?? false, branchName: run.Alias);
            return 0;
        }
        catch (OperationCanceledException)
        {
            // F16: cancellation must not mask as success. User-initiated shutdown
            // (Ctrl-C) reports the POSIX SIGINT convention; internal cancellation
            // propagates to the caller (DAG orchestrator / host) for correct reporting.
            if (_userCancellationToken.IsCancellationRequested
                && _internalCts is { Token.IsCancellationRequested: false })
            {
                _host.ShowUserCancellation();
                return 130;
            }
            throw;
        }
        catch (Exception ex)
        {
            var chain = DtPipe.Core.Infrastructure.Diagnostics.ExceptionChainFlattener.Format(ex);
            Failure = chain;
            _host.ShowBranchFault(chain, ex);
            return 1;
        }
    }

    /// <summary>
    /// Routes a connection string to its provider. The "{component}[+{variant}]:" grammar — including
    /// the rule that a remote URI is not a selector — belongs to <see cref="ComponentSelector"/>, so
    /// every routing site in the CLI resolves identically.
    /// </summary>
    private static (T? Factory, string Cleaned, string? Variant) ResolveFactory<T>(string raw, IEnumerable<T> factories) where T : class, IDataFactory
    {
        raw = raw.Trim();
        foreach (var factory in factories)
        {
            var selection = ComponentSelector.Select(raw, factory.ComponentName);
            if (selection.Matched)
                return (factory, selection.Cleaned, selection.Variant);
        }
        var match = factories.FirstOrDefault(f => f.CanHandle(raw));
        return (match, raw, null);
    }

    // Capability-based selection of internal channel transports, which are absent from
    // the factories ResolveFactory routes by name.
    private IStreamReaderFactory? PickChannelReader(InternalChannelKind kind)
        => _serviceProvider.GetRequiredService<InternalChannelTransports>().Reader(kind);

    private IDataWriterFactory? PickChannelWriter(InternalChannelKind kind)
        => _serviceProvider.GetRequiredService<InternalChannelTransports>().Writer(kind);


    private List<IDataTransformer> BuildPipelineFromYaml(JobDefinition job, List<IDataTransformerFactory> factories, bool strict)
    {
        var pipeline = new List<IDataTransformer>();
        var configs = job.Transformers ?? new List<TransformerConfig>();
        foreach (var config in configs)
        {
            var factory = factories.FirstOrDefault(f => f.ComponentName.Equals(config.Type, StringComparison.OrdinalIgnoreCase));
            if (factory == null) throw new InvalidOperationException($"Transformer factory '{config.Type}' not found.");
            var transformer = YamlTransformerBuilder.Build(factory, config, strict);
            if (transformer != null) pipeline.Add(transformer);
        }

        if (Environment.GetEnvironmentVariable("DEBUG") == "1")
        {
            Console.Error.WriteLine($"[DEBUG] BuildPipelineFromYaml count: {pipeline.Count}");
            foreach (var t in pipeline) Console.Error.WriteLine($"[DEBUG] Transformer: {t.GetType().Name}");
        }

        return pipeline;
    }
}

internal class StreamTransformerReaderAdapter : IStreamReaderFactory, IStreamProcessorSource, ISqlBearing
{
    private readonly IStreamTransformer _transformer;

    public StreamTransformerReaderAdapter(IStreamTransformer transformer)
    {
        _transformer = transformer;
    }

    public string ComponentName => "stream-adapter";
    public string Category => "Processors";
    public bool CanHandle(string connectionString) => false;
    public Type OptionsType => typeof(PipelineOptions);
    public IEnumerable<string?> SqlBearingValues => (_transformer as ISqlBearing)?.SqlBearingValues ?? [];
    public bool RequiresQuery => false;
    public bool IsSource => false;

    public IStreamReader Create(OptionsRegistry registry) => new WrappedStreamReader(_transformer);
    public IEnumerable<Type> GetSupportedOptionTypes() => Enumerable.Empty<Type>();
    public IReadOnlyList<Type> OptionTypesFor(string? connectionString) => [];

    private class WrappedStreamReader : IStreamReader
    {
        private readonly IStreamTransformer _transformer;
        public WrappedStreamReader(IStreamTransformer transformer) => _transformer = transformer;
        public IReadOnlyList<PipeColumnInfo>? Columns => _transformer.Columns;
        public Schema? Schema => _transformer.Schema;
        public Task OpenAsync(CancellationToken ct = default) => _transformer.OpenAsync(ct);
        public IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(CancellationToken ct = default) => _transformer.ReadResultsAsync(null, ct);
        public ValueTask DisposeAsync() => _transformer.DisposeAsync();
    }
}
