using Apache.Arrow;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Cli.Services;
using DtPipe.Contracts;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Expressions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Diagnostics;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Core.Pipelines;
using DtPipe.Core.Pipelines.Dag;
using DtPipe.Core.Security;
using DtPipe.Sessions;
using Microsoft.Extensions.DependencyInjection;

namespace DtPipe.Engine;

/// <summary>
/// Runs one branch: binds its options, picks its reader, its steps and its writer, then exports. One instance runs one branch.
/// </summary>
public class LinearPipelineService
{
    private readonly IEnumerable<ICliContributor> _contributors;
    private readonly IServiceProvider _serviceProvider;
    private readonly OptionsRegistry _optionsRegistry;
    private readonly IRunHost _host;
    private readonly IEnumerable<IDataWriterFactory> _writerFactories;
    private readonly IEnumerable<IStreamReaderFactory> _readerFactories;

    public LinearPipelineService(
        IEnumerable<ICliContributor> contributors,
        IServiceProvider serviceProvider,
        OptionsRegistry optionsRegistry,
        IRunHost host)
    {
        _contributors = contributors;
        _serviceProvider = serviceProvider;
        _optionsRegistry = optionsRegistry;
        _host = host;
        _writerFactories = _serviceProvider.GetRequiredService<IEnumerable<IDataWriterFactory>>();
        _readerFactories = _serviceProvider.GetRequiredService<IEnumerable<IStreamReaderFactory>>();
    }

    /// <summary>
    /// Why this branch stopped, when it stopped on a fault: the chain the host is shown, for a caller that reads no console and
    /// would otherwise hold an exit code alone.
    /// </summary>
    public string? Failure { get; private set; }

    public async Task<int> ExecuteAsync(BranchRun run, CancellationToken token)
    {
        // The branch stops on the run's cancellation (a failed sibling, the host's end) as on the user's interrupt.
        using var work = CancellationTokenSource.CreateLinkedTokenSource(token, run.UserCancellation);

        Prepared branch;
        try
        {
            branch = await PrepareAsync(run, work.Token);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Stopped before its run: the host still receives the exception.
            Failure = ExceptionChainFlattener.Format(ex);
            throw;
        }

        try
        {
            if (WriterOf(branch, run) is not { } writer) return 0;

            await _serviceProvider.GetRequiredService<ExportService>().RunExportAsync(
                branch.Options, branch.Reader.ComponentName, branch.Output, work.Token, branch.Steps, branch.Reader, writer,
                _optionsRegistry, run.IsDag ? run.Alias : null, run.Results, quiet: run.Globals?.Quiet ?? false);
            return 0;
        }
        catch (OperationCanceledException) when (run.UserCancellation.IsCancellationRequested && !token.IsCancellationRequested)
        {
            // F16: cancellation must not mask as success. The user's interrupt answers the POSIX SIGINT code; any other
            // cancellation goes up to whoever asked for it.
            _host.ShowUserCancellation();
            return 130;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            Failure = ExceptionChainFlattener.Format(ex);
            _host.ShowBranchFault(Failure, ex);
            return 1;
        }
    }

    /// <summary>A branch ready to run. <see cref="Writer"/> is null when its output names none.</summary>
    private sealed record Prepared(
        JobDefinition Job, PipelineOptions Options, IStreamReaderFactory Reader, List<IDataTransformer> Steps, IDataWriterFactory? Writer, string Output);

    private async Task<Prepared> PrepareAsync(BranchRun run, CancellationToken ct)
    {
        var resolver = _serviceProvider.GetService<IStringContentResolver>() ?? DefaultStringContentResolver.Instance;

        // The input and the output are resolved (keyring://, ${{NAME}}) before binding: binding gates each flag on
        // factory.CanHandle, which an unresolved indirection fails for every provider, so the bind would be skipped in silence.
        var job = run.Job with
        {
            Input = await resolver.ResolveAsync(run.Job.Input, ct),
            Output = await resolver.ResolveAsync(run.Job.Output, ct),
            NoStats = run.Job.NoStats || run.Channels?.SuppressStats == true
        };
        new ProviderConfigurationService(_contributors, _optionsRegistry, _serviceProvider.GetService<FlagRegistry>())
            .BindOptions(job, run.Context, run.Globals);

        if (job.Limit < 0)
            throw new ArgumentException($"--limit value must be >= 0 (got {job.Limit}).");

        var (reader, input, inputVariant) = SourceOf(job, run);
        var (writer, output, outputVariant) = TargetOf(job, run.Channels?.OutputEndpoint);

        // Registered before the options of a factory are read: a processor's reader reads these (its OptionsType).
        var options = OptionsOf(job, run);
        _optionsRegistry.Register(options);

        await ResolveTextsAsync(reader, writer, resolver, ct);
        BuildMissingQuery(reader, writer);
        _optionsRegistry.Register(new ConnectionRoute(input, output, inputVariant, outputVariant));

        return new Prepared(job, options, reader, StepsOf(job, run), writer, output);
    }

    /// <summary>
    /// What the branch reads, and the connection its factory opens. A processor, a checkpoint, a contract and a channel are
    /// picked for what they are, never through the selector's grammar: that grammar would read a hex key as a component's
    /// prefix, and <c>C:\contracts\o.json</c> as the component <c>C</c>.
    /// </summary>
    private (IStreamReaderFactory Factory, string Connection, string? Variant) SourceOf(JobDefinition job, BranchRun run)
    {
        if (ProcessorOf(job, run) is { } processor) return (new StreamTransformerReaderAdapter(processor), "", null);
        if (!string.IsNullOrEmpty(job.FromCheckpoint)) return (new CheckpointReaderFactory(job.FromCheckpoint, job.Session), job.FromCheckpoint, null);
        if (!string.IsNullOrEmpty(job.FromContract)) return (new ContractReaderFactory(job.FromContract), job.FromContract, null);

        var (factory, connection, variant) = run.Channels?.InputEndpoint is { } channel
            ? (Channels.Reader(channel.Kind), channel.Alias, null)
            : ComponentRouting.Route(job.Input ?? "", _readerFactories);
        if (factory is not null) return (factory, connection, variant);

        throw new InvalidOperationException(string.IsNullOrEmpty(connection)
            ? "No input source specified and no stream transformer detected. When combining multiple branches ('from'/'ref'), specify a stream transformer query under 'provider-options -> sql -> query: \"SELECT ... FROM branch1 JOIN branch2 ON ...\"'."
            : $"No reader factory resolved for input '{ConnectionStringSanitizer.Redact(job.Input)}'");
    }

    private (IDataWriterFactory? Factory, string Connection, string? Variant) TargetOf(JobDefinition job, InternalChannelEndpoint? channel)
        => channel is not null ? (Channels.Writer(channel.Kind), channel.Alias, null)
            : string.IsNullOrEmpty(job.Output) ? (null, "", null)
            : ComponentRouting.Route(job.Output, _writerFactories);

    // The transports between two branches: no connection string names one, so the factories routed by name hold none.
    private InternalChannelTransports Channels => _serviceProvider.GetRequiredService<InternalChannelTransports>();

    /// <summary>
    /// The processor (SQL, merge, …) of the branch: a typed branch says it by its arguments, a YAML one by its job. Each factory
    /// answers for both forms, so nothing here knows a processor.
    /// </summary>
    private IStreamTransformer? ProcessorOf(JobDefinition job, BranchRun run)
    {
        var factories = _serviceProvider.GetRequiredService<IEnumerable<IStreamTransformerFactory>>();
        var channels = run.Channels ?? new BranchChannelContext();
        return run.Context?.Arguments is { Length: > 0 } args
            ? factories.FirstOrDefault(f => f.IsApplicable(args))?.Create(args, channels, _serviceProvider)
            : factories.FirstOrDefault(f => f.IsApplicable(job))?.CreateFromJob(job, channels, _serviceProvider);
    }

    /// <summary>The options every branch has, whatever it reads and writes; those of a provider are in the registry.</summary>
    private static PipelineOptions OptionsOf(JobDefinition job, BranchRun run) => new()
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
        DefinitionFingerprint = run.Channels?.DefinitionFingerprint
            ?? BranchFingerprint.Of(job, run.Context, System.Array.Empty<(string, string)>(), namesInputs: false),
        ContractSave = job.ContractSave,
        FromContract = job.FromContract,
        SchemaLoad = job.SchemaLoad,
        SchemaLoadMode = job.SchemaLoadMode,
        SchemaRefusal = run.Globals?.SchemaRefusal,
        Session = job.Session
    };

    // The options of a factory as what the caller asks of them, null when they are not that or none were bound.
    private T? BoundTo<T>(IDataFactory? factory) where T : class
        => factory is not null && _optionsRegistry.TryGetByType(factory.OptionsType, out var options) ? options as T : null;

    /// <summary>Reads what the reader's query and the writer's hooks refer to (<c>@file</c>, <c>${{NAME}}</c>).</summary>
    private async Task ResolveTextsAsync(IStreamReaderFactory reader, IDataWriterFactory? writer, IStringContentResolver resolver, CancellationToken ct)
    {
        if (BoundTo<IQueryAwareOptions>(reader) is { } source)
            source.Query = await resolver.ResolveAsync(source.Query, ct);

        if (BoundTo<IHookAware>(writer) is { } hooks)
        {
            hooks.PreExec = await resolver.ResolveAsync(hooks.PreExec, ct);
            hooks.PostExec = await resolver.ResolveAsync(hooks.PostExec, ct);
            hooks.OnErrorExec = await resolver.ResolveAsync(hooks.OnErrorExec, ct);
            hooks.FinallyExec = await resolver.ResolveAsync(hooks.FinallyExec, ct);
        }
    }

    /// <summary>
    /// A source that needs a query and was given none reads a whole table: its own <c>--table</c>, else the writer's. The name
    /// is split and quoted by the source's dialect, as the matching writer spells it.
    /// </summary>
    private void BuildMissingQuery(IStreamReaderFactory reader, IDataWriterFactory? writer)
    {
        if (!reader.RequiresQuery || BoundTo<IQueryAwareOptions>(reader) is not { } source || !string.IsNullOrWhiteSpace(source.Query)) return;

        var table = (source as ITableAwareOptions)?.Table;
        if (string.IsNullOrWhiteSpace(table)) table = BoundTo<ITableAwareOptions>(writer)?.Table;
        if (string.IsNullOrWhiteSpace(table)) return;

        var quoted = SqlIdentifierHelper.QuoteQualifiedName((reader as IHasSqlDialect)?.Dialect, table);
        source.Query = $"SELECT * FROM {quoted}";
        _optionsRegistry.Register(new AutoBuiltSourceQuery { Table = table, QuotedTable = quoted, Query = source.Query });
    }

    /// <summary>
    /// The steps, in order. A typed branch builds them from its arguments, the steps' own when they are set apart; a YAML branch
    /// has none and builds them from its job, whose mappings do not hold the syntax of an expression step (<c>--filter</c>).
    /// </summary>
    private List<IDataTransformer> StepsOf(JobDefinition job, BranchRun run)
    {
        var factories = _contributors.OfType<IDataTransformerFactory>().ToList();
        var args = run.Context?.PipelineArguments is { Length: > 0 } own ? own : run.Context?.Arguments;
        return args is { Length: > 0 }
            ? new TransformerPipelineBuilder(factories).Build(args)
            : StepsFromYaml(job.Transformers ?? [], factories, strict: run.Globals?.StrictBindings == true);
    }

    private static List<IDataTransformer> StepsFromYaml(List<TransformerConfig> configs, List<IDataTransformerFactory> factories, bool strict)
    {
        var steps = new List<IDataTransformer>();
        foreach (var config in configs)
        {
            var factory = factories.FirstOrDefault(f => f.ComponentName.Equals(config.Type, StringComparison.OrdinalIgnoreCase))
                ?? throw new InvalidOperationException($"Transformer factory '{config.Type}' not found.");
            if (YamlTransformerBuilder.Build(factory, config, strict) is { } step) steps.Add(step);
        }

        if (configs.Count > 0 && Environment.GetEnvironmentVariable("DEBUG") == "1")
        {
            Console.Error.WriteLine($"[DEBUG] Steps of the YAML branch: {steps.Count}");
            foreach (var step in steps) Console.Error.WriteLine($"[DEBUG] Transformer: {step.GetType().Name}");
        }
        return steps;
    }

    /// <summary>
    /// The writer the branch exports to, null when it has nothing to do: a branch of a DAG with no output, which a sample alone
    /// runs, to show its rows.
    /// </summary>
    private IDataWriterFactory? WriterOf(Prepared branch, BranchRun run)
    {
        var writer = branch.Writer;
        if (writer is null && string.IsNullOrEmpty(branch.Job.Output))
        {
            // PipelineValidator refuses a branch with no output that nothing reads before any branch starts, a lone branch
            // included: outside a DAG, this is a caller that skipped validation.
            if (!run.IsDag)
                throw new InvalidOperationException(
                    "Invariant violated: PipelineValidator should have refused a branch with no output before execution reached here.");
            if (branch.Options.DryRunCount <= 0) return null;
            writer = ComponentRouting.Route("null:", _writerFactories).Factory;
        }
        return writer ?? throw new InvalidOperationException(
            $"No writer factory resolved for output '{ConnectionStringSanitizer.Redact(branch.Job.Output ?? "null:")}'");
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
