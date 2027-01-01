using System.Threading.Channels;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Core.Security;
using DtPipe.Core.Validation;
using Microsoft.Extensions.Logging;
using Apache.Arrow;
using System.Runtime.CompilerServices;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Pipelines;
using DtPipe.Configuration;
using Apache.Arrow.Types;
using DtPipe.Services;

namespace DtPipe.Engine;

public class ExportService
{
    private readonly ILogger<ExportService> _logger;
    private readonly IExportObserver _observer;
    private readonly ExportRunServices _runServices;
    internal const int HookTimeoutSeconds = 30;

    public ExportService(
        IEnumerable<IStreamReaderFactory> readerFactories,
        IEnumerable<IDataWriterFactory> writerFactories,
        IEnumerable<IDataTransformerFactory> transformerFactories,
        OptionsRegistry optionsRegistry,
        IExportObserver observer,
        ILogger<ExportService> logger,
        HookExecutor hookExecutor,
        MetricsService metricsService,
        SchemaValidationService schemaValidator,
        PipelineExecutor pipelineExecutor,
        IMemoryChannelRegistry? channelRegistry = null,
        DtPipe.DryRun.SampleReportCollector? reports = null,
        DtPipe.Core.Expressions.IStringContentResolver? resolver = null)
    {
        _logger = logger;
        _observer = observer;
        _runServices = new ExportRunServices(observer, logger, hookExecutor, metricsService, schemaValidator,
            pipelineExecutor, channelRegistry, reports, resolver);
    }

    /// <param name="alias">The branch of a DAG this is: it names its channel, its summary and its report. Null for a lone branch.</param>
    /// <param name="branchName">The branch's name in an error, whether it is alone or not.</param>
    public async Task RunExportAsync(
        PipelineOptions options,
        string providerName,
        string outputPath,
        CancellationToken ct,
        List<IDataTransformer> pipeline,
        IStreamReaderFactory readerFactory,
        IDataWriterFactory writerFactory,
        OptionsRegistry registry,
        string? alias = null,
        System.Collections.Concurrent.ConcurrentQueue<DtPipe.Feedback.BranchSummary>? resultsCollector = null,
        bool quiet = false,
        string? branchName = null)
    {
        // Ensure the registry has the correct pipeline options for this run
        registry.Register(options);
        if (_logger.IsEnabled(LogLevel.Information))
            _logger.LogInformation("Starting export from {Provider} to {OutputPath}", providerName, ConnectionStringSanitizer.Redact(outputPath));

        // A run started for a program (the MCP tools) suppresses the chatter, even under DEBUG,
        // because its console feeds a JSON reply.
        bool silenceInternal = quiet;
        bool outputIsStdio = string.Equals(outputPath, "-", StringComparison.Ordinal);

        var state = new ExportRunState(_runServices, options, providerName, outputPath, pipeline, readerFactory, writerFactory,
            registry, alias, resultsCollector, silenceInternal, outputIsStdio, branchName);
        await state.RunAsync(ct);
    }

    /// <summary>
    /// Gives a compact Arrow schema JSON string to the options of a reader that can read under it
    /// (<see cref="IHasSchemaOverride"/>). A reader that publishes what its source declares takes none, and the engine only
    /// compares.
    /// </summary>
    internal static void InjectSchema(IStreamReaderFactory readerFactory, OptionsRegistry registry, string schemaJson)
    {
        var inputConn = DtPipe.Cli.Infrastructure.ConnectionRoute.In(registry)?.Input;

        foreach (var optType in readerFactory.OptionTypesFor(inputConn))
        {
            var opts = registry.Get(optType);
            if (opts is not IHasSchemaOverride schemaOverride || !string.IsNullOrEmpty(schemaOverride.Schema)) continue;

            schemaOverride.Schema = schemaJson;
            registry.RegisterByType(optType, opts);
            return;
        }
    }
}
