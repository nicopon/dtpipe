using System.Reflection;
using System.Runtime.CompilerServices;
using DtPipe.Cli;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Options;
using DtPipe.Core.Pipelines.Dag;
using DtPipe.Jobs;
using DtPipe.Transformers.Services;
using DtPipe.Observers;
using DtPipe.Transformers.Arrow.Fake;
using DtPipe.Transformers.Arrow.Filter;
using DtPipe.Transformers.Arrow.Format;
using DtPipe.Transformers.Arrow.Mask;
using DtPipe.Transformers.Arrow.Null;
using DtPipe.Transformers.Arrow.Overwrite;
using DtPipe.Transformers.Arrow.Project;
using DtPipe.Transformers.Row.Compute;
using DtPipe.Transformers.Row.Expand;
using DtPipe.Transformers.Row.Window;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Serilog;
using System.CommandLine;
using System.CommandLine.Parsing;
using System.Linq;

[assembly: InternalsVisibleTo("DtPipe.Tests")]
// The micro perf gate measures the engine kernel, which is internal.
[assembly: InternalsVisibleTo("DtPipe.Benchmarks")]
namespace DtPipe;

class Program
{
    private static int _cancelKeyHooked;

    internal static Task<int> Main(string[] args) => RunAsync(args);

    internal static async Task<int> RunAsync(
        string[] args,
        string? standbyCursor = null,
        IReadOnlyDictionary<string, string>? standbyParameters = null)
    {
        System.Globalization.CultureInfo.DefaultThreadCurrentCulture = System.Globalization.CultureInfo.InvariantCulture;
        System.Globalization.CultureInfo.DefaultThreadCurrentUICulture = System.Globalization.CultureInfo.InvariantCulture;
        Console.OutputEncoding = System.Text.Encoding.UTF8;

        // 0. Version check — fast path before DI, catalog discovery, or logging setup
        if (args.Length > 0 && args[0] == "--version")
        {
            var assembly = Assembly.GetExecutingAssembly();
            var version = assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
                ?? assembly.GetName().Version?.ToString()
                ?? "unknown";
            Console.WriteLine($"dtpipe {version}");
            return 0;
        }

        // The resident read worker: before any service is built, and outside the subcommands, which help and completion list.
        if (args.Length == 1 && args[0] == ReadWorkerProtocol.Command)
        {
            await using var protocol = new StreamWriter(Console.OpenStandardOutput(), new System.Text.UTF8Encoding(false));
            using var requests = new StreamReader(Console.OpenStandardInput(), new System.Text.UTF8Encoding(false));
            return await DtPipe.Cli.Worker.ReadWorker.ServeAsync(requests, protocol, CancellationToken.None);
        }

        // Single-use pre-warmed fragment standby: connects over a dedicated control pipe so stdin/stdout stay reserved for arrow:-.
        if (args.Length >= 2 && args[0] == FragmentStandbyProtocol.Command)
        {
            var standbyEdgesOnly = args.Length >= 3 && args[2] == "--edges-only";
            return await DtPipe.Cli.Worker.FragmentStandby.ServeAsync(args[1], standbyEdgesOnly, CancellationToken.None);
        }

        // Ctrl+C can stop a display that hid the cursor. Output redirected to a file has no cursor, and on Windows setting
        // it there throws, which would turn every Ctrl+C of a logged run into an unhandled exception. Subscribed once per
        // process: a worker enters here once per request, and each subscription would stay.
        if (Interlocked.Exchange(ref _cancelKeyHooked, 1) == 0)
            Console.CancelKeyPress += (_, _) => { if (!Console.IsOutputRedirected) Console.CursorVisible = true; };

        var isSuggest = args.Length > 0 && args[0] == "[suggest]";
        var isSubcommand = args.Length > 0 && JobService.IsSubcommandName(args[0]);
        var isHelp = !isSuggest && !isSubcommand && (args.Length == 0 || args.Any(a => a == "--help" || a == "-h" || a == "-?"));
        var isMcp = isSubcommand && args[0].Equals("mcp", StringComparison.OrdinalIgnoreCase);

        bool serilogInitialized = false;
        if (!isSuggest && !isHelp)
        {
            ConfigureSerilog();
            serilogInitialized = true;
        }

        var services = new ServiceCollection();
        ConfigureServices(services, includeMcpServer: isMcp);
        var serviceProvider = services.BuildServiceProvider();

        try
        {
            // 1. Shell completion — intercept [suggest] before any other dispatch
            if (isSuggest)
                return HandleSuggest(args, serviceProvider);

            // 2. Detect Subcommand vs Pipeline
            if (isSubcommand)
            {
                var jobService = serviceProvider.GetRequiredService<JobService>();
                var rootCommand = jobService.BuildSubcommand(args[0]);
                return await ParseSubcommand(rootCommand, args).InvokeAsync();
            }

            // 3. Help Interception
            if (isHelp)
            {
                HelpRenderer.Print(serviceProvider);
                return 0;
            }

            // 4. Pipeline Execution (New Parser)
            var registry = serviceProvider.GetRequiredService<FlagRegistry>();
            var streamTransformerFactories = serviceProvider.GetRequiredService<IEnumerable<IStreamTransformerFactory>>();
            var readerFactories = serviceProvider.GetRequiredService<IEnumerable<IStreamReaderFactory>>();
            var writerFactories = serviceProvider.GetRequiredService<IEnumerable<IDataWriterFactory>>();
            var dataTransformerFactories = serviceProvider.GetRequiredService<IEnumerable<IDataTransformerFactory>>();

            var lexer = new PipelineLexer(registry);
            var parsedPipeline = lexer.Parse(args);
            // Armed before the conversion, which reads and resolves a --job file, and held to the end of the run.
            // Main() always arms null when flags are omitted so ambient AsyncLocal scopes never leak into it.
            using var cursorFrom = parsedPipeline.Globals.CursorFrom is not null
                ? DtPipe.Cli.Incremental.CursorOverride.Arm(parsedPipeline.Globals.CursorFrom)
                : standbyCursor is { Length: > 0 }
                    ? DtPipe.Cli.Incremental.CursorOverride.Arm(standbyCursor, DtPipe.Cli.Incremental.CursorOverride.Variable)
                    : DtPipe.Cli.Incremental.CursorOverride.Arm(null);
            using var runInputs = DtPipe.Cli.Expressions.RunInputs.Arm();
            var parameterValues = DtPipe.Cli.Expressions.ParameterOverride.Parse(parsedPipeline.Globals.Params);
            if (parameterValues is { Count: > 0 } && string.IsNullOrEmpty(parsedPipeline.Globals.JobFile))
                throw new InvalidOperationException("--params gives values to the parameters of a job file (--job): a command line declares none.");
            IReadOnlyDictionary<string, string>? effectiveParameters = null;
            if (parameterValues is { Count: > 0 } && standbyParameters is { Count: > 0 })
            {
                var merged = new Dictionary<string, string>(standbyParameters, StringComparer.Ordinal);
                foreach (var (name, value) in parameterValues) merged[name] = value;
                effectiveParameters = merged;
            }
            else if (parameterValues is { Count: > 0 })
                effectiveParameters = parameterValues;
            else if (standbyParameters is { Count: > 0 })
                effectiveParameters = standbyParameters;
            using var parameters = DtPipe.Cli.Expressions.ParameterOverride.Arm(effectiveParameters);
            using var edgesOnly = parsedPipeline.Globals.EdgesOnly ? DtPipe.Cli.Expressions.EdgesOnlyScope.Arm() : null;
            var secretsManager = serviceProvider.GetRequiredService<DtPipe.Cli.Security.ISecretsManager>();
            var (jobs, dag, contexts) = PipelineToJobConverter.Convert(
                parsedPipeline,
                streamTransformerFactories,
                secretsManager,
                readerFactories,
                writerFactories,
                dataTransformerFactories,
                registry);

            if (!string.IsNullOrEmpty(parsedPipeline.Globals.ExportJobFile))
            {
                if (CommandLineJob.BindingRefusal(parsedPipeline.Globals) is { } refusal)
                {
                    Console.Error.WriteLine($"[ERROR] {refusal}");
                    return 1;
                }

                DtPipe.Configuration.JobFileWriter.Write(parsedPipeline.Globals.ExportJobFile, jobs);
                return 0;
            }

            return await serviceProvider.GetRequiredService<JobService>()
                .ExecutePipelineAsync(jobs, dag, contexts, parsedPipeline.Globals, CancellationToken.None);
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"[ERROR] {ex.Message}");
            if (Environment.GetEnvironmentVariable("DEBUG") == "1") Console.Error.WriteLine(ex.StackTrace);
            return 1;
        }
        finally
        {
            try { Console.CursorVisible = true; } catch { }
            if (serilogInitialized)
                await CloseSerilogAsync();
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void ConfigureSerilog()
    {
        var isDebug = Environment.GetEnvironmentVariable("DEBUG") == "1";
        var minLevel = isDebug ? Serilog.Events.LogEventLevel.Debug : Serilog.Events.LogEventLevel.Warning;

        // {Exception} renders type, message AND stack trace. It is attached only under
        // DEBUG=1 because the top-level handler in LinearPipelineService already decides
        // how a fault is presented: the full causal chain for everyone, the stack behind
        // DEBUG=1. An unconditional {Exception} here defeats that decision rather than
        // complementing it: it fires first, so a fault would print its whole stack at
        // ordinary verbosity.
        var outputTemplate = isDebug
            ? "[{Timestamp:HH:mm:ss} {Level:u3}] {Message:lj}{NewLine}{Exception}"
            : "[{Timestamp:HH:mm:ss} {Level:u3}] {Message:lj}{NewLine}";

        Log.Logger = new LoggerConfiguration()
                .MinimumLevel.Is(minLevel)
                .WriteTo.Console(
                outputTemplate: outputTemplate,
                standardErrorFromLevel: Serilog.Events.LogEventLevel.Verbose)
                .CreateLogger();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static ValueTask CloseSerilogAsync() => Log.CloseAndFlushAsync();

    /// <summary>
    /// Parses a subcommand's line. <c>@file</c> is dtpipe's own reference to a value (a secret, a query), read by the component
    /// that owns the value: a response-file replacer would expand it into arguments first and the owner would never see it.
    /// No subcommand takes a response file, so none is read.
    /// </summary>
    internal static System.CommandLine.ParseResult ParseSubcommand(System.CommandLine.RootCommand rootCommand, string[] args)
        => rootCommand.Parse(args, new System.CommandLine.ParserConfiguration { ResponseFileTokenReplacer = null });

    /// <summary>
    /// Stage-aware shell completion handler.
    /// Protocol: dtpipe [suggest] &lt;cursor_word_index&gt; &lt;word1&gt; &lt;word2&gt; ...
    /// Emits one completion candidate per line (with [NOSUSP] suffix to suppress space for prefix values).
    /// </summary>
    private static int HandleSuggest(string[] args, IServiceProvider sp)
    {
        // args = ["[suggest]", "<cursor_pos>", "<word1>", ...]
        if (args.Length < 2 || !int.TryParse(args[1], out var cursorPos)) return 0;
        var words = args.Skip(2).ToArray();          // words typed so far (excluding dtpipe itself)
        var partial = cursorPos <= words.Length       // word currently being typed (may be incomplete)
             ? words.ElementAtOrDefault(cursorPos - 1) ?? ""
             : "";
        var precedingWords = words.Take(Math.Max(0, cursorPos - 1)).ToArray();

        // The unified FlagRegistry (shared with Main pipeline execution)
        var registry = sp.GetRequiredService<FlagRegistry>();
        var readerFactories = sp.GetRequiredService<IEnumerable<IStreamReaderFactory>>().ToList();
        var writerFactories = sp.GetRequiredService<IEnumerable<IDataWriterFactory>>().ToList();
        var transformerFactories = sp.GetRequiredService<IEnumerable<IDataTransformerFactory>>().ToList();

        // Determine current stage by scanning preceding words.
        // Stage transitions: Reader (default) → Pipeline (on first transformer trigger) → Writer (on -o).
        var currentStage = FlagStage.Reader;
        string? activeReaderProvider = null;
        string? activeWriterProvider = null;
        string? lastPipelineTrigger = null;
        bool valuePending = false; // true when the next word is a flag value (not a flag)

        for (int i = 0; i < precedingWords.Length; i++)
        {
            var w = precedingWords[i];
            if (valuePending) { valuePending = false; continue; } // skip flag values

            if (w == "-i" || w == "--input")
            {
                currentStage = FlagStage.Reader;
                activeReaderProvider = precedingWords.ElementAtOrDefault(i + 1);
                valuePending = true;
            }
            else if (w == "-o" || w == "--output")
            {
                currentStage = FlagStage.Writer;
                activeWriterProvider = precedingWords.ElementAtOrDefault(i + 1);
                valuePending = true;
            }
            else
            {
                var def = registry.Lookup(w);
                if (def?.Stage == FlagStage.Pipeline && currentStage == FlagStage.Reader)
                {
                    currentStage = FlagStage.Pipeline;
                    lastPipelineTrigger = w;
                }
                // F8 shared value-pending rule (same as lexer/binders).
                valuePending = def?.ConsumesNextToken == true;
            }
        }

        // Resolve the active provider prefix (e.g. "pg" from "pg:host=...")
        static string? ExtractProviderPrefix(string? connStr) =>
            connStr != null && connStr.Contains(':') ? connStr.Split(':')[0].ToLowerInvariant() : null;

        var readerPrefix = ExtractProviderPrefix(activeReaderProvider);
        var writerPrefix = ExtractProviderPrefix(activeWriterProvider);

        // Collect candidates for the current stage
        var candidates = new List<string>();

        if (currentStage == FlagStage.Reader)
        {
            // Global/structural flags always available
            foreach (var def in registry.GetAll().Where(d => d.Stage == FlagStage.All && d.Name.StartsWith("--")))
                candidates.Add(def.Name);

            // Reader flags for the active provider (or all readers if no provider yet)
            IEnumerable<ICliContributor> activeReaders = readerPrefix != null
                 ? readerFactories.Where(f => f.ComponentName == readerPrefix).OfType<ICliContributor>()
                 : readerFactories.OfType<ICliContributor>();
            foreach (var c in activeReaders)
                foreach (var def in c.GetFlagDefs()) candidates.Add(def.Name);

            // Transformer triggers (to transition to Pipeline stage)
            foreach (var def in registry.GetAll().Where(d => d.Stage == FlagStage.Pipeline))
                candidates.Add(def.Name);

            // -o to transition to Writer stage
            candidates.Add("-o");

            // Provider prefixes when partial doesn't look like a flag
            if (partial == "" || !partial.StartsWith("-"))
                foreach (var f in readerFactories) candidates.Add(f.ComponentName + ":[NOSUSP]");
        }
        else if (currentStage == FlagStage.Pipeline)
        {
            // Flags for the active transformer
            var triggerDef = lastPipelineTrigger != null ? registry.Lookup(lastPipelineTrigger) : null;
            var activeTFactory = transformerFactories
                 .FirstOrDefault(c => c.ComponentName == triggerDef?.Description)
                as ICliContributor;
            if (activeTFactory != null)
                foreach (var def in activeTFactory.GetFlagDefs()) candidates.Add(def.Name);

            // Additional pipeline triggers
            foreach (var def in registry.GetAll().Where(d => d.Stage == FlagStage.Pipeline))
                candidates.Add(def.Name);

            // -o to end pipeline
            candidates.Add("-o");
        }
        else // Writer
        {
            // Writer flags for the active provider (or all writers if no provider yet)
            IEnumerable<ICliContributor> activeWriters = writerPrefix != null
                 ? writerFactories.Where(f => f.ComponentName == writerPrefix).OfType<ICliContributor>()
                 : writerFactories.OfType<ICliContributor>();
            foreach (var c in activeWriters)
                foreach (var def in c.GetFlagDefs()) candidates.Add(def.Name);

            // Global flags
            foreach (var def in registry.GetAll().Where(d => d.Stage == FlagStage.All && d.Name.StartsWith("--")))
                candidates.Add(def.Name);

            // Provider prefixes after -o
            if (partial == "" || !partial.StartsWith("-"))
                foreach (var f in writerFactories) candidates.Add(f.ComponentName + ":[NOSUSP]");
        }

        // Filter to prefix match and deduplicate, then emit
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var c in candidates)
        {
            var bare = c.Replace("[NOSUSP]", "");
            if (!seen.Add(bare)) continue;
            if (!string.IsNullOrEmpty(partial) && !bare.StartsWith(partial, StringComparison.OrdinalIgnoreCase)) continue;
            Console.WriteLine(c);
        }
        return 0;
    }

    internal static void ConfigureServices(IServiceCollection services, bool includeMcpServer = true)
    {
        var isDebug = Environment.GetEnvironmentVariable("DEBUG") == "1";
        services.AddLogging(logging =>
        {
            logging.ClearProviders();
            logging.AddSerilog(Log.Logger);
            logging.SetMinimumLevel(isDebug ? LogLevel.Debug : LogLevel.Warning);
        });

        services.AddSingleton<OptionsRegistry>();
        // One registry for the whole process: the lexer parses against it, shell completion
        // suggests from it, and option binding classifies a stage slice's foreign tokens with it.
        services.AddSingleton<DtPipe.Cli.Pipeline.FlagRegistry>(sp => DtPipe.Cli.Pipeline.FlagRegistryFactory.Build(sp));
        services.AddSingleton<DtPipe.Core.Security.IMcpSecurityContext, DtPipe.Core.Security.McpSecurityContext>();
        services.AddSingleton<Spectre.Console.IAnsiConsole>(sp => DtPipe.Cli.Infrastructure.SharedConsole.Create());
        services.AddSingleton<DtPipe.Engine.JobExecutor>();
        services.AddSingleton<JobService>();
        services.AddSingleton<JobRunner>();
        services.AddSingleton<JobAnalysis>();

        var useFakeKeyring = Environment.GetEnvironmentVariable("DTPIPE_UNSAFE_INSECURE_FAKE_KEYRING");
        if (useFakeKeyring == "1" || useFakeKeyring == "true")
        {
            var appData = Environment.GetFolderPath(Environment.SpecialFolder.ApplicationData);
            var tempPath = Path.Combine(appData, "dtpipe", "fake_keyring.json");
            services.AddSingleton<DtPipe.Cli.Security.ISecretsManager>(sp =>
                new DtPipe.Cli.Security.FileSecretsManager(tempPath, sp.GetRequiredService<ILogger<DtPipe.Cli.Security.FileSecretsManager>>()));
        }
        else
        {
            services.AddSingleton<DtPipe.Cli.Security.ISecretsManager, DtPipe.Cli.Security.KeyringSecretsManager>();
        }

        services.AddSingleton<DtPipe.Core.Expressions.IStringContentResolver>(sp =>
            DtPipe.Cli.Expressions.CompositeStringContentResolver.Standard(sp.GetRequiredService<DtPipe.Cli.Security.ISecretsManager>()));

        // Deterministic component discovery cached per process so resident workers pay reflection once.
        var catalog = ComponentCatalog.DiscoverCached(
            typeof(Program).Assembly,
            typeof(DtPipe.Adapters.Csv.CsvReaderDescriptor).Assembly,
            typeof(DtPipe.Processors.Sql.CompositeSqlTransformerFactory).Assembly,
            typeof(DtPipe.Transformers.Services.JsEngineProvider).Assembly);
        if (Environment.GetEnvironmentVariable("DTPIPE_DEBUG_CATALOG") == "1")
        {
            Console.Error.WriteLine($"[catalog] readers={catalog.Readers.Count} writers={catalog.Writers.Count} stream={catalog.StreamTransformers.Count} transformers={catalog.Transformers.Count}");
        }

        foreach (var entry in catalog.Readers.Where(e => !InternalChannelTransports.Carries(e.ImplementationType)))
        {
            var descriptor = (IProviderDescriptor<IStreamReader>)(catalog.GetDiscoveredInstance(entry.ImplementationType)
                ?? Activator.CreateInstance(entry.ImplementationType)!);
            services.AddSingleton<IStreamReaderFactory>(sp => new CliStreamReaderFactory(
                descriptor,
                sp.GetRequiredService<OptionsRegistry>(), sp));
            services.AddSingleton<ICliContributor>(sp =>
                (ICliContributor)sp.GetServices<IStreamReaderFactory>().First(f => f.ComponentName == entry.ComponentName));
        }

        foreach (var entry in catalog.Writers.Where(e => !InternalChannelTransports.Carries(e.ImplementationType)))
        {
            var descriptor = (IProviderDescriptor<IDataWriter>)(catalog.GetDiscoveredInstance(entry.ImplementationType)
                ?? Activator.CreateInstance(entry.ImplementationType)!);
            services.AddSingleton<IDataWriterFactory>(sp => new CliDataWriterFactory(
                descriptor,
                sp.GetRequiredService<OptionsRegistry>(), sp));
            services.AddSingleton<ICliContributor>(sp =>
                (ICliContributor)sp.GetServices<IDataWriterFactory>().First(f => f.ComponentName == entry.ComponentName));
        }

        // A transport is chosen by capability, never routed by name: it stays out of the
        // collections above, which every connection string is matched against.
        services.AddSingleton(sp => new InternalChannelTransports(
            catalog.Readers.Where(e => InternalChannelTransports.Carries(e.ImplementationType))
                .Select(e => (IStreamReaderFactory)new CliStreamReaderFactory(
                    (IProviderDescriptor<IStreamReader>)(catalog.GetDiscoveredInstance(e.ImplementationType)
                        ?? Activator.CreateInstance(e.ImplementationType)!),
                    sp.GetRequiredService<OptionsRegistry>(), sp))
                .ToList(),
            catalog.Writers.Where(e => InternalChannelTransports.Carries(e.ImplementationType))
                .Select(e => (IDataWriterFactory)new CliDataWriterFactory(
                    (IProviderDescriptor<IDataWriter>)(catalog.GetDiscoveredInstance(e.ImplementationType)
                        ?? Activator.CreateInstance(e.ImplementationType)!),
                    sp.GetRequiredService<OptionsRegistry>(), sp))
                .ToList()));

        foreach (var entry in catalog.StreamTransformers)
        {
            var type = entry.ImplementationType;
            services.AddSingleton<IStreamTransformerFactory>(sp =>
                (IStreamTransformerFactory)ActivatorUtilities.CreateInstance(sp, type));
        }

        foreach (var entry in catalog.Transformers)
        {
            var type = entry.ImplementationType;
            services.AddSingleton<IDataTransformerFactory>(sp =>
                new CliDataTransformerFactory((IDataTransformerFactory)ActivatorUtilities.CreateInstance(sp, type)));
        }

        services.AddSingleton<IJsEngineProvider, JsEngineProvider>();
        services.AddSingleton<DtPipe.DryRun.SampleReportCollector>();
        services.AddSingleton<IExportObserver, SpectreConsoleObserver>();
        services.AddSingleton<DtPipe.Services.HookExecutor>();
        services.AddSingleton<DtPipe.Services.MetricsService>();
        services.AddSingleton<DtPipe.Services.SchemaValidationService>();
        services.AddSingleton<DtPipe.Engine.PipelineExecutor>();
        services.AddSingleton<DtPipe.Engine.ExportService>();
        services.AddSingleton<IMemoryChannelRegistry, MemoryChannelRegistry>();
        services.AddTransient<IDagOrchestrator, DagOrchestrator>();

        // MCP Server integration
        services.AddSingleton<DtPipe.Cli.Mcp.IMcpHelpService, DtPipe.Cli.Mcp.McpHelpService>();
        services.AddSingleton<DtPipe.Cli.Mcp.DtPipeMcpTools>();
        // The coordinator `dtpipe mcp` is started with: no link until its command hands one; the studio answers through its own hosts.
        services.AddSingleton<DtPipe.Cli.Mcp.McpCoordinator>();

        // F2 guardrails: non-interactive default gate => writes are denied (dry-run only) unless an
        // explicit override is wired by the command. The SQL safety policy classifies/forbids
        // destructive verbs and network access.
        services.AddSingleton<DtPipe.Cli.Security.ISqlSafetyPolicy, DtPipe.Cli.Security.DefaultSqlSafetyPolicy>();
        // F2/F14: the approval gate stays fail-closed by default. An operator (or the
        // agentic test harness) may explicitly consent to non-interactive writes by
        // setting DTPIPE_MCP_APPROVE_WRITES=1 — this wires the documented Override
        // predicate; without it, writes remain dry-run only.
        var approveWrites = Environment.GetEnvironmentVariable("DTPIPE_MCP_APPROVE_WRITES") == "1";
        services.AddSingleton(sp =>
        {
            var gate = new DtPipe.Cli.Security.DefaultApprovalGate();
            if (approveWrites)
                gate.Override = _ => true;
            return (DtPipe.Cli.Security.IApprovalGate)gate;
        });
        if (includeMcpServer)
            RegisterMcpServer(services);
    }

    // Isolated behind NoInlining so non-MCP invocations never load ModelContextProtocol.Core
    // or run MCP tool reflection.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void RegisterMcpServer(IServiceCollection services)
    {
        // Hosts hand these to the model as a system message. Without them a plain MCP client
        // got the tool list and no relationship between the tools — the agent command's role
        // prompt reaches its own loop only.
        services.AddMcpServer(o => o.ServerInstructions = DtPipe.Cli.Mcp.McpServerInstructions.Build())
                .WithStdioServerTransport()
                .WithTools<DtPipe.Cli.Mcp.DtPipeMcpTools>();
    }

}
