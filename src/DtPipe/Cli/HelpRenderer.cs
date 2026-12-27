using System.CommandLine;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Core.Abstractions;
using Microsoft.Extensions.DependencyInjection;

namespace DtPipe.Cli;

/// <summary>
/// Custom help renderer that replaces System.CommandLine help.
/// Collects all flags from components via ICliContributor.GetFlagDefs()
/// and displays them grouped by category.
/// </summary>
public static class HelpRenderer
{
    public static void Print(IServiceProvider sp)
    {
        var console = Console.Error;

        console.WriteLine();
        console.WriteLine("  dtpipe — Data streaming & anonymization CLI");
        console.WriteLine();
        console.WriteLine("USAGE:");
        console.WriteLine("  dtpipe -i <source> [transforms...] -o <target> [options]");
        console.WriteLine("  dtpipe --job <file.yaml>");
        console.WriteLine("  dtpipe <subcommand>");
        console.WriteLine();
        console.WriteLine("  Specify sources/targets using a prefix (e.g., 'pg:...', 'csv:...') or let");
        console.WriteLine("  dtpipe infer the provider from file extensions (e.g., '.parquet', '.csv').");
        console.WriteLine("  Run 'dtpipe providers' to list all supported prefixes.");
        console.WriteLine();

        // Subcommands (derived from the command registry — single source of truth)
        console.WriteLine("SUBCOMMANDS:");
        foreach (var (name, description) in JobService.SubcommandSummaries)
        {
            var padded = name.PadRight(16);
            console.WriteLine($"  {padded}{description}");
        }
        console.WriteLine();

        // Structural / global flags from CoreFlagRegistry
        console.WriteLine("GLOBAL OPTIONS:");
        WriteFlag(console, "--input, -i <source>", "Input source (prefixed ADO.NET, file path, or '<provider>:-' for stdin, e.g. 'csv:-')");
        WriteFlag(console, "--output, -o <target>", "Output target (prefixed ADO.NET, file path, or '<provider>:-' for stdout, e.g. 'jsonl:-')");
        WriteFlag(console, "--from <alias>", "Read from upstream branch alias (fan-out/tee)");
        WriteFlag(console, "--alias <name>", "Alias for the current DAG branch");
        WriteFlag(console, "--ref <alias>", "Secondary source alias for SQL JOINs (preloaded)");
        WriteFlag(console, "--job, -j <file>", "YAML job file path");
        WriteFlag(console, "--dry-run <N>", "Run over N source rows with the writer neutralised");
        WriteFlag(console, "--no-stats", "Disable progress bars and statistics");
        WriteFlag(console, "--log <path>", "Log file path");
        WriteFlag(console, "--export-job <file>", "Export current CLI as YAML job file");
        WriteFlag(console, "--metrics-path <path>", "Path to save JSON metrics");
        WriteFlag(console, "--cursor <column>", "Cursor column for incremental loading (writer-side)");
        WriteFlag(console, "--state <path>", "State file path for cursor persistence (writer-side)");
        WriteFlag(console, "--cursor-from <value>", "Override starting cursor value for this run");
        WriteFlag(console, "--params <name=value,...|@file>", "Values of the job's parameters for this run");
        WriteFlag(console, "--session <name>", "Session that materialised artefacts belong to");
        WriteFlag(console, "--checkpoint <name>", "Materialise this branch's output in the session store");
        WriteFlag(console, "--from-checkpoint <key>", "Resume this branch from a stored checkpoint");
        WriteFlag(console, "--contract-save <path>", "Write the schema this branch produces to a contract file");
        WriteFlag(console, "--from-contract <path>", "Take this branch's source schema from a contract, with no rows");
        WriteFlag(console, "--schema-load <path>", "Declare the schema of this branch's source, from a contract or a .dtschema file");
        WriteFlag(console, "--schema-load-mode <mode>", "How far the source may differ from it: compatible (default) or same");
        WriteFlag(console, "--strict-bindings", "Fail on an undeclared flag that consumes no value, or an unknown job-file option key");
        WriteFlag(console, "--version", "Print version and exit");
        console.WriteLine();

        // Component-contributed flags, grouped by category
        var readers = sp.GetRequiredService<IEnumerable<IStreamReaderFactory>>().OfType<ICliContributor>().ToList();
        var writers = sp.GetRequiredService<IEnumerable<IDataWriterFactory>>().OfType<ICliContributor>().ToList();
        var transformers = sp.GetRequiredService<IEnumerable<IDataTransformerFactory>>().OfType<ICliContributor>().ToList();
        var processors = sp.GetRequiredService<IEnumerable<IStreamTransformerFactory>>().ToList();

        // Pipeline engine controls
        var pipelineContributor = new PipelineOptionsCliContributor();
        PrintCategory(console, "PIPELINE OPTIONS:", new[] { pipelineContributor });

        // Readers
        PrintCategory(console, "READER OPTIONS:", readers);

        // Transformers
        PrintCategory(console, "TRANSFORMER OPTIONS:", transformers);

        // Processors
        if (processors.Count > 0)
        {
            console.WriteLine("PROCESSOR OPTIONS:");
            foreach (var p in processors)
            {
                foreach (var (flag, isBoolean) in p.CliTriggerFlags)
                {
                    var arity = isBoolean ? "" : " <value>";
                    WriteFlag(console, $"{flag}{arity}", p.ComponentName);
                }
            }
            console.WriteLine();
        }

        // Writers
        PrintCategory(console, "WRITER OPTIONS:", writers);
    }

    private static void PrintCategory(TextWriter console, string header, IEnumerable<ICliContributor> contributors)
    {
        var list = contributors.ToList();
        if (list.Count == 0) return;

        console.WriteLine(header);
        foreach (var contributor in list)
        {
            var flags = contributor.GetFlagDefs().ToList();
            if (flags.Count == 0) continue;

            // Show component name if it's a provider factory
            if (contributor is IDataFactory factory)
            {
                console.WriteLine($"  [{factory.ComponentName}]");
            }

            foreach (var flag in flags)
            {
                var aliases = flag.Aliases.Length > 0 ? $", {string.Join(", ", flag.Aliases)}" : "";
                var arity = flag.Arity switch
                {
                    FlagArity.Boolean => "",
                    FlagArity.Scalar => flag.BooleanValued ? " <true|false>" : " <value>",
                    FlagArity.Repeatable => " <value...>",
                    _ => ""
                };
                var desc = flag.Description ?? "";
                WriteFlag(console, $"  {flag.Name}{aliases}{arity}", desc);
            }
        }
        console.WriteLine();
    }

    private static void WriteFlag(TextWriter console, string flag, string description)
    {
        const int padWidth = 30;
        var padded = flag.PadRight(padWidth);
        if (flag.Length >= padWidth)
            console.WriteLine($"  {padded}  {description}");
        else
            console.WriteLine($"  {padded}{description}");
    }
}
