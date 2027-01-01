using System.Collections.Concurrent;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Pipelines;
using DtPipe.Core.Pipelines.Dag;
using DtPipe.Feedback;
using Spectre.Console;
using Spectre.Console.Rendering;

namespace DtPipe.Observers;

public class SpectreConsoleObserver : IExportObserver
{
    private readonly IAnsiConsole _console;
    private readonly ConcurrentDictionary<string, ProgressReporter> _activeReporters = new();

    private readonly DtPipe.DryRun.SampleReportCollector? _sampleReports;

    public SpectreConsoleObserver(IAnsiConsole console, DtPipe.DryRun.SampleReportCollector? sampleReports = null)
    {
        _console = console;
        _sampleReports = sampleReports;
    }

    public void ShowIntro(string provider, string output)
    {
        _console.MarkupLine($"[grey]Source[/]  [blue]{Markup.Escape(provider)}[/]");
    }

    public void ShowConnectionStatus(bool connected, int? columnCount)
    {
        if (connected)
        {
            _console.MarkupLine($"   [grey]Connected. Schema: [green]{columnCount ?? 0}[/] columns.[/]");
        }
        else
        {
            _console.MarkupLine($"   [grey]Connecting...[/]");
        }
    }

    public void ShowPipeline(IEnumerable<string> transformerNames)
    {
        var namesList = transformerNames.ToList();
        if (namesList.Count == 0) return;

        _console.WriteLine();
        var tree = new Tree("[yellow]⚙️ Transformations[/]");
        foreach (var name in namesList)
        {
            tree.AddNode($"[cyan]{name}[/]");
        }
        _console.Write(tree);
    }

    public void ShowTarget(string provider, string output)
    {
        if (!string.IsNullOrEmpty(output))
        {
            var safeOutput = DtPipe.Core.Security.ConnectionStringSanitizer.Redact(output);
            _console.MarkupLine($"[grey]Target[/]  [blue]{Markup.Escape(provider)}[/] [grey]({Markup.Escape(safeOutput)})[/]");
        }
        else
        {
            _console.MarkupLine($"[grey]Target[/]  [blue]{Markup.Escape(provider)}[/]");
        }
    }

    public void LogMessage(string message, MessageTone tone)
    {
        var text = Markup.Escape(message);
        _console.MarkupLine(tone switch
        {
            MessageTone.Detail => $"[grey]{text}[/]",
            MessageTone.Notice => $"[yellow]{text}[/]",
            MessageTone.Success => $"[green]{text}[/]",
            _ => text
        });
    }

    public void LogWarning(string message)
    {
        _console.MarkupLine($"[yellow]{Markup.Escape(message)}[/]");
    }

    public void LogError(Exception ex)
    {
        _console.WriteLine($"Error: {ex.Message}");
    }

    public void OnHookExecuting(string hookName, string command)
    {
        // Simple logging for hooks
        // hookName e.g. "Pre-Hook"
        _console.MarkupLine($"   [yellow]Executing {hookName}: {Markup.Escape(command)}[/]");
    }

    public IExportProgress CreateProgressReporter(bool isInteractive, IReadOnlyList<string> transformerNames, bool suppressLiveTui = false, string? branchName = null, bool suppressCompletionOutput = false)
    {
        var reporter = new ProgressReporter(_console, isInteractive, transformerNames, suppressLiveTui, branchName, suppressCompletionOutput);
        if (branchName != null)
        {
            _activeReporters.TryAdd(branchName, reporter);
        }
        return reporter;
    }

    public async Task RenderSampleReportAsync(object report, bool isInteractive, CancellationToken ct = default)
    {
        if (report is not DtPipe.DryRun.SampleReport sampleReport) return;

        // One run, two presentations: a table for a person, and the same report handed to a
        // caller that wants structure. Producing the second from a separate execution is the
        // duplication this path exists to remove.
        _sampleReports?.Publish(sampleReport.BranchAlias, sampleReport);

        var controller = new DtPipe.Cli.DryRun.DryRunCliController(_console);
        await controller.RenderAsync(sampleReport, isInteractive, ct);
    }

    public void ShowColumnTypeInferenceSuggestion(IReadOnlyDictionary<string, string> suggestions, int sampleCount, bool applied = false)
    {
        if (suggestions.Count == 0) return;
        var spec = string.Join(",", suggestions.Select(kv => $"{kv.Key}:{kv.Value}"));
        string body = applied
            ? $"Applied: [yellow]--column-types \"{Markup.Escape(spec)}\"[/]"
            : $"Add to your command: [yellow]--column-types \"{Markup.Escape(spec)}\"[/]";
        string header = applied
            ? $" [green]Column types auto-applied[/] [grey](sampled {sampleCount} rows)[/] "
            : $" [yellow]Type inference suggestion[/] [grey](sampled {sampleCount} rows)[/] ";
        // Sized on its body alone, the panel cuts a longer header with an ellipsis that swallows the sample
        // count. Each text needs four cells more: two edges, plus the body's padding or the border line on
        // either side of the header, which the border trims.
        var options = RenderOptions.Create(_console);
        int Cells(string markup) => ((IRenderable)new Markup(markup)).Measure(options, _console.Profile.Width).Max;
        int headerWidth = Cells(header.Trim()) + 4;
        int bodyWidth = Cells(body) + 4;
        var panel = new Panel(body)
        {
            Header = new PanelHeader(header),
            Border = BoxBorder.Rounded,
            Padding = new Padding(1, 0),
            Width = Math.Max(headerWidth, bodyWidth)
        };
        _console.Write(panel);
    }

    public void ShowSchemaInfo(int columnCount)
    {
        // Consolidated into ShowConnectionStatus or separate?
        // ShowConnectionStatus handles it.
    }

    public async Task<int> StartUnifiedLiveDisplayAsync(JobDagDefinition dagDefinition, Func<Task<int>> executionAction, CancellationToken ct)
    {
        int exitCode = 0;

        await _console.Live(BuildUnifiedTable(dagDefinition))
            .AutoClear(false)
            .Overflow(VerticalOverflow.Ellipsis)
            .Cropping(VerticalOverflowCropping.Bottom)
            .StartAsync(async ctx =>
            {
                // Run the DAG execution in the background while updating the UI
                var execTask = executionAction();

                while (!execTask.IsCompleted)
                {
                    ctx.UpdateTarget(BuildUnifiedTable(dagDefinition));
                    try { await Task.Delay(500, ct); } catch (TaskCanceledException) { break; }
                }

                try { exitCode = await execTask; } catch { exitCode = 1; }
                ctx.UpdateTarget(BuildUnifiedTable(dagDefinition));
            });

        return exitCode;
    }

    private Table BuildUnifiedTable(JobDagDefinition dag)
    {
        var reporters = _activeReporters.Values.InOrderOf(dag, r => r.BranchName);

        var table = new Table().Border(TableBorder.Rounded);
        table.Title = new TableTitle("[yellow] Live Execution [/]");

        table.AddColumn(new TableColumn("[grey]Branch[/]"));
        table.AddColumn(new TableColumn("[grey]Stage[/]"));
        table.AddColumn(new TableColumn("[grey]Rows[/]").RightAligned());
        table.AddColumn(new TableColumn("[grey]Speed[/]").RightAligned());

        foreach (var r in reporters)
        {
            if (table.Rows.Count > 0) table.AddEmptyRow();
            table.AddStages(StageTable.Label(r.BranchName), r.ReadCount, r.TransformerNames, r.TransformerCountsByIndex, r.WriteCount, r.Elapsed.TotalSeconds);
        }

        if (reporters.Count == 0) table.AddRow("[grey]Waiting for branches to initialize...[/]", "", "", "");
        return table;
    }
}
