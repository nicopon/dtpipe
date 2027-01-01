using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Pipelines;
using DtPipe.Core.Pipelines.Dag;
using DtPipe.Core.Security;
using DtPipe.Feedback;
using DtPipe.Processors;
using Spectre.Console;

namespace DtPipe.Cli;

internal static class DagRenderer
{
    // ─── Linear Topology Renderer ────────────────────────────────────────────

    internal static Panel BuildLinearTopologyPanel(JobDefinition? job)
    {
        var sb = new System.Text.StringBuilder();
        string input = job?.Input ?? "";

        string inputLabel = !string.IsNullOrEmpty(input) ? $"  [grey]{Safe(input)}[/]" : string.Empty;

        sb.AppendLine($"  [green]◉[/]{inputLabel}");
        AppendStages(sb, job?.Transformers, job?.Output, "     ");
        return PipelinePanel(sb);
    }

    // ─── Unified Results Table ────────────────────────────────────────────────

    internal static void PrintUnifiedResultsTable(
        IReadOnlyList<BranchSummary> results,
        JobDagDefinition dag,
        IAnsiConsole console,
        int exitCode = 0)
    {
        if (results.Count == 0) return;

        bool hasBranch = results.Count > 1 || exitCode != 0;

        var table = new Table().Border(TableBorder.Rounded);
        table.Title = new TableTitle("[yellow] Results [/]");

        if (hasBranch) table.AddColumn(new TableColumn("[grey]Branch[/]"));
        table.AddColumn(new TableColumn("[grey]Stage[/]"));
        table.AddColumn(new TableColumn("[grey]Rows[/]").RightAligned());
        table.AddColumn(new TableColumn("[grey]Speed[/]").RightAligned());

        long totalRows = 0;
        double peakMemory = 0;
        DateTime minStart = DateTime.MaxValue, maxEnd = DateTime.MinValue;

        foreach (var summary in results.InOrderOf(dag, r => r.Alias))
        {
            if (table.Rows.Count > 0) table.AddEmptyRow();

            var m = summary.Metrics;
            table.AddStages(hasBranch ? StageTable.Label(summary.Alias) : null,
                m.ReadCount, summary.TransformerNames, m.TransformerCountsByIndex ?? [], m.WriteCount, m.Duration.TotalSeconds);

            totalRows += m.WriteCount;
            if (m.PeakMemoryWorkingSetMb > peakMemory) peakMemory = m.PeakMemoryWorkingSetMb;
            if (m.StartTime < minStart) minStart = m.StartTime;
            if (m.EndTime > maxEnd) maxEnd = m.EndTime;
        }

        console.Write(table);

        double totalElapsed = maxEnd > minStart ? (maxEnd - minStart).TotalSeconds : 0;
        // A summary of the branches that completed says nothing of a run that did not: its verdict leads.
        string completionLine = exitCode != 0
            ? $"[red]✖[/] [white]{(exitCode == 130 ? "Canceled" : "Failed")}[/] [grey]·  exit code {exitCode}  ·  {totalRows:N0} rows from the branches that completed[/]"
            : results.Count > 1
                ? $"[green]✓[/] [grey]Total[/]  [white]{totalRows:N0} rows[/] [grey]·  {totalElapsed:F1}s  ·  peak {peakMemory:F0} MB[/]"
                : $"[green]✓[/] [white]{totalRows:N0} rows[/] [grey]·  {totalElapsed:F1}s  ·  peak {peakMemory:F0} MB[/]";
        console.MarkupLine(completionLine);
    }

    // ─── DAG Topology Renderer ───────────────────────────────────────────────

    internal static Panel BuildTopologyPanel(JobDagDefinition dag)
    {
        var lines = new System.Text.StringBuilder();

        foreach (var branch in dag.Branches)
        {
            if (lines.Length > 0) lines.AppendLine();
            var label = StageTable.Label(branch.Alias);

            if (branch.HasStreamTransformer)
            {
                lines.AppendLine($" [cyan]⚡[/] {label}{Linked("← ", branch.StreamingAliases.Take(1))}{Linked("+ref ", branch.RefAliases)}{Linked("+from ", branch.StreamingAliases.Skip(1))}");
                lines.AppendLine($"      [grey]{(branch.ProcessorName == "sql" ? $"SQL › {Markup.Escape(Shortened(branch.Arguments))}" : branch.ProcessorName)}[/]");
            }
            else if (branch.StreamingAliases.Count > 0)
            {
                lines.AppendLine($"  [green]◉[/] {label}{Linked("← ", branch.StreamingAliases.Take(1))}");
            }
            else
            {
                var consumers = string.IsNullOrEmpty(branch.Output)
                    ? dag.Branches
                        .Where(b => b != branch && (
                            b.RefAliases.Contains(branch.Alias, StringComparer.OrdinalIgnoreCase) ||
                            b.StreamingAliases.Contains(branch.Alias, StringComparer.OrdinalIgnoreCase)))
                        .Select(b => b.Alias)
                    : [];
                lines.AppendLine($"  [green]◉[/] {label}{Linked("→  ", consumers)}");
                if (!string.IsNullOrEmpty(branch.Input)) lines.AppendLine($"      [grey]← {Safe(branch.Input)}[/]");
            }

            AppendStages(lines, branch.PreParsedJob?.Transformers, branch.Output, "      ");
        }

        return PipelinePanel(lines);
    }

    /// <summary>The branches another one is linked to, after <paramref name="how"/>; nothing when there is none.</summary>
    private static string Linked(string how, IEnumerable<string> aliases)
    {
        var names = string.Join(", ", aliases.Select(a => $"[[{Markup.Escape(a)}]]"));
        return names.Length == 0 ? "" : $"  [grey]{how}{names}[/]";
    }

    /// <summary>The SQL of a processor branch on one line, cut at 60 characters.</summary>
    private static string Shortened(string[] arguments)
    {
        var sql = string.Join(' ', (BranchArgParser.ExtractValue(arguments, "--sql") ?? "").Trim().Split([' ', '\n', '\r'], StringSplitOptions.RemoveEmptyEntries));
        return sql.Length > 60 ? sql[..57] + "..." : sql;
    }

    /// <summary>What a branch does to its rows, then where it writes them.</summary>
    private static void AppendStages(System.Text.StringBuilder lines, IEnumerable<TransformerConfig>? transformers, string? output, string indent)
    {
        foreach (var t in transformers ?? []) lines.AppendLine($"{indent}[grey]→ {Markup.Escape(t.Type)}[/]");
        if (!string.IsNullOrEmpty(output)) lines.AppendLine($"{indent}[grey]──▶[/]  [blue]{Safe(output)}[/]");
    }

    private static Panel PipelinePanel(System.Text.StringBuilder lines) =>
        new Panel(new Markup(lines.ToString().TrimEnd()))
            .Header("[yellow] Pipeline [/]")
            .Border(BoxBorder.Rounded)
            .Padding(1, 0);

    /// <summary>
    /// Renders a connection string for display. A 'keyring://' reference reaches the banner
    /// already expanded — JobFileParser resolves it before the renderer runs — so printing one
    /// verbatim put the password on screen that the keyring exists to keep off it.
    /// Factory resolution keeps using the raw string; only the displayed form is masked.
    /// </summary>
    private static string Safe(string? connectionString)
        => Markup.Escape(ConnectionStringSanitizer.Redact(connectionString));
}
