using DtPipe.Core.Pipelines.Dag;
using Spectre.Console;

namespace DtPipe.Feedback;

/// <summary>What the displays of a run share: the rows of its stages, their speed, and the order and label of its branches.</summary>
internal static class StageTable
{
    /// <summary>
    /// Adds one row per stage in the order of the run: reading, each transformer, writing. <paramref name="branch"/> fills the first
    /// column of a table that has one for the branch, on the first of these rows; null for a table that has none.
    /// </summary>
    internal static void AddStages(this Table table, string? branch,
        long read, IReadOnlyList<string> transformers, IReadOnlyList<long> transformed, long written, double seconds)
    {
        Add("Reading", read);
        for (var i = 0; i < transformers.Count; i++) Add($"→ {Markup.Escape(transformers[i])}", transformed[i]);
        Add("Writing", written);

        void Add(string stage, long rows)
        {
            string[] cells = [$"[grey]▸ {stage}[/]", $"[white]{rows:N0}[/]", $"[grey]{Speed(rows, seconds)}[/]"];
            table.AddRow(branch is null ? cells : [branch, .. cells]);
            if (branch is not null) branch = "";
        }
    }

    /// <summary>The label of a branch in a table; empty for a run that names none.</summary>
    internal static string Label(string? alias) => alias is null ? "" : $"[white][[{Markup.Escape(alias)}]][/]";

    /// <summary><paramref name="items"/> in the order the job writes their branches; one it does not name comes last.</summary>
    internal static List<T> InOrderOf<T>(this IEnumerable<T> items, JobDagDefinition dag, Func<T, string?> alias)
    {
        var places = dag.Branches.Select((b, i) => (b.Alias, i)).ToDictionary(x => x.Alias, x => x.i, StringComparer.OrdinalIgnoreCase);
        return items.OrderBy(item => alias(item) is { } name && places.TryGetValue(name, out var place) ? place : int.MaxValue).ToList();
    }

    private static string Speed(long rows, double seconds) => (seconds > 0 ? rows / seconds : 0) switch
    {
        >= 1_000_000 and var speed => $"{speed / 1_000_000:F1}M/s",
        >= 1_000 and var speed => $"{speed / 1_000:F1}K/s",
        var speed => $"{speed:F0}/s",
    };
}
