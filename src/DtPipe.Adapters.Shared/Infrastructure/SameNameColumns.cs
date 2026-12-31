using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Shared.Infrastructure;

/// <summary>
/// The refusal of a writer that places a value by its column's name, where several columns of the rows go to one place: it
/// would keep one of their values and lose the others in code 0. A writer that places by rank (<c>csv:</c>, <c>arrow:</c>)
/// keeps them all and does not ask.
/// </summary>
public static class SameNameColumns
{
    /// <summary>
    /// One refusal per name several columns are spelled, for a file whose names are told apart by their case;
    /// <paramref name="holder"/> is what holds one value a name, as a person reads it (<c>a JSON object</c>).
    /// </summary>
    public static IEnumerable<ColumnTypeRefusal> InOneFile(Schema schema, string holder)
        => schema.FieldsList.GroupBy(f => f.Name, StringComparer.Ordinal).Where(g => g.Count() > 1)
            .Select(g => new ColumnTypeRefusal(g.First(), [],
                $"{Counted(g.Count())} columns have this name, which {holder} cannot tell apart: give each one a name of its own at the source (AS in a query)"));

    /// <summary>
    /// One refusal per column of a table that several columns of the rows go to. <paramref name="same"/> is whether the writer
    /// takes two names for one column, and <paramref name="target"/> reads the table, or gives null for one the run creates; it
    /// is asked only when two names of the rows are the same, so a run whose names differ reads nothing. A column the table
    /// lacks is written nowhere, once or twice, and refuses nothing.
    /// </summary>
    public static async Task<IReadOnlyList<TargetRefusal>> InOneTableAsync(
        Schema schema, Func<string, string, bool> same, Func<Task<TargetSchemaInfo?>> target)
    {
        var names = schema.FieldsList.Select(f => f.Name).ToArray();
        int[] BornBy(string place) => [.. Enumerable.Range(0, names.Length).Where(i => same(names[i], place))];

        var several = names.Select(BornBy).Where(ranks => ranks.Length > 1).DistinctBy(ranks => ranks[0]).ToList();
        if (several.Count == 0) return [];

        if (await target() is { Exists: true } table)
            several.RemoveAll(ranks => !table.Columns.Any(c => same(names[ranks[0]], c.Name)));

        return [.. several.Select(ranks => new TargetRefusal(names[ranks[0]], Reason(ranks, names)))];
    }

    private static string Reason(int[] ranks, string[] names)
        => ranks.All(i => names[i] == names[ranks[0]])
            ? $"columns {Listed(ranks.Select(i => $"{i + 1}"))} of the rows have this name, and the table keeps one value for it. " +
              "Give each one a name of its own at the source (AS in a query)."
            : $"columns {Listed(ranks.Select(i => $"{i + 1} ('{names[i]}')"))} of the rows are one column to the table, which keeps one value for it. " +
              "Give each one a name of its own at the source (AS in a query) or with --rename.";

    private static string Counted(int count) => count == 2 ? "two" : $"{count}";

    private static string Listed(IEnumerable<string> items)
    {
        var all = items.ToArray();
        return $"{string.Join(", ", all[..^1])} and {all[^1]}";
    }
}
