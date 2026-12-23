using Apache.Arrow;
using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.Common;

/// <summary>
/// The keys of the source of a run that matches its rows to a table's by <c>--key</c>: read off each batch before the batch is
/// written, and held in memory until the source ends. A null key, a key given twice and more keys than the budget each stop
/// the run.
/// </summary>
/// <param name="reader">Reads a key off a batch, in the form the table's keys are read in.</param>
/// <param name="columns">The key's columns: the name of each, and its ordinal in the batches given to <see cref="Add"/>.</param>
/// <param name="run">The run, as a message names it: "an Upsert".</param>
/// <param name="budgetBytes">The memory the keys may take, as <see cref="RowKey.Footprint"/> counts it. They are never spilled to disk.</param>
/// <param name="refused">The fault to raise for a source whose keys cannot be matched, from its message.</param>
internal sealed class SourceKeys(
    RowKeyReader reader, IReadOnlyList<(string Name, int Position)> columns, string run, long budgetBytes, Func<string, Exception> refused)
{
    /// <summary>The memory the keys of a source may take, unless a writer is told otherwise.</summary>
    public const long DefaultBudgetBytes = 512L * 1024 * 1024;

    private readonly HashSet<RowKey> _keys = [];
    private long _bytes;

    /// <summary>Every key read so far.</summary>
    public IReadOnlySet<RowKey> Keys => _keys;

    /// <summary>Adds the key of each row of <paramref name="batch"/>.</summary>
    /// <param name="batch">The rows, the key's columns at the ordinals the set was built with.</param>
    /// <param name="before">How many records of the source came before the batch.</param>
    /// <param name="received">The field a column of the key arrived as, by its ordinal in the batch, when the batch holds another.</param>
    /// <exception cref="ColumnValueRefusedException">A row has a null in a column of the key.</exception>
    public void Add(RecordBatch batch, long before, Func<int, Field>? received = null)
    {
        var keys = reader.Read(batch);
        for (var row = 0; row < keys.Length; row++)
        {
            var record = before + row + 1;
            if (keys[row].Key is not { } key)
            {
                var (name, position) = columns[keys[row].NullColumn];
                throw new ColumnValueRefusedException($"Record {record}", name,
                    ColumnValueRefusedException.TypeOf(received?.Invoke(position) ?? batch.Schema.GetFieldByIndex(position)),
                    $"holds a null in a column of --key, which matches no row: {run} needs a key in every row",
                    "Filter out the rows whose key is null in --sql before the writer, or give them a key.");
            }

            if (!_keys.Add(key))
                throw refused(
                    $"Record {record} carries the key of an earlier record of the source, in --key {Names}: {run} " +
                    "takes one row per key, since each of two would match the same rows of the table, and this run committed nothing. " +
                    $"Keep one row per key in --sql before the writer, as in QUALIFY row_number() OVER (PARTITION BY {string.Join(", ", columns.Select(c => c.Name))}) = 1.");

            _bytes += key.Footprint;
            if (_bytes > budgetBytes)
                throw refused(
                    $"The keys of the source, in --key {Names}, take more than {Size(budgetBytes)} by record {record}, " +
                    $"the memory {run} holds them in, and this run committed nothing. Split the source into runs of fewer " +
                    "keys, a range of the key in --sql each, or replace the table's rows with --strategy Truncate.");
        }
    }

    private string Names => string.Join(", ", columns.Select(c => $"'{c.Name}'"));

    private static string Size(long bytes) => bytes % (1024 * 1024) == 0 ? $"{bytes / (1024 * 1024)} MB" : $"{bytes} bytes";

    /// <summary>
    /// The source's columns <paramref name="key"/> names, by their own names, matched regardless of case when none has the name
    /// as given; or what refuses the key.
    /// </summary>
    /// <param name="source">The source's columns: the name of each, and what it is when it cannot be a column of a key, as in "a list".</param>
    /// <param name="strategy">The strategy that needs the key.</param>
    /// <param name="key"><c>--key</c> as given.</param>
    /// <param name="needed">What the refusal of a run without <c>--key</c> says of the table, after the need for one.</param>
    public static (List<string> Names, List<TargetRefusal> Refusals) ColumnsOf(
        IReadOnlyList<(string Name, string? Unfit)> source, string strategy, IReadOnlyList<string>? key, string needed = "")
    {
        if (key is not { Count: > 0 })
            return ([],
            [
                new TargetRefusal(null,
                    $"--strategy {strategy} needs --key, the columns that match a row of the source to a row of the table{needed}. " +
                    "Name them, comma-separated, as in --key id or --key \"id,region\"."),
            ]);

        var names = new List<string>();
        var refusals = new List<TargetRefusal>();
        foreach (var name in key)
        {
            var column = source.Where(c => c.Name == name)
                .Concat(source.Where(c => string.Equals(c.Name, name, StringComparison.OrdinalIgnoreCase)))
                .FirstOrDefault();
            if (column.Name is null)
                refusals.Add(new TargetRefusal(name,
                    $"is a column of --key, which the source lacks: {string.Join(", ", source.Select(c => c.Name))}. " +
                    "Name a column of the source, or select it in --sql."));
            else if (column.Unfit is not null)
                refusals.Add(new TargetRefusal(column.Name,
                    $"is {column.Unfit}, which cannot be a column of --key. Key the rows by scalar columns."));
            else if (!names.Contains(column.Name))
                names.Add(column.Name);
        }
        return (names, refusals);
    }
}
