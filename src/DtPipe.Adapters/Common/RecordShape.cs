using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Helpers;

namespace DtPipe.Adapters.Common;

/// <summary>
/// The names a schema has a column for, as a tree, so a reader whose records name their own fields (JSONL, XML) gives each value
/// to its column and stops at one the schema would drop without a word. Only names count: a value of another type than the
/// schema's is not this check's business.
/// </summary>
internal sealed class RecordShape
{
    private readonly ColumnsByName<Column> _columns = new();
    private readonly Schema _schema;
    private readonly int? _sampled;
    private readonly bool _projects;

    private RecordShape(Schema schema, int? sampled, bool projects)
    {
        foreach (var field in schema.FieldsList)
            _columns.TryAdd(field.Name, new Column(field.Name, Node.Of(field.DataType)));
        _schema = schema;
        _sampled = sampled;
        _projects = projects;
    }

    /// <summary>The shape of <paramref name="schema"/>, inferred from the first <paramref name="sampled"/> records, or declared when null.</summary>
    public static RecordShape Of(Schema schema, int? sampled) => new(schema, sampled, projects: false);

    /// <summary>The shape of a schema that keeps the columns it names and leaves the rest of a record out (<c>--column-types</c>).</summary>
    public static RecordShape Projecting(Schema schema) => new(schema, sampled: null, projects: true);

    /// <summary>Whether the schema leaves <paramref name="name"/> out of the record, so a reader need not read its value.</summary>
    public bool LeavesOut(string name) => _projects && _columns.Named(name).Count == 0;

    /// <summary>
    /// Holds the columns a projection names against the first <paramref name="sample"/> of <paramref name="records"/>, each given as its
    /// names and whether they hold a value, reading no further than the record by which every column has been seen. A column none of them
    /// has, while a name they give a value is left out, is refused: a misspelled one reads as null, and that value is lost. A column they
    /// merely lack is a field some records do without. A sample of zero judges nothing.
    /// </summary>
    public async Task RequireColumnsAsync(
        IAsyncEnumerable<IEnumerable<(string Name, bool HasValue)>> records, int sample, string source, string format, string noun)
    {
        if (sample <= 0) return;

        var unseen = new HashSet<string>(_schema.FieldsList.Select(f => f.Name), StringComparer.OrdinalIgnoreCase);
        var leftOut = new HashSet<string>();
        var read = 0;
        await foreach (var record in records)
        {
            foreach (var (name, hasValue) in record)
                if (!unseen.Remove(name) && hasValue && LeavesOut(name)) leftOut.Add(name);
            read++;
            if (unseen.Count == 0 || read >= sample) break;
        }
        if (unseen.Count == 0 || leftOut.Count == 0) return;

        throw new InvalidOperationException(
            $"{format}: --column-types names a {noun} none of the first {read} record(s) of {TextDecoding.SourceName(source)} has, {Listed(unseen)}, and leaves out what they do have, {Listed(leftOut)}. " +
            $"Correct the name, or, if some records have that {noun}, raise '--max-sample' so the sample reaches one, or set it to 0 to take the names as they are.");
    }

    private static string Listed(IReadOnlyCollection<string> names)
        => string.Join(", ", names.Take(Shown).Select(n => $"'{n}'")) + (names.Count > Shown ? $" and {names.Count - Shown} more" : "");

    private const int Shown = 10;

    /// <summary>
    /// Brings each value of a record under the name of its column, which a key may spell in another case. Refuses a record that
    /// gives one column two values, or that carries a name the schema has no column for, by its dotted path.
    /// <paramref name="noun"/> is what <paramref name="format"/> calls a named part of a record.
    /// </summary>
    public void Settle(Dictionary<string, object?> record, long number, string format, string noun)
    {
        List<(string Key, string Column)>? respelled = null;
        foreach (var (key, value) in record)
        {
            // Null and absent are one thing in a column: a null that is not written loses nothing.
            if (value is null) continue;

            if (_columns.TryGetValue(key, out var column))
            {
                if (column.Node.FindUnknown(value) is { } inner) throw Unknown(Node.Under(key, inner), number, format, noun);
                if (!string.Equals(key, column.Name, StringComparison.Ordinal)) (respelled ??= []).Add((key, column.Name));
            }
            else if (_columns.Named(key) is { Count: > 1 } columns)
            {
                throw new InvalidOperationException(
                    $"{format} record {number}: {noun} '{key}' differs by case alone from several columns " +
                    $"({string.Join(", ", columns.Select(c => $"'{c.Name}'"))}). Spell it as one of them.");
            }
            else if (!_projects)
            {
                throw Unknown(key, number, format, noun);
            }
        }

        for (var i = 0; i < respelled?.Count; i++)
        {
            var (key, name) = respelled[i];
            if (record.GetValueOrDefault(name) is not null)
            {
                var other = respelled.Take(i).FirstOrDefault(r => r.Column == name).Key ?? name;
                throw new InvalidOperationException(
                    $"{format} record {number}: {noun}s '{other}' and '{key}' differ by case alone, so both are column '{name}', which holds one value. " +
                    "Rename one of them at the source, or declare a column for each in the schema file given to '--schema-load'.");
            }
            record.Remove(key, out var value);
            record[name] = value;
        }
    }

    private InvalidOperationException Unknown(string path, long number, string format, string noun) => new(
        _sampled is { } count
            ? $"{format} record {number}: {noun} '{path}' is not in the schema inferred from the first {count} record(s). " +
              "Raise '--max-sample' so the sample reaches it."
            : $"{format} record {number}: {noun} '{path}' is not in the declared schema. Add it to the schema file given to '--schema-load'.");

    private sealed record Column(string Name, Node Node);

    /// <summary>What a column holds below its own name, where a field is the one of its exact spelling.</summary>
    private sealed class Node(Dictionary<string, Node>? members, Node? element)
    {
        private static readonly Node Leaf = new(null, null);

        public static Node Of(IArrowType type)
        {
            switch (type)
            {
                case StructType structType:
                    var members = new Dictionary<string, Node>(StringComparer.Ordinal);
                    foreach (var field in structType.Fields)
                        members[field.Name] = Of(field.DataType);
                    return new Node(members, null);
                case ListType listType:
                    return new Node(null, Of(listType.ValueDataType));
                case LargeListType largeListType:
                    return new Node(null, Of(largeListType.ValueDataType));
                default:
                    return Leaf;
            }
        }

        // Runs for every record: the path is put together on the way back up, only when a key is found.
        public string? FindUnknown(object? value)
        {
            if (members != null && value is Dictionary<string, object?> dictionary)
            {
                foreach (var entry in dictionary)
                {
                    if (entry.Value is null) continue;
                    if (!members.TryGetValue(entry.Key, out var member)) return entry.Key;
                    if (member.FindUnknown(entry.Value) is { } inner) return Under(entry.Key, inner);
                }
            }
            else if (element != null && value is List<object?> list)
            {
                foreach (var item in list)
                {
                    if (element.FindUnknown(item) is { } inner) return "[]." + inner;
                }
            }
            return null;
        }

        public static string Under(string name, string inner) => inner.StartsWith('[') ? name + inner : name + "." + inner;
    }
}
