using Apache.Arrow;
using Apache.Arrow.Types;

namespace DtPipe.Adapters.Common;

/// <summary>
/// The names a schema has a column for, as a tree, so a reader whose records name their own fields (JSONL, XML) stops at one the
/// schema would drop without a word. Only names count: a value of another type than the schema's is not this check's business.
/// </summary>
internal sealed class RecordShape
{
    private static readonly RecordShape Leaf = new(null, null);

    private readonly int? _sampled;

    private readonly Dictionary<string, RecordShape>? _members;
    private readonly RecordShape? _element;

    private RecordShape(Dictionary<string, RecordShape>? members, RecordShape? element, int? sampled = null)
    {
        _members = members;
        _element = element;
        _sampled = sampled;
    }

    /// <summary>The shape of <paramref name="schema"/>, inferred from the first <paramref name="sampled"/> records, or declared when null.</summary>
    public static RecordShape Of(Schema schema, int? sampled)
    {
        // Top-level names match regardless of case, as schema discovery merges them.
        var members = new Dictionary<string, RecordShape>(StringComparer.OrdinalIgnoreCase);
        foreach (var field in schema.FieldsList)
            members[field.Name] = Of(field.DataType);
        return new RecordShape(members, null, sampled);
    }

    private static RecordShape Of(IArrowType type)
    {
        switch (type)
        {
            case StructType structType:
                var members = new Dictionary<string, RecordShape>(StringComparer.Ordinal);
                foreach (var field in structType.Fields)
                    members[field.Name] = Of(field.DataType);
                return new RecordShape(members, null);
            case ListType listType:
                return new RecordShape(null, Of(listType.ValueDataType));
            case LargeListType largeListType:
                return new RecordShape(null, Of(largeListType.ValueDataType));
            default:
                return Leaf;
        }
    }

    /// <summary>
    /// Refuses a record that carries a name the schema has no column for, by its dotted path. <paramref name="noun"/> is what
    /// <paramref name="format"/> calls a named part of a record.
    /// </summary>
    public void RefuseOutside(Dictionary<string, object?> record, long number, string format, string noun)
    {
        if (FindUnknown(record) is not { } path) return;

        throw new InvalidOperationException(_sampled is { } count
            ? $"{format} record {number}: {noun} '{path}' is not in the schema inferred from the first {count} record(s). " +
              "Raise '--max-sample' so the sample reaches it."
            : $"{format} record {number}: {noun} '{path}' is not in the declared schema. Add it to the schema file given to '--schema-load'.");
    }

    // Runs for every record: the path is put together on the way back up, only when a key is found.
    private string? FindUnknown(object? value)
    {
        if (_members != null && value is Dictionary<string, object?> dictionary)
        {
            foreach (var entry in dictionary)
            {
                if (!_members.TryGetValue(entry.Key, out var member))
                {
                    // Null and absent are one thing in a column: a null that is not written loses nothing.
                    if (entry.Value is null) continue;
                    return entry.Key;
                }

                var inner = member.FindUnknown(entry.Value);
                if (inner != null) return inner.StartsWith('[') ? entry.Key + inner : entry.Key + "." + inner;
            }
        }
        else if (_element != null && value is List<object?> list)
        {
            foreach (var item in list)
            {
                var inner = _element.FindUnknown(item);
                if (inner != null) return "[]." + inner;
            }
        }
        return null;
    }
}
