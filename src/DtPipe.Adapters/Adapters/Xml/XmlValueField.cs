using Apache.Arrow;
using Apache.Arrow.Types;

namespace DtPipe.Adapters.Xml;

/// <summary>
/// An element that holds text in one record and children in another: its column is a struct with a
/// <c>_value</c> field, and a record where it holds text alone holds that field. The records are put in
/// that form before they are serialized, so the serializer only meets a struct as a dictionary and keeps
/// no rule of this format. The walk is resolved once against the schema, so a record pays only for the
/// columns that hold such a struct.
/// </summary>
internal sealed class XmlValueField
{
    private const string Name = "_value";

    private readonly (string Name, Func<object, object> Promote)[] _columns;

    private XmlValueField((string, Func<object, object>)[] columns) => _columns = columns;

    /// <summary>The promotion for <paramref name="schema"/>, or null when no column holds such a struct, at any depth.</summary>
    public static XmlValueField? For(Schema schema)
    {
        var columns = Children(schema.FieldsList);
        return columns.Length == 0 ? null : new XmlValueField(columns);
    }

    /// <summary>
    /// Each value of <paramref name="record"/> a struct with a <c>_value</c> field types, and that is no
    /// dictionary, becomes that field, in a struct, a list or a map's values alike. Changes the record in place.
    /// </summary>
    public void Promote(Dictionary<string, object?> record) => Promote(record, _columns);

    private static void Promote(Dictionary<string, object?> record, (string Name, Func<object, object> Promote)[] columns)
    {
        foreach (var (name, promote) in columns)
        {
            if (record.TryGetValue(name, out var value) && value is not null && promote(value) is var promoted && !ReferenceEquals(promoted, value))
                record[name] = promoted;
        }
    }

    private static (string, Func<object, object>)[] Children(IEnumerable<Field> fields)
        => fields.Select(f => (f.Name, Promote: Promoter(f.DataType)))
            .Where(c => c.Promote is not null)
            .Select(c => (c.Name, c.Promote!))
            .ToArray();

    // How a value of this type is promoted, or null when the type holds no struct with a _value field.
    private static Func<object, object>? Promoter(IArrowType type)
    {
        switch (type)
        {
            case StructType s:
                var wraps = s.Fields.Any(f => f.Name == Name);
                var children = Children(s.Fields);
                if (!wraps && children.Length == 0) return null;
                return value =>
                {
                    if (value is Dictionary<string, object?> record)
                    {
                        Promote(record, children);
                        return value;
                    }
                    return wraps ? new Dictionary<string, object?>(1, StringComparer.Ordinal) { [Name] = value } : value;
                };
            case ListType l when Promoter(l.ValueDataType) is { } element:
                return value =>
                {
                    if (value is List<object?> items)
                    {
                        for (var i = 0; i < items.Count; i++)
                        {
                            if (items[i] is { } item) items[i] = element(item);
                        }
                    }
                    return value;
                };
            case MapType m when Promoter(m.ValueField.DataType) is { } entry:
                return value =>
                {
                    if (value is Dictionary<string, object?> entries)
                    {
                        foreach (var key in entries.Keys.ToList())
                        {
                            if (entries[key] is { } item) entries[key] = entry(item);
                        }
                    }
                    return value;
                };
            default:
                return null;
        }
    }
}
