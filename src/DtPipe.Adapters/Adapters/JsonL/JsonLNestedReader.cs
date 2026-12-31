using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Adapters.JsonL;

/// <summary>
/// How the JSONL reader reads a struct or a list column whose type the sample or the schema gave: each
/// field, and each item of a list, through the reader of its scalar type (<see cref="JsonLTypedValue"/>),
/// so a value the type does not hold is refused where it stands rather than converted by the Arrow
/// serializer. A value of another kind than its container is refused too: read as a sequence, a text
/// would write a list of its bytes. The exception is a struct with a <c>_value</c> field, which schema
/// discovery adds when the sample holds a scalar beside an object: the scalar is that field's value. A
/// leaf with no scalar reader keeps the value as the JSON gives it, as does a key the schema has no field
/// for (the shape check names that one). A struct holds every field of its type, an absent one as null,
/// which is what its Arrow form gives back: a row read without it would differ by a field.
/// </summary>
internal sealed class JsonLNestedReader
{
    private const string ScalarField = "_value";

    private readonly Type? _leafType;
    private readonly Func<JsonElement, object?>? _leaf;
    private readonly bool _isStruct;
    private readonly bool _holdsScalar;
    private readonly Dictionary<string, JsonLNestedReader>? _fields;
    private readonly string[]? _fieldNames;
    private readonly JsonLNestedReader? _item;

    private JsonLNestedReader(Type? leafType, Func<JsonElement, object?>? leaf, bool isStruct, bool holdsScalar,
        Dictionary<string, JsonLNestedReader>? fields, JsonLNestedReader? item, string[]? fieldNames = null)
    {
        _fieldNames = fieldNames;
        _leafType = leafType;
        _leaf = leaf;
        _isStruct = isStruct;
        _holdsScalar = holdsScalar;
        _fields = fields;
        _item = item;
    }

    /// <summary>The reader of a column of this field's Arrow type, or null for a scalar no reader reads.</summary>
    internal static JsonLNestedReader? Of(Field column)
    {
        switch (column.DataType)
        {
            case StructType structType:
                var fields = new Dictionary<string, JsonLNestedReader>(StringComparer.Ordinal);
                foreach (var field in structType.Fields)
                {
                    if (Of(field) is { } inner)
                        fields[field.Name] = inner;
                }
                return new JsonLNestedReader(null, null, isStruct: true,
                    holdsScalar: structType.Fields.Any(f => f.Name == ScalarField), fields, null,
                    structType.Fields.Select(f => f.Name).ToArray());
            case ListType listType:
                return new JsonLNestedReader(null, null, isStruct: false, holdsScalar: false, null, Of(listType.ValueField));
            default:
                var clrType = ArrowTypeMapper.GetClrTypeFromField(column);
                return JsonLTypedValue.BuildReader(clrType, DecimalWidth.Of(column)) is { } read
                    ? new JsonLNestedReader(clrType, read, isStruct: false, holdsScalar: false, null, null)
                    : null;
        }
    }

    /// <summary>
    /// The value read into the type, or <see cref="TypedTextCell.Unreadable"/> when it, or a leaf of it,
    /// does not read; <see cref="FirstUnreadable"/> then says which.
    /// </summary>
    internal object? Read(JsonElement element)
    {
        if (_leaf != null) return _leaf(element);

        if (element.ValueKind == JsonValueKind.Null) return null;

        return _isStruct ? ReadStruct(element) : ReadList(element);
    }

    private object? ReadStruct(JsonElement element)
    {
        if (element.ValueKind != JsonValueKind.Object)
        {
            if (!_holdsScalar) return TypedTextCell.Unreadable;

            var scalar = ReadOf(_fields!.GetValueOrDefault(ScalarField), element);
            if (ReferenceEquals(scalar, TypedTextCell.Unreadable)) return scalar;

            var holding = EmptyStruct();
            holding[ScalarField] = scalar;
            return holding;
        }

        var dict = EmptyStruct();
        foreach (var prop in element.EnumerateObject())
        {
            var name = prop.Name;
            object? value;
            try
            {
                value = ReadOf(_fields!.GetValueOrDefault(name), prop.Value);
            }
            catch (RepeatedKeyException inner)
            {
                throw inner.Under(prop);
            }
            if (ReferenceEquals(value, TypedTextCell.Unreadable)) return value;
            RepeatedKeyException.Set(dict, name, value);
        }
        return dict;
    }

    private Dictionary<string, object?> EmptyStruct()
    {
        var dict = new Dictionary<string, object?>(_fieldNames!.Length);
        foreach (var name in _fieldNames) dict[name] = null;
        return dict;
    }

    private object? ReadList(JsonElement element)
    {
        if (element.ValueKind != JsonValueKind.Array) return TypedTextCell.Unreadable;

        var list = new List<object?>(element.GetArrayLength());
        foreach (var item in element.EnumerateArray())
        {
            var value = ReadOf(_item, item);
            if (ReferenceEquals(value, TypedTextCell.Unreadable)) return value;
            list.Add(value);
        }
        return list;
    }

    private static object? ReadOf(JsonLNestedReader? reader, JsonElement element)
        => reader != null ? reader.Read(element) : JsonLStreamReader.ToValue(element);

    /// <summary>
    /// Where the first value <see cref="Read"/> refuses stands: its path from <paramref name="path"/> (the
    /// column), a field after a dot and a list item as <c>[]</c>, with what it should have read as. Runs
    /// once, for the message.
    /// </summary>
    internal (string Path, string Expected)? FirstUnreadable(JsonElement element, string path)
    {
        if (_leaf != null)
        {
            return ReferenceEquals(_leaf(element), TypedTextCell.Unreadable)
                ? (path, DtPipe.Core.Helpers.TypeHelper.HintFor(_leafType!) ?? _leafType!.Name)
                : null;
        }

        if (element.ValueKind == JsonValueKind.Null) return null;

        if (_isStruct)
        {
            if (element.ValueKind != JsonValueKind.Object)
            {
                if (!_holdsScalar) return (path, "a struct");
                return _fields!.GetValueOrDefault(ScalarField)?.FirstUnreadable(element, path + "." + ScalarField);
            }

            foreach (var prop in element.EnumerateObject())
            {
                if (_fields!.TryGetValue(prop.Name, out var field)
                    && field.FirstUnreadable(prop.Value, path + "." + prop.Name) is { } found)
                    return found;
            }
            return null;
        }

        if (element.ValueKind != JsonValueKind.Array) return (path, "a list");

        if (_item != null)
        {
            foreach (var item in element.EnumerateArray())
            {
                if (_item.FirstUnreadable(item, path + "[]") is { } found) return found;
            }
        }
        return null;
    }
}
