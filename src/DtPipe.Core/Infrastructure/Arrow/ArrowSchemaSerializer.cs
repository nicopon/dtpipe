using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace DtPipe.Core.Infrastructure.Arrow;

/// <summary>
/// Serializes and deserializes an Apache Arrow <see cref="Schema"/> to/from a compact,
/// human-readable JSON representation. A schema read back is the schema written: every field keeps
/// its name, nullability and metadata, at every depth.
///
/// Type name encoding (the "type" string in JSON):
///   Scalars  : "utf8", "largeutf8", "stringview", "binary", "largebinary", "binaryview", "bool", "null"
///              "int8/16/32/64", "uint8/16/32/64", "float16/32/64"
///              "date32", "date64"
///   Parameterised: "fixedsizebinary:16", "decimal32:9:2", "decimal64:18:2", "decimal128:38:18", "decimal256:76:18"
///                  "timestamp:us", "timestamp:us:UTC"
///                  "time32:ms", "time64:ns", "duration:us"
///                  "interval:ym", "interval:dt", "interval:mdn"
///                  "dictionary:int32", "dictionary:int32:ordered"
///   Nested   : "list", "largelist", "listview", "largelistview", "fixedsizelist:3", "struct",
///              "map", "map:sorted", "union:sparse:0,1", "union:dense:0,1", "runendencoded"
///              — child fields in "children"; a dictionary's one child is its values.
///
/// A type this form cannot spell is refused by name when written, and a name it does not know is
/// refused when read: neither is ever replaced by another type.
/// </summary>
public static class ArrowSchemaSerializer
{
    private static readonly JsonSerializerOptions _pretty = new() { WriteIndented = true };
    private static readonly JsonSerializerOptions _compact = new() { WriteIndented = false };

    // ── Public API ───────────────────────────────────────────────────────────

    /// <summary>Pretty-printed JSON — for .dtschema files.</summary>
    public static string SerializePretty(Schema schema)
        => BuildSchemaNode(schema).ToJsonString(_pretty);

    /// <summary>Compact single-line JSON — for YAML ProviderOptions embedding.</summary>
    public static string SerializeCompact(Schema schema)
        => BuildSchemaNode(schema).ToJsonString(_compact);

    /// <summary>Reconstructs an Arrow <see cref="Schema"/> from either pretty or compact JSON.</summary>
    public static Schema Deserialize(string json)
    {
        var root = JsonNode.Parse(json)
            ?? throw new InvalidOperationException("Schema JSON is null.");
        return ParseSchema(root);
    }

    // ── Serialization ────────────────────────────────────────────────────────

    private static JsonObject BuildSchemaNode(Schema schema)
    {
        var node = new JsonObject();
        var fieldsArr = new JsonArray();
        foreach (var field in schema.FieldsList)
            fieldsArr.Add(FieldToNode(field, null));
        node["fields"] = fieldsArr;
        if (schema.Metadata?.Count > 0)
            node["metadata"] = MetadataToNode(schema.Metadata);
        return node;
    }

    private static JsonObject FieldToNode(Field field, string? parentPath)
    {
        var path = PathOf(parentPath, field.Name);
        var node = new JsonObject();
        node["name"] = field.Name;
        node["nullable"] = field.IsNullable;

        var (typeName, children) = TypeToString(field.DataType, path);
        node["type"] = typeName;

        if (children is { Count: > 0 })
        {
            var arr = new JsonArray();
            foreach (var c in children) arr.Add(c);
            node["children"] = arr;
        }

        if (field.Metadata?.Count > 0)
            node["metadata"] = MetadataToNode(field.Metadata);

        return node;
    }

    private static string PathOf(string? parentPath, string name)
        => parentPath is null ? name : parentPath + "." + name;

    private static List<JsonObject> Children(string path, params Field[] fields)
        => fields.Select(f => FieldToNode(f, path)).ToList();

    /// <summary>Returns (typeString, childFieldNodes?) for an Arrow type.</summary>
    private static (string type, List<JsonObject>? children) TypeToString(IArrowType t, string path)
    {
        // Every decimal type inherits FixedSizeBinaryType: check them before it.
        if (t is Decimal32Type d32) return ($"decimal32:{d32.Precision}:{d32.Scale}", null);
        if (t is Decimal64Type d64) return ($"decimal64:{d64.Precision}:{d64.Scale}", null);
        if (t is Decimal128Type d128) return ($"decimal128:{d128.Precision}:{d128.Scale}", null);
        if (t is Decimal256Type d256) return ($"decimal256:{d256.Precision}:{d256.Scale}", null);
        if (t is FixedSizeBinaryType fsb) return ($"fixedsizebinary:{fsb.ByteWidth}", null);

        if (t is TimestampType ts)
        {
            var u = UnitStr(ts.Unit, path);
            return string.IsNullOrEmpty(ts.Timezone)
                ? ($"timestamp:{u}", null)
                : ($"timestamp:{u}:{ts.Timezone}", null);
        }
        if (t is Time32Type t32) return ($"time32:{UnitStr(t32.Unit, path)}", null);
        if (t is Time64Type t64) return ($"time64:{UnitStr(t64.Unit, path)}", null);
        if (t is DurationType dur) return ($"duration:{UnitStr(dur.Unit, path)}", null);
        if (t is IntervalType iv) return ($"interval:{IntervalStr(iv.Unit, path)}", null);

        if (t is DictionaryType dict)
        {
            var (index, _) = TypeToString(dict.IndexType, path);
            var name = dict.Ordered ? $"dictionary:{index}:ordered" : $"dictionary:{index}";
            return (name, Children(path, new Field("values", dict.ValueType, true)));
        }

        if (t is ListType lst) return ("list", Children(path, lst.ValueField));
        if (t is LargeListType llst) return ("largelist", Children(path, llst.ValueField));
        if (t is ListViewType lv) return ("listview", Children(path, lv.ValueField));
        if (t is LargeListViewType llv) return ("largelistview", Children(path, llv.ValueField));
        if (t is FixedSizeListType fsl) return ($"fixedsizelist:{fsl.ListSize}", Children(path, fsl.ValueField));
        if (t is StructType st) return ("struct", st.Fields.Select(f => FieldToNode(f, path)).ToList());
        if (t is MapType mt)
        {
            // Map children: [keyField, valueField] (Arrow convention)
            return (mt.KeySorted ? "map:sorted" : "map", Children(path, mt.KeyField, mt.ValueField));
        }
        if (t is UnionType un)
        {
            var mode = un.Mode == UnionMode.Sparse ? "sparse" : "dense";
            var ids = string.Join(",", un.TypeIds);
            return ($"union:{mode}:{ids}", un.Fields.Select(f => FieldToNode(f, path)).ToList());
        }
        if (t is RunEndEncodedType ree) return ("runendencoded", Children(path, ree.RunEndsField, ree.ValuesField));

        return t switch
        {
            BooleanType => ("bool", null),
            Int8Type => ("int8", null),
            Int16Type => ("int16", null),
            Int32Type => ("int32", null),
            Int64Type => ("int64", null),
            UInt8Type => ("uint8", null),
            UInt16Type => ("uint16", null),
            UInt32Type => ("uint32", null),
            UInt64Type => ("uint64", null),
            HalfFloatType => ("float16", null),
            FloatType => ("float32", null),
            DoubleType => ("float64", null),
            StringType => ("utf8", null),
            LargeStringType => ("largeutf8", null),
            StringViewType => ("stringview", null),
            BinaryType => ("binary", null),
            LargeBinaryType => ("largebinary", null),
            BinaryViewType => ("binaryview", null),
            Date32Type => ("date32", null),
            Date64Type => ("date64", null),
            NullType => ("null", null),
            _ => throw new NotSupportedException(
                $"Schema field '{path}': the Arrow type '{t.Name}' ({t.GetType().Name}) has no spelling in a schema.")
        };
    }

    /// <summary>
    /// Emits metadata with its keys in ordinal order, at the schema level and inside every field.
    /// </summary>
    /// <remarks>
    /// The order must not come from the dictionary. <see cref="Field.Metadata"/> is a bare
    /// <c>Dictionary&lt;string,string&gt;</c>, whose enumeration order follows insertion, so two
    /// schemas carrying the same pairs serialize to two different strings — and therefore to two
    /// different SHA-256 values. A contract identifies a schema by that hash, so an unsorted
    /// enumeration here makes a pipeline look changed when nothing about it did.
    /// </remarks>
    private static JsonObject MetadataToNode(IReadOnlyDictionary<string, string> meta)
    {
        var obj = new JsonObject();
        foreach (var key in meta.Keys.OrderBy(k => k, StringComparer.Ordinal))
            obj[key] = meta[key];
        return obj;
    }

    // ── Deserialization ──────────────────────────────────────────────────────

    private static Schema ParseSchema(JsonNode root)
    {
        var fields = new List<Field>();
        if (root["fields"] is JsonArray arr)
            foreach (var item in arr)
                if (item != null) fields.Add(ParseField(item, null));

        IReadOnlyDictionary<string, string>? meta = ParseMetadata(root["metadata"]);
        return new Schema(fields, meta);
    }

    private static Field ParseField(JsonNode node, string? parentPath)
    {
        var name = node["name"]?.GetValue<string>() ?? "";
        var path = PathOf(parentPath, name);
        var nullable = node["nullable"]?.GetValue<bool>() ?? true;
        var typeName = node["type"]?.GetValue<string>()
            ?? throw Refuse(path, "it has no type");

        var children = new List<Field>();
        if (node["children"] is JsonArray arr)
            foreach (var item in arr)
                if (item != null) children.Add(ParseField(item, path));

        var arrowType = ParseArrowType(typeName, children, path);
        var meta = ParseMetadata(node["metadata"]);

        return meta?.Count > 0
            ? new Field(name, arrowType, nullable, meta)
            : new Field(name, arrowType, nullable);
    }

    private static InvalidOperationException Refuse(string path, string reason)
        => new($"Schema field '{path}': {reason}.");

    private static int Number(string part, string typeName, string path)
        => int.TryParse(part, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var n)
            ? n
            : throw Refuse(path, $"'{part}' in the type '{typeName}' is not a number");

    private static Field Only(List<Field> children, string typeName, string path)
        => children.Count == 1
            ? children[0]
            : throw Refuse(path, $"the type '{typeName}' names its element as one child field, and has {children.Count}");

    private static IArrowType ParseArrowType(string typeName, List<Field> children, string path)
    {
        var p = typeName.Split(':');
        switch (p[0])
        {
            case "decimal32" when p.Length == 3:
                return new Decimal32Type(Number(p[1], typeName, path), Number(p[2], typeName, path));
            case "decimal64" when p.Length == 3:
                return new Decimal64Type(Number(p[1], typeName, path), Number(p[2], typeName, path));
            case "decimal128" when p.Length == 3:
                return new Decimal128Type(Number(p[1], typeName, path), Number(p[2], typeName, path));
            case "decimal256" when p.Length == 3:
                return new Decimal256Type(Number(p[1], typeName, path), Number(p[2], typeName, path));
            case "fixedsizebinary" when p.Length == 2:
                return new FixedSizeBinaryType(Number(p[1], typeName, path));
            case "timestamp" when p.Length >= 2:
                // The zone may itself hold ':' ("America/New_York" never does, an offset zone can).
                return new TimestampType(ParseUnit(p[1], path), p.Length > 2 ? string.Join(":", p[2..]) : null);
            case "time32" when p.Length == 2:
                return new Time32Type(ParseUnit(p[1], path));
            case "time64" when p.Length == 2:
                return new Time64Type(ParseUnit(p[1], path));
            case "duration" when p.Length == 2:
                return ParseUnit(p[1], path) switch
                {
                    TimeUnit.Second => DurationType.Second,
                    TimeUnit.Millisecond => DurationType.Millisecond,
                    TimeUnit.Microsecond => DurationType.Microsecond,
                    _ => DurationType.Nanosecond
                };
            case "interval" when p.Length == 2:
                return p[1] switch
                {
                    "ym" => IntervalType.YearMonth,
                    "dt" => IntervalType.DayTime,
                    "mdn" => IntervalType.MonthDayNanosecond,
                    _ => throw Refuse(path, $"unknown interval unit '{p[1]}'")
                };
            case "dictionary" when p.Length is 2 or 3 && (p.Length == 2 || p[2] == "ordered"):
                var index = ParseArrowType(p[1], [], path);
                if (index is not (Int8Type or Int16Type or Int32Type or Int64Type or UInt8Type or UInt16Type or UInt32Type or UInt64Type))
                    throw Refuse(path, $"a dictionary is indexed by an integer, not '{p[1]}'");
                return new DictionaryType(index, Only(children, typeName, path).DataType, p.Length == 3);
            case "fixedsizelist" when p.Length == 2:
                return new FixedSizeListType(Only(children, typeName, path), Number(p[1], typeName, path));
            case "union" when p.Length == 3 && p[1] is "sparse" or "dense":
                var ids = p[2].Length == 0 ? [] : p[2].Split(',').Select(i => Number(i, typeName, path)).ToArray();
                return new UnionType(children, ids, p[1] == "sparse" ? UnionMode.Sparse : UnionMode.Dense);
        }

        return typeName switch
        {
            "bool" => BooleanType.Default,
            "int8" => Int8Type.Default,
            "int16" => Int16Type.Default,
            "int32" => Int32Type.Default,
            "int64" => Int64Type.Default,
            "uint8" => UInt8Type.Default,
            "uint16" => UInt16Type.Default,
            "uint32" => UInt32Type.Default,
            "uint64" => UInt64Type.Default,
            "float16" => HalfFloatType.Default,
            "float32" => FloatType.Default,
            "float64" => DoubleType.Default,
            "utf8" => StringType.Default,
            "largeutf8" => LargeStringType.Default,
            "stringview" => StringViewType.Default,
            "binary" => BinaryType.Default,
            "largebinary" => LargeBinaryType.Default,
            "binaryview" => BinaryViewType.Default,
            "date32" => Date32Type.Default,
            "date64" => Date64Type.Default,
            "null" => NullType.Default,
            "list" => new ListType(Only(children, typeName, path)),
            "largelist" => new LargeListType(Only(children, typeName, path)),
            "listview" => new ListViewType(Only(children, typeName, path)),
            "largelistview" => new LargeListViewType(Only(children, typeName, path)),
            "struct" => new StructType(children),
            "map" => Map(children, false, typeName, path),
            "map:sorted" => Map(children, true, typeName, path),
            "runendencoded" when children.Count == 2 => new RunEndEncodedType(children[0], children[1]),
            _ => throw Refuse(path, $"unknown type '{typeName}'")
        };
    }

    private static IArrowType Map(List<Field> children, bool keysSorted, string typeName, string path)
        => children.Count == 2
            ? new MapType(children[0], children[1], keysSorted)
            : throw Refuse(path, $"the type '{typeName}' names its key and its value as two child fields, and has {children.Count}");

    private static IReadOnlyDictionary<string, string>? ParseMetadata(JsonNode? node)
    {
        if (node is not JsonObject obj || obj.Count == 0) return null;
        return obj.ToDictionary(kv => kv.Key, kv => kv.Value?.GetValue<string>() ?? "");
    }

    // ── Helpers ──────────────────────────────────────────────────────────────

    private static string UnitStr(TimeUnit u, string path) => u switch
    {
        TimeUnit.Second => "s",
        TimeUnit.Millisecond => "ms",
        TimeUnit.Microsecond => "us",
        TimeUnit.Nanosecond => "ns",
        _ => throw new NotSupportedException($"Schema field '{path}': the time unit {u} has no spelling in a schema.")
    };

    private static string IntervalStr(IntervalUnit u, string path) => u switch
    {
        IntervalUnit.YearMonth => "ym",
        IntervalUnit.DayTime => "dt",
        IntervalUnit.MonthDayNanosecond => "mdn",
        _ => throw new NotSupportedException($"Schema field '{path}': the interval unit {u} has no spelling in a schema.")
    };

    private static TimeUnit ParseUnit(string s, string path) => s switch
    {
        "s" => TimeUnit.Second,
        "ms" => TimeUnit.Millisecond,
        "us" => TimeUnit.Microsecond,
        "ns" => TimeUnit.Nanosecond,
        _ => throw Refuse(path, $"unknown time unit '{s}'")
    };
}
