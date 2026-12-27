using Apache.Arrow;
using DtPipe.Core.Infrastructure.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;

using DtPipe.Adapters.Common;
using DtPipe.Core.Helpers;

namespace DtPipe.Adapters.Xml;

/// <summary>
/// F15 — static type-inference helpers extracted from XmlStreamReader.
/// </summary>
internal static class XmlTypeInferrer
{
    /// <summary>
    /// What a hint names, read off <see cref="ArrowTypeMap"/>: a second table here lost the zone of a
    /// <c>datetimeoffset</c> and the extension of a <c>uuid</c>, and named a zoned timestamp for a
    /// <c>datetime</c>.
    /// </summary>
    internal static ArrowTypeResult ResolveHintToLogicalType(string hint)
        => LogicalTypeOf(ResolveHintToClrType(hint) ?? typeof(string));

    internal static ArrowTypeResult LogicalTypeOf(Type clrType) => ArrowTypeMapper.GetLogicalType(clrType);

    internal static Dictionary<string, Type> ParseColumnTypesOption(string spec)
    {
        var result = new Dictionary<string, Type>(StringComparer.OrdinalIgnoreCase);
        if (string.IsNullOrWhiteSpace(spec)) return result;

        foreach (var entry in spec.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var idx = entry.IndexOf(':');
            if (idx <= 0) continue;
            var name = entry[..idx].Trim();
            var typeName = entry[(idx + 1)..].Trim();
            result[name] = TypeHelper.RequireTypeHint("--column-types", name, typeName);
        }
        return result;
    }
    /// <summary>A nullable field carrying the mapping's metadata: a UUID's extension, a decimal's undeclared mark.</summary>
    internal static Field FieldFor(string name, ArrowTypeResult logical) => ArrowTypeMap.GetField(name, logical);

    internal static Type? ResolveHintToClrType(string hint) => TypeHelper.ParseTypeHint(hint);
    /// <summary>
    /// Adds the parser of each column of <paramref name="types"/>, keyed by its dot path, keeping any
    /// the map already holds: a declared type wins over an inferred one. A string column has none: its
    /// text stays text. Every other one reads a non-empty cell under <see cref="TypedTextCell"/>'s rule.
    /// </summary>
    internal static void AddColumnParsers(Dictionary<string, XmlTypedColumn> parsers, IEnumerable<KeyValuePair<string, Type>> types, int? sampledRows)
    {
        foreach (var kvp in types)
        {
            if (!parsers.ContainsKey(kvp.Key) && TypedTextCell.ParserOf(kvp.Value) is { } parser)
                parsers[kvp.Key] = new XmlTypedColumn(parser, kvp.Value, sampledRows);
        }
    }

    /// <summary>
    /// The same for the fields of a schema at every depth, whose decimals read at the width it declares: a field of a struct has
    /// its dot path, and the elements of a list the path of the list, since a repeated element has one.
    /// </summary>
    internal static void AddColumnParsers(Dictionary<string, XmlTypedColumn> parsers, IEnumerable<Field> fields, string under = "")
    {
        foreach (var field in fields)
        {
            var path = under + field.Name;
            var cell = field;
            while (cell.DataType is ListType list) cell = list.ValueField;
            if (cell.DataType is StructType structure)
            {
                AddColumnParsers(parsers, structure.Fields, path + ".");
                continue;
            }

            var type = ArrowTypeMapper.GetClrTypeFromField(cell);
            if (!parsers.ContainsKey(path) && TypedTextCell.ParserOf(type, DecimalWidth.Of(cell)) is { } parser)
                parsers[path] = new XmlTypedColumn(parser, type, null);
        }
    }
    internal static string? InferTypeHint(List<string> samples)
    {
        if (samples.Count == 0) return null;

        bool allMatch(Func<string, bool> test) => samples.All(test);

        if (allMatch(s => Guid.TryParse(s, out _))) return "uuid";

        if (allMatch(s => TextNumber.TryReadInteger<long>(s, out _)))
        {
            return samples.All(s => TextNumber.TryReadInteger<int>(s, out _)) ? "int32" : "int64";
        }

        if (TextNumber.InferHint(samples) is { } number) return number;

        if (allMatch(s => bool.TryParse(s, out _) || s.ToLowerInvariant() is "0" or "1" or "yes" or "no" or "true" or "false")) return "bool";

        if (allMatch(TypedTextCell.ReadsAsDate)) return "datetime";

        return null;
    }
}

/// <summary>
/// How a typed XML column reads its text: its parser, its type, and the sample the type was inferred
/// from, null when the type was declared.
/// </summary>
internal sealed record XmlTypedColumn(Func<string, object?> Parser, Type Type, int? SampledRows);
