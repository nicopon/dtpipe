using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Adapters.Common;

/// <summary>The types a text reader gives its columns: those <c>--column-types</c> declares, and those a sample suggests.</summary>
internal static class TextColumnTypes
{
    /// <summary>
    /// The types of a <c>--column-types</c> option, "Name:type" entries between commas, by column. An entry that lacks either half, or
    /// whose type no hint names, is refused.
    /// </summary>
    internal static Dictionary<string, Type> Declared(string option)
    {
        var types = new Dictionary<string, Type>(StringComparer.OrdinalIgnoreCase);
        foreach (var entry in (option ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var halves = entry.Split(':', 2, StringSplitOptions.TrimEntries);
            if (halves[0].Length == 0)
                throw new InvalidOperationException($"--column-types holds '{entry}', which names no column: write 'Column:type'.");
            types[halves[0]] = TypeHelper.RequireTypeHint("--column-types", halves[0], halves.ElementAtOrDefault(1));
        }
        return types;
    }

    /// <summary>
    /// The hint of the narrowest type every one of <paramref name="samples"/> reads as, or null when they are text.
    /// <paramref name="readBool"/> is the parser of a boolean of a format that spells one its own way.
    /// </summary>
    internal static string? Infer(List<string> samples, Func<string, object?>? readBool = null)
    {
        if (samples.Count == 0) return null;

        readBool ??= TypedTextCell.ParserOf(typeof(bool))!;
        if (samples.TrueForAll(s => Guid.TryParse(s, out _))) return "uuid";
        if (samples.TrueForAll(s => TextNumber.TryReadInteger<int>(s, out _))) return "int32";
        if (samples.TrueForAll(s => TextNumber.TryReadInteger<long>(s, out _))) return "int64";
        if (TextNumber.InferHint(samples) is { } number) return number;
        if (samples.TrueForAll(s => !ReferenceEquals(readBool(s), TypedTextCell.Unreadable))) return "bool";
        return samples.TrueForAll(TypedTextCell.ReadsAsDate) ? "datetime" : null;
    }

    /// <summary>
    /// The field of a value of the sample, at its dot <paramref name="path"/>: the type <paramref name="typeOf"/> gives it, else a struct for
    /// named fields, a list of its first item for a list, whose items stand at its own path, and text for anything else.
    /// </summary>
    internal static Field FieldOf(string name, object? sample, string path, Func<string, object?, Type?> typeOf)
    {
        if (typeOf(path, sample) is { } type) return ArrowTypeMapper.GetField(name, type);
        return sample switch
        {
            Dictionary<string, object?> fields =>
                new Field(name, new StructType([.. fields.Select(field => FieldOf(field.Key, field.Value, $"{path}.{field.Key}", typeOf))]), true),
            List<object?> { Count: > 0 } items => new Field(name, new ListType(FieldOf("item", items[0], path, typeOf)), true),
            List<object?> => new Field(name, new ListType(StringType.Default), true),
            _ => ArrowTypeMapper.GetField(name, typeof(string)),
        };
    }
}
