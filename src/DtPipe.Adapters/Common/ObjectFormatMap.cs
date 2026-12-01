using System;
using System.Collections.Generic;
using System.Linq;

namespace DtPipe.Adapters.Common;

/// <summary>
/// Closed extension -> DuckDB function map for the DuckDB-backed S3 provider.
///
/// Deliberately a lookup and not a sniffer: the engine must never guess a format from content or
/// from adapter identity. An unknown extension is an error listing what is supported, which is
/// actionable, rather than a silent fallback that fails much later inside DuckDB.
/// </summary>
public static class ObjectFormatMap
{
    public sealed record FormatSpec(string ReadFunction, string CopyFormat);

    private static readonly Dictionary<string, FormatSpec> ByExtension = new(StringComparer.OrdinalIgnoreCase)
    {
        [".parquet"] = new("read_parquet", "PARQUET"),
        [".csv"] = new("read_csv", "CSV"),
        [".tsv"] = new("read_csv", "CSV"),
        [".json"] = new("read_json", "JSON"),
        [".jsonl"] = new("read_json", "JSON"),
        [".ndjson"] = new("read_json", "JSON"),
    };

    public static bool IsSupported(string extension) =>
        !string.IsNullOrEmpty(extension) && ByExtension.ContainsKey(extension);

    public static FormatSpec Resolve(ObjectUri uri)
        => Resolve(uri.Extension, uri.DuckDbUri);

    public static FormatSpec Resolve(string extension, string displayUri)
    {
        if (ByExtension.TryGetValue(extension, out var spec)) return spec;

        var known = string.Join(", ", ByExtension.Keys.OrderBy(k => k, StringComparer.Ordinal));
        var seen = string.IsNullOrEmpty(extension) ? "none" : extension;
        throw new InvalidOperationException(
            $"Cannot determine the format of '{displayUri}' (extension: {seen}). " +
            $"Object-storage locations are resolved by extension; supported: {known}.");
    }
}
