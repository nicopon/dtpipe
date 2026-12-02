using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.Common;

/// <summary>
/// The one extension to format table of the object-storage adapters that read and write through
/// dtpipe's own readers and writers. Each entry names the options types of its reader and writer,
/// whether the reader produces columnar batches, and how to open each over a stream.
///
/// Deliberately a lookup and not a sniffer: an unknown extension is an error listing what is
/// supported, never a guess from content or from the adapter.
/// </summary>
internal sealed class ObjectFormat
{
    public required Type ReaderOptionsType { get; init; }

    public required Type WriterOptionsType { get; init; }

    /// <summary>Whether the reader produces columnar batches, which decides the glob concatenation.</summary>
    public required bool IsColumnar { get; init; }

    public required Func<ReaderInput, string, OptionsRegistry, IServiceProvider, IStreamReader> OpenReader { get; init; }

    public required Func<WriterOutput, string, OptionsRegistry, IDataWriter> OpenWriter { get; init; }
}

internal static class ObjectFormats
{
    private static readonly ObjectFormat Parquet = new()
    {
        ReaderOptionsType = typeof(ParquetReaderOptions),
        WriterOptionsType = typeof(ParquetWriterOptions),
        IsColumnar = true,
        OpenReader = (input, _, _, services) =>
            new ParquetStreamReader(input, services.GetService<ILogger<ParquetStreamReader>>()),
        OpenWriter = (output, _, _) => new ParquetDataWriter(output),
    };

    private static readonly ObjectFormat Csv = new()
    {
        ReaderOptionsType = typeof(CsvReaderOptions),
        WriterOptionsType = typeof(CsvWriterOptions),
        IsColumnar = false,
        OpenReader = (input, location, registry, services) =>
            new CsvStreamReader(
                input,
                CsvSeparator.Apply(location, registry.Get<CsvReaderOptions>()),
                services.GetService<ILogger<CsvStreamReader>>()),
        OpenWriter = (output, location, registry) =>
            new CsvDataWriter(output, CsvSeparator.Apply(location, registry.Get<CsvWriterOptions>())),
    };

    private static readonly ObjectFormat JsonL = new()
    {
        ReaderOptionsType = typeof(JsonLReaderOptions),
        WriterOptionsType = typeof(JsonLWriterOptions),
        IsColumnar = true,
        OpenReader = (input, _, registry, services) =>
            new JsonLStreamReader(
                input,
                registry.Get<JsonLReaderOptions>(),
                services.GetService<ILogger<JsonLStreamReader>>()),
        OpenWriter = (output, _, registry) => new JsonLDataWriter(output, registry.Get<JsonLWriterOptions>()),
    };

    private static readonly Dictionary<string, ObjectFormat> ByExtension = new(StringComparer.OrdinalIgnoreCase)
    {
        [".parquet"] = Parquet,
        [".csv"] = Csv,
        [".tsv"] = Csv,
        [".json"] = JsonL,
        [".jsonl"] = JsonL,
        [".ndjson"] = JsonL,
    };

    /// <summary>Every reader options type of the table, once each.</summary>
    public static IReadOnlyList<Type> AllReaderOptionTypes { get; } =
        ByExtension.Values.Select(f => f.ReaderOptionsType).Distinct().ToArray();

    /// <summary>Every writer options type of the table, once each.</summary>
    public static IReadOnlyList<Type> AllWriterOptionTypes { get; } =
        ByExtension.Values.Select(f => f.WriterOptionsType).Distinct().ToArray();

    /// <summary>The lower-case extension of a key's last segment, with its dot; empty when it has none.</summary>
    public static string ExtensionOf(string key)
    {
        var lastSegment = key[(key.LastIndexOf('/') + 1)..];
        var dot = lastSegment.LastIndexOf('.');
        return dot >= 0 ? lastSegment[dot..].ToLowerInvariant() : string.Empty;
    }

    public static bool IsSupported(string extension) =>
        !string.IsNullOrEmpty(extension) && ByExtension.ContainsKey(extension);

    public static bool TryGet(string extension, out ObjectFormat format)
    {
        if (!string.IsNullOrEmpty(extension) && ByExtension.TryGetValue(extension, out var found))
        {
            format = found;
            return true;
        }
        format = null!;
        return false;
    }

    public static ObjectFormat Get(string extension, string displayUri)
    {
        if (TryGet(extension, out var format)) return format;

        var known = string.Join(", ", ByExtension.Keys.OrderBy(k => k, StringComparer.Ordinal));
        var seen = string.IsNullOrEmpty(extension) ? "none" : extension;
        throw new InvalidOperationException(
            $"Cannot determine the format of '{displayUri}' (extension: {seen}). " +
            $"Object-storage locations are resolved by extension; supported: {known}.");
    }
}
