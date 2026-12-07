using System.Buffers;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// The JSON of a Delta log: a commit is newline-delimited, one action per line. A line ends with <c>\n</c> or with
/// the file, since writers differ on the last one.
/// </summary>
internal static class DeltaLogJson
{
    private static readonly JsonSerializerOptions Options = new()
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    /// <summary>
    /// A log is read by Delta engines, never embedded in HTML: a quote inside a string (the schema, the statistics) is
    /// written <c>\"</c> and a letter outside ASCII as itself, as Spark and delta-rs write them.
    /// </summary>
    internal static readonly JsonWriterOptions WriterOptions = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    /// <summary>The actions of a commit or of a JSON checkpoint, in file order.</summary>
    /// <exception cref="InvalidDataException">A line is not an action, or the file holds none: a commit always holds one.</exception>
    public static IReadOnlyList<DeltaAction> ReadActions(ReadOnlySpan<byte> utf8, string source)
    {
        var actions = new List<DeltaAction>();
        var line = 0;
        while (!utf8.IsEmpty)
        {
            line++;
            var end = utf8.IndexOf((byte)'\n');
            var text = end < 0 ? utf8 : utf8[..end];
            utf8 = end < 0 ? [] : utf8[(end + 1)..];

            text = text.TrimEnd((byte)'\r');
            if (text.Trim((byte)' ').IsEmpty) continue;
            actions.Add(ReadAction(text, source, line));
        }

        if (actions.Count == 0)
            throw new InvalidDataException($"Delta log file '{source}' holds no action.");
        return actions;
    }

    public static DeltaAction ReadAction(ReadOnlySpan<byte> utf8Line, string source, int line)
    {
        try
        {
            return JsonSerializer.Deserialize<DeltaAction>(utf8Line, Options)
                   ?? throw new InvalidDataException($"Delta log file '{source}', line {line}: null is not an action.");
        }
        catch (JsonException ex)
        {
            throw new InvalidDataException($"Delta log file '{source}', line {line}: not a Delta action ({ex.Message}).");
        }
    }

    /// <summary>The bytes of a commit: each action on its own line, each line ended by <c>\n</c>.</summary>
    public static byte[] WriteActions(IEnumerable<DeltaAction> actions)
    {
        var buffer = new ArrayBufferWriter<byte>();
        foreach (var action in actions)
        {
            using (var writer = new Utf8JsonWriter(buffer, WriterOptions))
                JsonSerializer.Serialize(writer, action, Options);
            buffer.Write("\n"u8);
        }
        return buffer.WrittenSpan.ToArray();
    }

    /// <summary>
    /// The content of <c>_delta_log/_last_checkpoint</c>, or null when it is not JSON: writers replace that file in
    /// place, so a reader can meet it half written, and it is only a hint the listing does without.
    /// </summary>
    public static DeltaLastCheckpoint? ReadLastCheckpoint(ReadOnlySpan<byte> utf8)
    {
        try
        {
            return JsonSerializer.Deserialize<DeltaLastCheckpoint>(utf8, Options);
        }
        catch (JsonException)
        {
            return null;
        }
    }
}

/// <summary>The fields of <c>_last_checkpoint</c> a replay reads.</summary>
internal sealed class DeltaLastCheckpoint
{
    [JsonPropertyName("version")] public long Version { get; init; }

    [JsonPropertyName("size")] public long? Size { get; init; }

    /// <summary>The number of parts of a multi-part checkpoint, absent for a checkpoint in one file.</summary>
    [JsonPropertyName("parts")] public int? Parts { get; init; }
}
