using System.Buffers;
using System.Collections;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Parquet;
using Parquet.Serialization;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// Reads a Parquet checkpoint (a classic one, or one part of a multi-part one) into the actions of the JSON model,
/// row group by row group.
/// </summary>
/// <remarks>
/// The rows are read untyped and each is written as the JSON line it stands for. A class read
/// (<c>ParquetSerializer.DeserializeAsync&lt;T&gt;</c>) needs the class's nullability to match the file's to the
/// definition level, and writers disagree on it: delta-rs declares <c>add.path</c> and a list's elements required,
/// Spark declares every field optional, so no one class reads both. Read untyped, a struct and a map are both a
/// dictionary, whose entries are reached through <see cref="IDictionary"/>, and a string inside one is a
/// <see cref="ReadOnlyMemory{T}"/> of chars.
/// </remarks>
internal static class DeltaCheckpoint
{
    public static async IAsyncEnumerable<DeltaAction> ReadAsync(IDeltaStore store, string key, [EnumeratorCancellation] CancellationToken ct)
    {
        await using var stream = await store.OpenRead(key).OpenReadAsync(ct).ConfigureAwait(false);

        int rowGroups;
        await using (var reader = await ParquetReader.CreateAsync(stream, leaveStreamOpen: true, cancellationToken: ct).ConfigureAwait(false))
            rowGroups = reader.RowGroupCount;

        var row = 0;
        for (var rowGroup = 0; rowGroup < rowGroups; rowGroup++)
        {
            var result = await ParquetSerializer.DeserializeUntypedAsync(stream, null, rowGroup, ct).ConfigureAwait(false);
            foreach (var values in result.Data)
            {
                row++;
                var buffer = new ArrayBufferWriter<byte>();
                using (var writer = new Utf8JsonWriter(buffer))
                    WriteObject(writer, values, skipNulls: true);
                yield return DeltaLogJson.ReadAction(buffer.WrittenSpan, key, row);
            }
        }
    }

    /// <summary>
    /// Writes a struct or a map. A row leaves out its null columns, which are the actions it is not; a map keeps a null
    /// value, which is a value (a null partition).
    /// </summary>
    private static void WriteObject(Utf8JsonWriter writer, IDictionary values, bool skipNulls)
    {
        writer.WriteStartObject();
        var entries = values.GetEnumerator();
        while (entries.MoveNext())
        {
            if (skipNulls && entries.Value is null) continue;
            writer.WritePropertyName(Text(entries.Key));
            WriteValue(writer, entries.Value);
        }
        writer.WriteEndObject();
    }

    private static void WriteValue(Utf8JsonWriter writer, object? value)
    {
        switch (value)
        {
            case null: writer.WriteNullValue(); break;
            case string s: writer.WriteStringValue(s); break;
            case ReadOnlyMemory<char> chars: writer.WriteStringValue(chars.Span); break;
            case bool b: writer.WriteBooleanValue(b); break;
            case int i: writer.WriteNumberValue(i); break;
            case long l: writer.WriteNumberValue(l); break;
            case short s16: writer.WriteNumberValue(s16); break;
            case sbyte s8: writer.WriteNumberValue(s8); break;
            case decimal m: writer.WriteNumberValue(m); break;
            // JSON has no NaN nor infinity; a statistic can hold one, and no action field this model reads is a float.
            case double d when double.IsFinite(d): writer.WriteNumberValue(d); break;
            case float f when float.IsFinite(f): writer.WriteNumberValue(f); break;
            case byte[] bytes: writer.WriteBase64StringValue(bytes); break;
            case IDictionary map: WriteObject(writer, map, skipNulls: false); break;
            case IEnumerable items:
                writer.WriteStartArray();
                foreach (var item in items) WriteValue(writer, item);
                writer.WriteEndArray();
                break;
            default: writer.WriteStringValue(Convert.ToString(value, CultureInfo.InvariantCulture)); break;
        }
    }

    private static string Text(object key) => key switch
    {
        string s => s,
        ReadOnlyMemory<char> chars => chars.ToString(),
        _ => Convert.ToString(key, CultureInfo.InvariantCulture) ?? ""
    };
}
