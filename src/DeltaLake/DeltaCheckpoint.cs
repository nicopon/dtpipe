using System.Buffers;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Parquet;

namespace DeltaLake;

/// <summary>
/// Reads a Parquet checkpoint (a classic one, or one part of a multi-part one) into the actions of the JSON model,
/// batch by batch.
/// </summary>
/// <remarks>
/// The rows are read by the schema of the file and each is written as the JSON line it stands for. A class read
/// needs the class's nullability to match the file's to the definition level, and writers disagree on it: delta-rs
/// declares <c>add.path</c> and a list's elements required, Spark declares every field optional, so no one class
/// reads both. A struct is an object, a map is an object of its keys, a list is an array.
/// </remarks>
public static class DeltaCheckpoint
{
    private const int BatchRows = 8_192;

    private static readonly ParquetReadOptions ReadOptions = new() { BatchSize = BatchRows };

    public static async IAsyncEnumerable<DeltaAction> ReadAsync(IDeltaStore store, string key, [EnumeratorCancellation] CancellationToken ct)
    {
        await using var stream = await store.OpenRead(key).OpenReadAsync(ct).ConfigureAwait(false);
        using var file = new StreamRandomAccessFile(stream);
        await using var reader = new ParquetFileReader(file, ownsFile: false, ReadOptions);

        var row = 0;
        await foreach (var batch in reader.ReadAllAsync(cancellationToken: ct).ConfigureAwait(false))
        {
            using (batch)
            {
                var fields = batch.Schema.FieldsList;
                for (var i = 0; i < batch.Length; i++)
                {
                    row++;
                    var buffer = new ArrayBufferWriter<byte>();
                    using (var writer = new Utf8JsonWriter(buffer))
                    {
                        // A row leaves out its null columns, which are the actions it is not.
                        writer.WriteStartObject();
                        for (var column = 0; column < fields.Count; column++)
                        {
                            var array = batch.Column(column);
                            if (array.IsNull(i)) continue;
                            writer.WritePropertyName(fields[column].Name);
                            WriteValue(writer, array, i);
                        }
                        writer.WriteEndObject();
                    }
                    yield return DeltaLogJson.ReadAction(buffer.WrittenSpan, key, row);
                }
            }
        }
    }

    private static void WriteValue(Utf8JsonWriter writer, IArrowArray array, int index)
    {
        if (array.IsNull(index))
        {
            writer.WriteNullValue();
            return;
        }

        switch (array)
        {
            case StringArray text: writer.WriteStringValue(text.GetString(index)); break;
            case BooleanArray flag: writer.WriteBooleanValue(flag.GetValue(index)!.Value); break;
            case Int8Array n: writer.WriteNumberValue(n.GetValue(index)!.Value); break;
            case Int16Array n: writer.WriteNumberValue(n.GetValue(index)!.Value); break;
            case Int32Array n: writer.WriteNumberValue(n.GetValue(index)!.Value); break;
            case Int64Array n: writer.WriteNumberValue(n.GetValue(index)!.Value); break;
            case UInt8Array n: writer.WriteNumberValue(n.GetValue(index)!.Value); break;
            case UInt16Array n: writer.WriteNumberValue(n.GetValue(index)!.Value); break;
            case UInt32Array n: writer.WriteNumberValue(n.GetValue(index)!.Value); break;
            case UInt64Array n: writer.WriteNumberValue(n.GetValue(index)!.Value); break;
            case Decimal128Array n: writer.WriteNumberValue(n.GetValue(index)!.Value); break;
            // JSON has no NaN nor infinity; a statistic can hold one, and no action field this model reads is a float.
            case DoubleArray n: WriteFloating(writer, n.GetValue(index)!.Value); break;
            case FloatArray n: WriteFloating(writer, n.GetValue(index)!.Value); break;
            case BinaryArray bytes: writer.WriteBase64StringValue(bytes.GetBytes(index)); break;
            case Date32Array date: writer.WriteStringValue(date.GetDateTime(index)!.Value.ToString("O")); break;
            case TimestampArray stamp: writer.WriteStringValue(stamp.GetTimestamp(index)!.Value.ToString("O")); break;
            // Before ListArray: a map derives from it.
            case MapArray map: WriteMap(writer, map, index); break;
            case ListArray list:
                writer.WriteStartArray();
                for (int at = list.ValueOffsets[index], end = list.ValueOffsets[index + 1]; at < end; at++)
                    WriteValue(writer, list.Values, at);
                writer.WriteEndArray();
                break;
            case StructArray row:
                writer.WriteStartObject();
                var members = ((StructType)row.Data.DataType).Fields;
                for (var member = 0; member < members.Count; member++)
                {
                    writer.WritePropertyName(members[member].Name);
                    WriteValue(writer, row.Fields[member], index);
                }
                writer.WriteEndObject();
                break;
            default: throw new NotSupportedException($"A checkpoint column of type {array.Data.DataType.Name} has no JSON form.");
        }
    }

    // A map keeps a null value, which is a value (a null partition).
    private static void WriteMap(Utf8JsonWriter writer, MapArray map, int index)
    {
        var keys = map.Keys;
        var values = map.Values;
        writer.WriteStartObject();
        for (int at = map.ValueOffsets[index], end = map.ValueOffsets[index + 1]; at < end; at++)
        {
            writer.WritePropertyName(((StringArray)keys).GetString(at));
            WriteValue(writer, values, at);
        }
        writer.WriteEndObject();
    }

    private static void WriteFloating(Utf8JsonWriter writer, double value)
    {
        if (double.IsFinite(value)) writer.WriteNumberValue(value);
        else writer.WriteNullValue();
    }
}
