using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using System.Numerics;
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
/// reads both. A struct is an object, a map is an object of its keys, a list is an array. A decimal is read at every
/// width the file stores one in, since an engine that writes <c>stats_parsed</c> or <c>partitionValues_parsed</c>
/// stores a decimal column's statistics there.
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

        var column = new ColumnPath(store.Location, key);
        var buffer = new ArrayBufferWriter<byte>();
        using var writer = new Utf8JsonWriter(buffer);
        var row = 0;
        await foreach (var batch in reader.ReadAllAsync(cancellationToken: ct).ConfigureAwait(false))
        {
            using (batch)
            {
                for (var i = 0; i < batch.Length; i++)
                {
                    row++;
                    buffer.Clear();
                    writer.Reset(buffer);
                    WriteRow(writer, batch, i, column);
                    writer.Flush();
                    yield return DeltaLogJson.ReadAction(buffer.WrittenSpan, key, row);
                }
            }
        }
    }

    /// <summary>The JSON line each row of the checkpoint stands for, with its number, from 1.</summary>
    internal static async IAsyncEnumerable<(ReadOnlyMemory<byte> Line, int Row)> ReadLinesAsync(
        IDeltaStore store, string key, [EnumeratorCancellation] CancellationToken ct)
    {
        await using var stream = await store.OpenRead(key).OpenReadAsync(ct).ConfigureAwait(false);
        using var file = new StreamRandomAccessFile(stream);
        await using var reader = new ParquetFileReader(file, ownsFile: false, ReadOptions);

        var column = new ColumnPath(store.Location, key);
        var row = 0;
        await foreach (var batch in reader.ReadAllAsync(cancellationToken: ct).ConfigureAwait(false))
        {
            using (batch)
            {
                for (var i = 0; i < batch.Length; i++)
                {
                    row++;
                    var buffer = new ArrayBufferWriter<byte>();
                    using (var writer = new Utf8JsonWriter(buffer))
                        WriteRow(writer, batch, i, column);
                    yield return (buffer.WrittenMemory, row);
                }
            }
        }
    }

    // A row leaves out its null columns, which are the actions it is not.
    private static void WriteRow(Utf8JsonWriter writer, RecordBatch batch, int index, ColumnPath column)
    {
        var fields = batch.Schema.FieldsList;
        writer.WriteStartObject();
        for (var at = 0; at < fields.Count; at++)
        {
            var array = batch.Column(at);
            if (array.IsNull(index)) continue;
            writer.WritePropertyName(fields[at].Name);
            column.Enter(fields[at].Name);
            WriteValue(writer, array, index, column);
            column.Leave();
        }
        writer.WriteEndObject();
    }

    private static void WriteValue(Utf8JsonWriter writer, IArrowArray array, int index, ColumnPath column)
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
            case Decimal32Array or Decimal64Array or Decimal128Array or Decimal256Array: WriteDecimal(writer, array.Data, index); break;
            // JSON has no NaN nor infinity; a statistic can hold one, and no action field this model reads is a float.
            case DoubleArray n: WriteFloating(writer, n.GetValue(index)!.Value); break;
            case FloatArray n: WriteFloating(writer, n.GetValue(index)!.Value); break;
            case BinaryArray bytes: writer.WriteBase64StringValue(bytes.GetBytes(index)); break;
            case Date32Array date: writer.WriteStringValue(date.GetDateTime(index)!.Value.ToString("O")); break;
            case TimestampArray stamp: writer.WriteStringValue(stamp.GetTimestamp(index)!.Value.ToString("O")); break;
            // Before ListArray: a map derives from it.
            case MapArray map: WriteMap(writer, map, index, column); break;
            case ListArray list:
                writer.WriteStartArray();
                for (int at = list.ValueOffsets[index], end = list.ValueOffsets[index + 1]; at < end; at++)
                    WriteValue(writer, list.Values, at, column);
                writer.WriteEndArray();
                break;
            case StructArray row:
                writer.WriteStartObject();
                var members = ((StructType)row.Data.DataType).Fields;
                for (var member = 0; member < members.Count; member++)
                {
                    writer.WritePropertyName(members[member].Name);
                    column.Enter(members[member].Name);
                    WriteValue(writer, row.Fields[member], index, column);
                    column.Leave();
                }
                writer.WriteEndObject();
                break;
            default: throw column.NoJsonForm(array.Data.DataType);
        }
    }

    // A map keeps a null value, which is a value (a null partition).
    private static void WriteMap(Utf8JsonWriter writer, MapArray map, int index, ColumnPath column)
    {
        var keys = map.Keys;
        if (keys is not StringArray keyStrings)
            throw column.NoJsonForm(keys.Data.DataType);
        var values = map.Values;
        writer.WriteStartObject();
        for (int at = map.ValueOffsets[index], end = map.ValueOffsets[index + 1]; at < end; at++)
        {
            writer.WritePropertyName(keyStrings.GetString(at));
            WriteValue(writer, values, at, column);
        }
        writer.WriteEndObject();
    }

    private static void WriteFloating(Utf8JsonWriter writer, double value)
    {
        if (double.IsFinite(value)) writer.WriteNumberValue(value);
        else writer.WriteNullValue();
    }

    // A decimal is a JSON number written from its unscaled integer at its column's scale, so its value is exact at every
    // width, whatever precision its column declares: a System.Decimal rounds what lies past its 28 digits.
    private static void WriteDecimal(Utf8JsonWriter writer, ArrayData data, int index)
    {
        var (width, scale) = data.DataType switch
        {
            Decimal32Type d => (4, d.Scale),
            Decimal64Type d => (8, d.Scale),
            Decimal128Type d => (16, d.Scale),
            Decimal256Type d => (32, d.Scale),
            _ => throw new UnreachableException()
        };
        var unscaled = new BigInteger(data.Buffers[1].Span.Slice((data.Offset + index) * width, width), isUnsigned: false, isBigEndian: false);
        writer.WriteRawValue(DecimalText(unscaled, scale));
    }

    // unscaled × 10^-scale, exactly, with as many decimals as the scale: 1234567890 at scale 2 is 12345678.90.
    private static string DecimalText(BigInteger unscaled, int scale)
    {
        if (scale <= 0) return (unscaled * BigInteger.Pow(10, -scale)).ToString(CultureInfo.InvariantCulture);

        var digits = BigInteger.Abs(unscaled).ToString(CultureInfo.InvariantCulture).PadLeft(scale + 1, '0');
        return $"{(unscaled.Sign < 0 ? "-" : "")}{digits[..^scale]}.{digits[^scale..]}";
    }

    // The column a value stands in, for a refusal to name: a struct's member under its parent's name, a list's element
    // and a map's value under the list's or the map's.
    private sealed class ColumnPath(string location, string key)
    {
        private readonly List<string> _names = [];

        public void Enter(string name) => _names.Add(name);

        public void Leave() => _names.RemoveAt(_names.Count - 1);

        public NotSupportedException NoJsonForm(IArrowType type) => new(
            $"The Delta checkpoint '{key}' at '{location}' holds the column '{string.Join('.', _names)}' of type {type.Name}, which has no JSON form.");
    }
}
