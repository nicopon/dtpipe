using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace DtPipe.Adapters.PostgreSQL;

public sealed partial class PostgreSqlDataWriter
{
    private async Task WriteRecordBatchDirectAsync(RecordBatch batch, CancellationToken ct)
    {
        var copySql = BuildCopySql(_quotedTargetTableName);
        _logger.LogDebug("Executing PostgreSQL Columnar Binary Import ({Rows} rows): {Sql}", batch.Length, copySql);
        await using var writer = await ((NpgsqlConnection)_connection!).BeginBinaryImportAsync(copySql, ct);
        WriteColumnarToCopy(writer, batch, ct);
        await writer.CompleteAsync(ct);
    }

    private void WriteColumnarToCopy(NpgsqlBinaryImporter writer, RecordBatch batch, CancellationToken ct = default)
    {
        // Every cell is of the type its target's column holds (TargetConversion). A decimal is read through the canonical
        // reading of its column, which refuses a cell no decimal holds naming the column: the array's own reading rounds it.
        var columns = _conversion!.Read(batch);
        var read = new Func<int, object?>?[columns.Count];
        for (int j = 0; j < read.Length; j++)
            read[j] = _columnTypes![j] == NpgsqlTypes.NpgsqlDbType.Numeric ? columns[j].Reader() : columns[j].Converted;

        for (int row = 0; row < batch.Length; row++)
        {
            ct.ThrowIfCancellationRequested();
            writer.StartRow();
            for (int j = 0; j < read.Length; j++)
            {
                if (columns[j].Array.IsNull(row))
                    writer.WriteNull();  // sync, no allocation
                else if (read[j] is { } cell)
                    WriteConverted(writer, cell(row), j);
                else
                    _arrowColumnWriters![j](columns[j].Array, row, writer);  // sync, zero-boxing
            }
        }
    }

    // A value of the column's type, a decimal without boxing it again.
    private void WriteConverted(NpgsqlBinaryImporter writer, object? value, int j)
    {
        switch (value)
        {
            case null:
                writer.WriteNull();
                return;
            case decimal number:
                writer.Write(number, _columnTypes![j]);
                return;
            case DateTime moment when _columnTypes![j] == NpgsqlTypes.NpgsqlDbType.Timestamp && moment.Kind != DateTimeKind.Unspecified:
                value = DateTime.SpecifyKind(moment, DateTimeKind.Unspecified);
                break;
            case DateTime { Kind: DateTimeKind.Unspecified } moment when _columnTypes![j] == NpgsqlTypes.NpgsqlDbType.TimestampTz:
                value = DateTime.SpecifyKind(moment, DateTimeKind.Utc);
                break;
        }
        writer.Write(value, _columnTypes![j]);
    }

    private string BuildCopySql(string tableName)
    {
        var sb = new StringBuilder();
        sb.Append($"COPY {tableName} (");
        for (int i = 0; i < _targetNames!.Length; i++)
        {
            if (i > 0) sb.Append(", ");
            sb.Append(_dialect.Quote(_targetNames[i]));
        }
        sb.Append(") FROM STDIN (FORMAT BINARY)");
        return sb.ToString();
    }

    // The writer of one target column; `sourceColumn` is the name the query gives its source, which a
    // refusal quotes.
    internal Action<IArrowArray, int, NpgsqlBinaryImporter> BuildNpgsqlColumnWriter(
        NpgsqlTypes.NpgsqlDbType npgsqlType, string sourceColumn) => npgsqlType switch
        {
            NpgsqlTypes.NpgsqlDbType.Boolean =>
                static (arr, row, w) => w.Write(((BooleanArray)arr).GetValue(row)!.Value, NpgsqlTypes.NpgsqlDbType.Boolean),

            NpgsqlTypes.NpgsqlDbType.Smallint =>
                static (arr, row, w) => w.Write(((Int16Array)arr).GetValue(row)!.Value, NpgsqlTypes.NpgsqlDbType.Smallint),

            NpgsqlTypes.NpgsqlDbType.Integer =>
                static (arr, row, w) => w.Write(((Int32Array)arr).GetValue(row)!.Value, NpgsqlTypes.NpgsqlDbType.Integer),

            NpgsqlTypes.NpgsqlDbType.Bigint =>
                static (arr, row, w) => w.Write(((Int64Array)arr).GetValue(row)!.Value, NpgsqlTypes.NpgsqlDbType.Bigint),

            NpgsqlTypes.NpgsqlDbType.Real =>
                static (arr, row, w) => w.Write(((FloatArray)arr).GetValue(row)!.Value, NpgsqlTypes.NpgsqlDbType.Real),

            NpgsqlTypes.NpgsqlDbType.Double =>
                static (arr, row, w) => w.Write(((DoubleArray)arr).GetValue(row)!.Value, NpgsqlTypes.NpgsqlDbType.Double),

            NpgsqlTypes.NpgsqlDbType.Text or NpgsqlTypes.NpgsqlDbType.Varchar
                or NpgsqlTypes.NpgsqlDbType.Char or NpgsqlTypes.NpgsqlDbType.Name =>
                (arr, row, w) => w.Write(((StringArray)arr).GetString(row)!, npgsqlType),

            NpgsqlTypes.NpgsqlDbType.Bytea =>
                static (arr, row, w) => w.Write(((BinaryArray)arr).GetBytes(row).ToArray(), NpgsqlTypes.NpgsqlDbType.Bytea),

            // DtPipe UUID convention: Binary(16) = RFC 4122 big-endian bytes
            // UUID: arrow.uuid extension uses FixedSizeBinaryType(16)
            NpgsqlTypes.NpgsqlDbType.Uuid =>
                static (arr, row, w) =>
                    w.Write(ArrowTypeMapper.FromArrowUuidBytes(((FixedSizeBinaryArray)arr).GetBytes(row)),
                        NpgsqlTypes.NpgsqlDbType.Uuid),

            NpgsqlTypes.NpgsqlDbType.Date =>
                static (arr, row, w) => w.Write(((Date32Array)arr).GetDateOnly(row) ?? default, NpgsqlTypes.NpgsqlDbType.Date),

            NpgsqlTypes.NpgsqlDbType.Timestamp =>
                static (arr, row, w) =>
                {
                    var dt = ((TimestampArray)arr).GetTimestamp(row)?.DateTime ?? default;
                    w.Write(DateTime.SpecifyKind(dt, DateTimeKind.Unspecified), NpgsqlTypes.NpgsqlDbType.Timestamp);
                }
            ,

            NpgsqlTypes.NpgsqlDbType.TimestampTz =>
                static (arr, row, w) =>
                {
                    var dt = ((TimestampArray)arr).GetTimestamp(row)?.DateTime ?? default;
                    w.Write(DateTime.SpecifyKind(dt, DateTimeKind.Utc), NpgsqlTypes.NpgsqlDbType.TimestampTz);
                }
            ,

            // Fallback: box through object (covers InternalChar, Oid, Money, etc.)
            _ => (arr, row, w) =>
            {
                var val = ReadNamed(arr, row, sourceColumn);
                if (val is null) w.WriteNull();
                else w.Write(val, npgsqlType);
            }
        };

    // A read with no field has no column to name: a value the array's type cannot hold is refused under the
    // source column's name.
    private static object? ReadNamed(IArrowArray array, int row, string sourceColumn)
    {
        try
        {
            return ArrowTypeMapper.GetValue(array, row);
        }
        catch (ArrowValueException fault) when (fault.Column.Length == 0)
        {
            throw new ArrowValueException(sourceColumn, fault.ArrowType, fault.CauseTypeName, fault.Record);
        }
    }
}
