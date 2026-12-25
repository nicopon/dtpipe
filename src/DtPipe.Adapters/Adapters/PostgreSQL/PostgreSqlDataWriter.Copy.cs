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
        // A vendor's opaque column is stored as bytes but declared as the value its codec decodes:
        // it is read through its field, never by its storage type. A decimal column is read through the
        // canonical reading of its column, which refuses a cell no decimal holds naming the column: the
        // array's own reading rounds it.
        // A column of another type than its source's is read cell by cell and goes through the column's converter
        // (ColumnConverterFactory); the column writers below only read arrays of the column's own CLR type.
        var opaque = new Field?[_targetToSourceMap!.Length];
        var decimals = new Func<int, object?>?[opaque.Length];
        var judged = new Func<int, object?>?[opaque.Length];
        for (int j = 0; j < opaque.Length; j++)
        {
            var field = batch.Schema.GetFieldByIndex(_targetToSourceMap[j]);
            if (_judged![j])
                judged[j] = ArrowTypeMap.CompileValueReader(batch.Column(_targetToSourceMap[j]), field);
            else if (field.HasMetadata && field.Metadata.TryGetValue("ARROW:extension:name", out var ext) && ext == "arrow.opaque")
                opaque[j] = field;
            else if (_columnTypes![j] == NpgsqlTypes.NpgsqlDbType.Numeric && batch.Column(_targetToSourceMap[j]) is Decimal128Array decimalColumn)
                decimals[j] = ArrowTypeMap.CompileValueReader(decimalColumn, field);
        }

        for (int row = 0; row < batch.Length; row++)
        {
            ct.ThrowIfCancellationRequested();
            writer.StartRow();
            for (int j = 0; j < _targetToSourceMap.Length; j++)
            {
                var array = batch.Column(_targetToSourceMap[j]);
                if (array.IsNull(row))
                    writer.WriteNull();  // sync, no allocation
                else if (judged[j] is { } read)
                    WriteConverted(writer, _converters![j](read(row)), j);
                else if (opaque[j] is { } field)
                    writer.Write(ArrowTypeMapper.GetValueForField(array, field, row)!, _columnTypes![j]);
                else if (decimals[j] is { } readDecimal)
                    writer.Write((decimal)readDecimal(row)!, NpgsqlTypes.NpgsqlDbType.Numeric);
                else
                    _arrowColumnWriters![j](array, row, writer);  // sync, zero-boxing
            }
        }
    }

    // A value the column's converter gave, written as the column's type.
    private void WriteConverted(NpgsqlBinaryImporter writer, object? val, int j)
    {
        if (val is null || val == DBNull.Value)
        {
            writer.WriteNull();
            return;
        }

        if (val is DateTime dt)
        {
            var dbType = _columnTypes![j];
            if (dbType == NpgsqlTypes.NpgsqlDbType.Timestamp && dt.Kind != DateTimeKind.Unspecified)
                val = DateTime.SpecifyKind(dt, DateTimeKind.Unspecified);
            else if (dbType == NpgsqlTypes.NpgsqlDbType.TimestampTz && dt.Kind == DateTimeKind.Unspecified)
                val = DateTime.SpecifyKind(dt, DateTimeKind.Utc);
        }

        writer.Write(val, _columnTypes![j]);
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
            // A canonical bool8 is an int8 whose non-zero values mean true.
            NpgsqlTypes.NpgsqlDbType.Boolean =>
                static (arr, row, w) => w.Write(arr is Int8Array bool8 ? bool8.GetValue(row)!.Value != 0 : ((BooleanArray)arr).GetValue(row)!.Value, NpgsqlTypes.NpgsqlDbType.Boolean),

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

            // A Decimal128 column is read by WriteColumnarToCopy; any other array has no value the writer would pick.
            NpgsqlTypes.NpgsqlDbType.Numeric =>
                (arr, _, _) => throw new InvalidOperationException(
                    $"Column '{sourceColumn}' is numeric and the source sends {ArrowTypeMap.Spell(arr.Data.DataType)}, " +
                    "which the writer does not convert: convert it in the query to a decimal type."),

            NpgsqlTypes.NpgsqlDbType.Text or NpgsqlTypes.NpgsqlDbType.Varchar
                or NpgsqlTypes.NpgsqlDbType.Char or NpgsqlTypes.NpgsqlDbType.Name =>
                (arr, row, w) => w.Write(((StringArray)arr).GetString(row)!, npgsqlType),

            NpgsqlTypes.NpgsqlDbType.Bytea =>
                static (arr, row, w) => w.Write(
                    arr is FixedSizeBinaryArray f ? f.GetBytes(row).ToArray() : ((BinaryArray)arr).GetBytes(row).ToArray(),
                    NpgsqlTypes.NpgsqlDbType.Bytea),

            // DtPipe UUID convention: Binary(16) = RFC 4122 big-endian bytes
            // UUID: arrow.uuid extension uses FixedSizeBinaryType(16)
            NpgsqlTypes.NpgsqlDbType.Uuid =>
                static (arr, row, w) =>
                    w.Write(ArrowTypeMapper.FromArrowUuidBytes(((FixedSizeBinaryArray)arr).GetBytes(row)),
                        NpgsqlTypes.NpgsqlDbType.Uuid),

            NpgsqlTypes.NpgsqlDbType.Date =>
                static (arr, row, w) => w.Write(((Date32Array)arr).GetDateOnly(row) ?? default, NpgsqlTypes.NpgsqlDbType.Date),

            // A Date64 reads as a DateTime, as a timestamp with no zone does.
            NpgsqlTypes.NpgsqlDbType.Timestamp =>
                static (arr, row, w) =>
                {
                    var dt = arr is Date64Array d64
                        ? d64.GetDateTime(row) ?? default
                        : ((TimestampArray)arr).GetTimestamp(row)?.DateTime ?? default;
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
