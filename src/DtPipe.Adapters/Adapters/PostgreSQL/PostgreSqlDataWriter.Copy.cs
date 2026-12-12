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
    private async Task WriteBatchDirectAsync(IReadOnlyList<object?[]> rows, CancellationToken ct)
    {
        var copySql = BuildCopySql(_quotedTargetTableName);
        _logger.LogDebug("Executing PostgreSQL Binary Import: {Sql}", copySql);
        await using var writer = await ((NpgsqlConnection)_connection!).BeginBinaryImportAsync(copySql, ct);
        WriteRowsToCopy(writer, rows, ct);
        await writer.CompleteAsync(ct);
    }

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
        // A column the converter judges value by value (a text into a typed column, a binary number into an exact one, a
        // timestamp into a date) is read cell by cell and goes through the row path's converter, so a cell gets the
        // same answer with or without a step before the writer.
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

    private void WriteRowsToCopy(NpgsqlBinaryImporter writer, IReadOnlyList<object?[]> rows, CancellationToken ct = default)
    {
        foreach (var row in rows)
        {
            ct.ThrowIfCancellationRequested();
            writer.StartRow();
            for (int j = 0; j < _targetToSourceMap!.Length; j++)
                WriteConverted(writer, _converters![j](row[_targetToSourceMap[j]]), j);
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
                (arr, row, w) => throw ColumnMismatch(sourceColumn, "numeric", arr, null, "a decimal type"),

            NpgsqlTypes.NpgsqlDbType.Text or NpgsqlTypes.NpgsqlDbType.Varchar
                or NpgsqlTypes.NpgsqlDbType.Char or NpgsqlTypes.NpgsqlDbType.Name =>
                (arr, row, w) => w.Write(((StringArray)arr).GetString(row)!, npgsqlType),

            NpgsqlTypes.NpgsqlDbType.Bytea =>
                (arr, row, w) => w.Write(arr switch
                {
                    BinaryArray b => b.GetBytes(row).ToArray(),
                    FixedSizeBinaryArray f => f.GetBytes(row).ToArray(),
                    _ => throw ColumnMismatch(sourceColumn, "bytea", arr, null, "a binary type")
                }, NpgsqlTypes.NpgsqlDbType.Bytea),

            // DtPipe UUID convention: Binary(16) = RFC 4122 big-endian bytes
            // UUID: arrow.uuid extension uses FixedSizeBinaryType(16)
            NpgsqlTypes.NpgsqlDbType.Uuid =>
                static (arr, row, w) =>
                    w.Write(ArrowTypeMapper.FromArrowUuidBytes(((FixedSizeBinaryArray)arr).GetBytes(row)),
                        NpgsqlTypes.NpgsqlDbType.Uuid),

            NpgsqlTypes.NpgsqlDbType.Date =>
                (arr, row, w) =>
                {
                    var dt = arr switch
                    {
                        Date32Array d32 => d32.GetDateOnly(row) ?? default,
                        Date64Array d64 => d64.GetDateOnly(row) ?? default,
                        _ => throw ColumnMismatch(sourceColumn, "date", arr, "DATE", "a date type")
                    };
                    w.Write(dt, NpgsqlTypes.NpgsqlDbType.Date);
                }
            ,

            // Fix T19/T52: also handle Date64Array/Date32Array for Timestamp columns
            NpgsqlTypes.NpgsqlDbType.Timestamp =>
                (arr, row, w) =>
                {
                    var dt = arr switch
                    {
                        TimestampArray ts => ts.GetTimestamp(row)?.DateTime ?? default,
                        Date64Array d64 => d64.GetDateTime(row) ?? default,
                        Date32Array d32 => d32.GetDateTime(row) ?? default,
                        _ => throw ColumnMismatch(sourceColumn, "timestamp", arr, arr is StringArray ? "TIMESTAMP" : null, "a timestamp type")
                    };
                    w.Write(DateTime.SpecifyKind(dt, DateTimeKind.Unspecified), NpgsqlTypes.NpgsqlDbType.Timestamp);
                }
            ,

            NpgsqlTypes.NpgsqlDbType.TimestampTz =>
                (arr, row, w) =>
                {
                    var dt = arr switch
                    {
                        TimestampArray ts => ts.GetTimestamp(row)?.DateTime ?? default,
                        Date64Array d64 => d64.GetDateTime(row) ?? default,
                        Date32Array d32 => d32.GetDateTime(row) ?? default,
                        _ => throw ColumnMismatch(sourceColumn, "timestamptz", arr, arr is StringArray ? "TIMESTAMPTZ" : null, "a timestamp type")
                    };
                    var utc = dt.Kind == DateTimeKind.Unspecified
                        ? DateTime.SpecifyKind(dt, DateTimeKind.Utc)
                        : dt;
                    w.Write(utc, NpgsqlTypes.NpgsqlDbType.TimestampTz);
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

    // A column is written from the array types it has a rule for: any other array has no value the
    // writer would pick for it, and the conversion is the caller's to choose. `columnType` is the target
    // column as the message names it. `castType` is the type a cast of the source column reaches when
    // that cast is known to work for the received array; without it the message gives a hint that names
    // no dialect, `convertTo` being the kind of type to reach.
    private InvalidOperationException ColumnMismatch(
        string sourceColumn, string columnType, IArrowArray source, string? castType, string convertTo)
    {
        var advice = castType is null
            ? $"convert it in the query to {convertTo}"
            : $"cast it in the query, CAST({SqlIdentifierHelper.GetSafeIdentifier(_dialect, sourceColumn)} AS {castType})";
        return new InvalidOperationException(
            $"Column '{sourceColumn}' is {columnType} and the source sends {source.Data.DataType.Name}, " +
            $"which the writer does not convert: {advice}.");
    }
}
