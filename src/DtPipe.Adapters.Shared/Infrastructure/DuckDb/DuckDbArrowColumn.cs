using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.C;
using Apache.Arrow.Types;
using DtPipe.Core.Infrastructure.Readers;
using DuckDB.NET.Native;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace DtPipe.Adapters.Shared.Infrastructure.DuckDb;

/// <summary>
/// One Arrow column as DuckDB takes it: its field converted once, the DuckDB type that field reads as, and
/// slices of it referenced into a vector of that type, without a copy. Whatever hands Arrow to DuckDB goes
/// through it.
/// </summary>
/// <remarks>
/// One column at a time: DuckDB v1.5.6's <c>duckdb_data_chunk_from_arrow</c> allocates <c>owned_data</c>
/// inside its column loop while nulling <c>arrow_array->release</c> on column 0, so a multi-column call can
/// release the array before later columns are read.
/// </remarks>
public sealed unsafe class DuckDbArrowColumn : IDisposable
{
    /// <summary>DuckDB's <c>STANDARD_VECTOR_SIZE</c>: the most rows one slice holds.</summary>
    public const int VectorSize = 2048;

    private readonly DuckDBNativeConnection _connection;
    private readonly Schema _schema;
    private readonly ILogger _logger;
    private IntPtr _convertedSchema;
    // The last type of cells found to read as the field's, so a column of one type is judged once.
    private IArrowType? _alike;

    /// <exception cref="InvalidOperationException">DuckDB has no reading of the field's type.</exception>
    public DuckDbArrowColumn(DuckDBNativeConnection connection, Field field, ILogger? logger = null)
    {
        _connection = connection;
        _schema = new Schema([field], null);
        _logger = logger ?? NullLogger.Instance;
        _convertedSchema = ConvertSchema(connection, _schema);
        try
        {
            LogicalType = ResolveLogicalType(connection, _schema, _convertedSchema);
        }
        catch
        {
            DuckDbArrowNative.DuckDBDestroyArrowConvertedSchema(ref _convertedSchema);
            throw;
        }
    }

    /// <summary>The DuckDB type the field reads as.</summary>
    public DuckDBLogicalType LogicalType { get; }

    /// <summary>
    /// Makes the vector <paramref name="index"/> of <paramref name="chunk"/> reference
    /// <paramref name="cells"/>, at most <see cref="VectorSize"/> of them, and takes ownership of them: they
    /// are disposed when DuckDB releases the last vector on them, or here when DuckDB refuses them.
    /// </summary>
    /// <param name="cells">Cells of the field's own Arrow type: DuckDB reads their buffers by the field, and
    /// tells no other layout from it.</param>
    /// <param name="chunk">A chunk whose vector <paramref name="index"/> is of <see cref="LogicalType"/>:
    /// DuckDB ends the process on any other.</param>
    /// <param name="error">DuckDB's message when it refuses the cells. Returned, so a callback of DuckDB's,
    /// which no exception may leave, hands it on as it is.</param>
    public bool TryReference(IArrowArray cells, IntPtr chunk, ulong index, out string? error)
    {
        var field = _schema.FieldsList[0];
        var sent = cells.Data.DataType;
        if (!ReferenceEquals(sent, field.DataType) && !ReferenceEquals(sent, _alike))
        {
            if (!ReadsAlike(sent, field.DataType))
            {
                cells.Dispose();
                error = $"Column '{field.Name}' is announced as {ArrowTypeSignature.Of(field.DataType)} and its cells are "
                        + $"{ArrowTypeSignature.Of(sent)}, which DuckDB would read as other values: the branch sends the column in "
                        + "more than one type, as a --merge of branches that send it in two units does. Cast it to one type in each branch.";
                return false;
            }
            _alike = sent;
        }

        var batch = new RecordBatch(_schema, [cells], cells.Length);
        CArrowArray ffiArray = default;
        try
        {
            CArrowArrayExporter.ExportRecordBatch(batch, &ffiArray);
        }
        catch
        {
            batch.Dispose();
            throw;
        }

        CArrowArrayReleaseHook.Chain(&ffiArray, batch, _logger);

        var errData = DuckDbArrowNative.DuckDBDataChunkFromArrow(_connection, &ffiArray, _convertedSchema, out var tempChunk);
        if (errData != IntPtr.Zero)
        {
            CArrowArrayReleaseHook.ReleaseExportedIfUnclaimed(&ffiArray);
            error = ExtractAndDestroyError(errData);
            return false;
        }

        try
        {
            var source = DuckDbArrowNative.DuckDBDataChunkGetVector(tempChunk, 0);
            var target = DuckDbArrowNative.DuckDBDataChunkGetVector(chunk, index);
            DuckDbArrowNative.DuckDBVectorReferenceVector(target, source);
            error = null;
            return true;
        }
        finally
        {
            DuckDbArrowNative.DuckDBDestroyDataChunk(ref tempChunk);
        }
    }

    /// <summary>
    /// Whether DuckDB, reading cells of <paramref name="sent"/> by <paramref name="announced"/>, finds their own
    /// values: the same layout, unit and decimal scale. A zone moves no instant, a decimal's precision only
    /// bounds what the cells hold, and a text read as a binary of its width is the same bytes.
    /// </summary>
    public static bool ReadsAlike(IArrowType sent, IArrowType announced) => (sent, announced) switch
    {
        (StringType, BinaryType) or (LargeStringType, LargeBinaryType) or (StringViewType, BinaryViewType) => true,
        (TimestampType s, TimestampType a) => s.Unit == a.Unit,
        (Decimal128Type s, Decimal128Type a) => s.Scale == a.Scale,
        (Decimal256Type s, Decimal256Type a) => s.Scale == a.Scale,
        (MapType s, MapType a) => ReadsAlike(s.KeyField.DataType, a.KeyField.DataType) && ReadsAlike(s.ValueField.DataType, a.ValueField.DataType),
        (ListType s, ListType a) => ReadsAlike(s.ValueDataType, a.ValueDataType),
        (LargeListType s, LargeListType a) => ReadsAlike(s.ValueDataType, a.ValueDataType),
        (FixedSizeListType s, FixedSizeListType a) => s.ListSize == a.ListSize && ReadsAlike(s.ValueDataType, a.ValueDataType),
        (StructType s, StructType a) => s.Fields.Count == a.Fields.Count
                                        && s.Fields.Zip(a.Fields).All(pair => ReadsAlike(pair.First.DataType, pair.Second.DataType)),
        _ => ArrowTypeSignature.Of(sent) == ArrowTypeSignature.Of(announced),
    };

    /// <summary>Frees the converted field and <see cref="LogicalType"/>, once no chunk holds a slice any more.</summary>
    public void Dispose()
    {
        if (_convertedSchema != IntPtr.Zero)
            DuckDbArrowNative.DuckDBDestroyArrowConvertedSchema(ref _convertedSchema);
        LogicalType.Dispose();
    }

    private static IntPtr ConvertSchema(DuckDBNativeConnection connection, Schema schema)
    {
        CArrowSchema ffiSchema = default;
        CArrowSchemaExporter.ExportSchema(schema, &ffiSchema);
        try
        {
            ThrowIfError(DuckDbArrowNative.DuckDBSchemaFromArrow(connection, &ffiSchema, out var converted), "duckdb_schema_from_arrow");
            return converted;
        }
        finally
        {
            // Release exporter's native schema allocations without requiring DuckDB ownership transfer.
            CArrowSchemaImporter.ImportSchema(&ffiSchema);
        }
    }

    // DuckDB tells the type a converted field reads as only on a vector: a chunk of no row gives one.
    private static DuckDBLogicalType ResolveLogicalType(DuckDBNativeConnection connection, Schema schema, IntPtr convertedSchema)
    {
        using var emptyArray = EmptyArrowArrayFactory.CreateEmpty(schema.FieldsList[0].DataType);
        using var emptyBatch = new RecordBatch(schema, [emptyArray], 0);
        CArrowArray ffiArray = default;
        CArrowArrayExporter.ExportRecordBatch(emptyBatch, &ffiArray);

        IntPtr chunk = IntPtr.Zero;
        try
        {
            ThrowIfError(DuckDbArrowNative.DuckDBDataChunkFromArrow(connection, &ffiArray, convertedSchema, out chunk), "duckdb_data_chunk_from_arrow");
            return NativeMethods.Vectors.DuckDBVectorGetColumnType(DuckDbArrowNative.DuckDBDataChunkGetVector(chunk, 0));
        }
        finally
        {
            if (chunk != IntPtr.Zero)
                DuckDbArrowNative.DuckDBDestroyDataChunk(ref chunk);
            CArrowArrayReleaseHook.ReleaseExportedIfUnclaimed(&ffiArray);
        }
    }

    private static void ThrowIfError(IntPtr errData, string apiName)
    {
        if (errData == IntPtr.Zero) return;
        throw new InvalidOperationException($"{apiName} failed: {ExtractAndDestroyError(errData)}");
    }

    private static string ExtractAndDestroyError(IntPtr errData)
    {
        var msg = Marshal.PtrToStringUTF8(DuckDbArrowNative.DuckDBErrorDataMessage(errData)) ?? "unknown error";
        DuckDbArrowNative.DuckDBDestroyErrorData(ref errData);
        return msg;
    }
}
