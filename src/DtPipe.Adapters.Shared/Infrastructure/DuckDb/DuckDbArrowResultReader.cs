using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.C;
using DtPipe.Core.Infrastructure.Arrow;
using DuckDB.NET.Data;
using DuckDB.NET.Native;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace DtPipe.Adapters.Shared.Infrastructure.DuckDb;

/// <summary>
/// Reads a DuckDB query result through the Arrow C Data interface: the schema comes off the
/// prepared statement before execution, and chunks are fetched lazily and converted to
/// <see cref="RecordBatch"/> without ever passing through a row.
/// </summary>
/// <remarks>
/// <para>
/// Shared by the <c>duck:</c> reader and the <c>--sql</c> processor, which differ only in how
/// their connection was populated — the processor registers Arrow streams as scannable tables
/// first, the reader opens a database file. Everything after the connection is this class.
/// </para>
/// <para>
/// The batches it yields own memory DuckDB allocated, released by the C Data release callback
/// rather than by a <c>MemoryAllocator</c>. The ordinary ownership rule applies — the consumer
/// disposes what it receives — but the allocator-based test net cannot observe this path.
/// </para>
/// </remarks>
public sealed class DuckDbArrowResultReader : IDisposable
{
    private readonly DuckDBConnection _connection;
    private readonly string _query;
    private readonly ILogger _logger;

    private DuckDBPreparedStatement? _statement;
    private IntPtr _arrowOptions = IntPtr.Zero;

    /// <summary>The result schema, available after <see cref="Prepare"/> and before any row is read.</summary>
    public Schema? Schema { get; private set; }

    // What DuckDB hands over, an ENUM as a dictionary; the batches go on under Schema.
    private Schema? _nativeSchema;

    public DuckDbArrowResultReader(DuckDBConnection connection, string query, ILogger? logger = null)
    {
        _connection = connection;
        _query = query;
        _logger = logger ?? NullLogger.Instance;
    }

    /// <summary>
    /// Prepares the statement and reads its schema, which it returns. Must be called before
    /// <see cref="ReadRecordBatchesAsync"/>.
    /// </summary>
    /// <remarks>It binds the query, which may read files: a caller runs it under <see cref="InterruptibleCall"/>.</remarks>
    public Schema Prepare()
    {
        if (DuckDbArrowNative.DuckDBPrepare(_connection.NativeConnection, _query, out var stmt) != DuckDBState.Success)
        {
            var errPtr = DuckDbArrowNative.DuckDBPrepareError(stmt);
            var msg = errPtr != IntPtr.Zero ? Marshal.PtrToStringUTF8(errPtr) : "unknown error";
            stmt.Dispose();
            // The cause alone: a person reads a message's first line, and DuckDB's own text carries the line of the query and its caret.
            throw new InvalidOperationException($"DuckDB refused the query: {msg}");
        }
        _statement = stmt;

        // Arrow options carry the arrow_lossless_conversion flag, and serve both the schema
        // conversion and every chunk conversion afterwards.
        DuckDbArrowNative.DuckDBConnectionGetArrowOptions(_connection.NativeConnection, out _arrowOptions);
        _nativeSchema = InspectSchema();
        Schema = ArrowDictionaries.Decode(_nativeSchema);
        return Schema;
    }

    /// <summary>
    /// Sets the session flags the Arrow path depends on. Separate from <see cref="Prepare"/>
    /// because a caller may have its own session setup to interleave.
    /// </summary>
    public static async Task ApplyArrowSessionSettingsAsync(DuckDBConnection connection, CancellationToken ct = default)
    {
        using var cmd = connection.CreateCommand();
        // Export Arrow extension types faithfully (UUID -> FixedSizeBinary(16) + arrow.uuid).
        cmd.CommandText = "SET arrow_lossless_conversion = true";
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private unsafe Schema InspectSchema()
    {
        var count = DuckDbArrowNative.DuckDBPreparedStatementColumnCount(_statement!);
        if (count == 0)
            throw new InvalidOperationException("The query returns no column: a statement that yields no rows cannot be read.");

        var logicalTypes = new DuckDBLogicalType[count];
        var namePointers = new IntPtr[count];

        try
        {
            for (ulong i = 0; i < count; i++)
            {
                logicalTypes[i] = DuckDbArrowNative.DuckDBPreparedStatementColumnLogicalType(_statement!, i);
                namePointers[i] = DuckDbArrowNative.DuckDBPreparedStatementColumnName(_statement!, i);
            }

            // DangerousGetHandle is safe here: the handles outlive the fixed block.
            var rawTypes = System.Array.ConvertAll(logicalTypes, t => t.DangerousGetHandle());

            CArrowSchema ffiSchema = default;
            fixed (IntPtr* pTypes = rawTypes)
            fixed (IntPtr* pNames = namePointers)
            {
                var errData = DuckDbArrowNative.DuckDBToArrowSchema(
                    _arrowOptions, pTypes, (byte**)pNames, count, &ffiSchema);

                if (errData != IntPtr.Zero)
                {
                    var msg = Marshal.PtrToStringUTF8(DuckDbArrowNative.DuckDBErrorDataMessage(errData)) ?? "unknown error";
                    DuckDbArrowNative.DuckDBDestroyErrorData(ref errData);
                    throw new InvalidOperationException($"duckdb_to_arrow_schema failed: {msg}");
                }
            }

            return CArrowSchemaImporter.ImportSchema(&ffiSchema);
        }
        finally
        {
            foreach (var namePtr in namePointers)
                if (namePtr != IntPtr.Zero) DuckDbArrowNative.DuckDBFree(namePtr);

            foreach (var lt in logicalTypes)
                lt?.Dispose();
        }
    }

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        if (_statement is null)
            throw new InvalidOperationException("Call Prepare first.");

        await Task.Yield();

        // The execute runs the query up to its first rows, and a fetch up to the next ones: either lasts as long as the
        // query needs, and may read a channel of the run.
        Action interrupt = _connection.NativeConnection.Interrupt;
        var result = InterruptibleCall.Run(interrupt, ExecuteStreaming, ct);
        try
        {
            Func<RecordBatch?> fetch = () => NextBatch(result);
            while (InterruptibleCall.Run(interrupt, fetch, ct) is { } batch)
                yield return batch;
            // A stream the cancellation cut may read as the end of the rows.
            ct.ThrowIfCancellationRequested();
        }
        finally
        {
            DuckDbArrowNative.DuckDBDestroyResult(ref result);
        }
    }

    private DuckDBResult ExecuteStreaming()
    {
        if (DuckDbArrowNative.DuckDBExecutePreparedStreaming(_statement!, out var result) != DuckDBState.Success)
        {
            var errPtr = DuckDbArrowNative.DuckDBResultError(ref result);
            var msg = errPtr != IntPtr.Zero ? Marshal.PtrToStringUTF8(errPtr) : "unknown error";
            DuckDbArrowNative.DuckDBDestroyResult(ref result);
            throw new InvalidOperationException($"DuckDB streaming execute failed: {msg}");
        }

        if (!DuckDbArrowNative.DuckDBResultIsStreaming(result))
            _logger.LogDebug(
                "DuckDbArrowResultReader: optimizer chose materialized execution (non-streaming). " +
                "Result is correct but fully buffered in DuckDB memory before the first batch.");

        return result;
    }

    private RecordBatch? NextBatch(DuckDBResult result)
    {
        var batch = FetchAndConvertChunk(result);
        if (batch is null) ThrowIfStreamFailed(result);
        return batch;
    }

    // duckdb_fetch_chunk answers NULL both at the end of the rows and when the stream failed: only the
    // result tells them apart. Taking NULL for the end ends a failed query with exit 0 and part of its rows.
    private static void ThrowIfStreamFailed(DuckDBResult result)
    {
        var errPtr = DuckDbArrowNative.DuckDBResultError(ref result);
        if (errPtr != IntPtr.Zero)
            throw new InvalidOperationException($"DuckDB failed while streaming the result: {Marshal.PtrToStringUTF8(errPtr)}");
    }

    // duckdb_data_chunk_to_arrow copies buffer data, so the chunk is disposed immediately.
    private unsafe RecordBatch? FetchAndConvertChunk(DuckDBResult result)
    {
        using var chunk = DuckDbArrowNative.DuckDBFetchChunk(result);
        if (chunk.IsInvalid) return null;

        CArrowArray ffiArray = default;
        var errData = DuckDbArrowNative.DuckDBDataChunkToArrow(_arrowOptions, chunk, &ffiArray);
        if (errData != IntPtr.Zero)
        {
            var msg = Marshal.PtrToStringUTF8(DuckDbArrowNative.DuckDBErrorDataMessage(errData)) ?? "unknown error";
            DuckDbArrowNative.DuckDBDestroyErrorData(ref errData);
            throw new InvalidOperationException($"duckdb_data_chunk_to_arrow failed: {msg}");
        }

        return ArrowDictionaries.Decode(CArrowArrayImporter.ImportRecordBatch(&ffiArray, _nativeSchema!), Schema!);
    }

    public void Dispose()
    {
        if (_arrowOptions != IntPtr.Zero) DuckDbArrowNative.DuckDBDestroyArrowOptions(ref _arrowOptions);
        _statement?.Dispose();
        _statement = null;
    }
}
