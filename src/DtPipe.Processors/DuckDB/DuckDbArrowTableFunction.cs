using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Channels;
using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure.DuckDb;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DuckDB.NET.Native;
using Microsoft.Extensions.Logging;

namespace DtPipe.Processors.DuckDB;

/// <summary>
/// Registers an Arrow source (--from channel or --ref batch list) as a DuckDB table function
/// backed by <c>duckdb_schema_from_arrow</c> / <c>duckdb_data_chunk_from_arrow</c>, exposing native
/// projection pushdown and deterministic slice release without EXPLAIN inspection or SQL rewriting.
/// </summary>
internal sealed unsafe class DuckDbArrowTableSource : IDisposable
{
    // The column identifiers DuckDB reserves past any column: COLUMN_IDENTIFIER_ROW_ID and
    // COLUMN_IDENTIFIER_EMPTY. It passes them only to a table function that declares virtual columns, and
    // this one declares none: a scan that reads no column (COUNT(*)) is given column 0.
    private const ulong ColumnIdentifierRowId = ulong.MaxValue;
    private const ulong ColumnIdentifierEmpty = ulong.MaxValue - 1;

    // The --from stream's estimate: far above any --ref, which is held whole in memory. A stream declared
    // without one is estimated at one row, so DuckDB builds every hash join on it and holds the whole stream
    // before its first row out.
    private const ulong StreamCardinalityEstimate = 1UL << 40;

    private readonly DuckDBNativeConnection _connection;
    private readonly string _alias;
    private readonly bool _isRef;
    private readonly string[] _fieldNames;
    private readonly DuckDbArrowColumn[] _columns;
    private readonly IReadOnlyList<RecordBatch>? _refBatches;
    private readonly ulong _refTotalRows;
    private readonly ChannelReader<RecordBatch>? _channelReader;
    private readonly CancellationToken _ct;

    private GCHandle _selfHandle;
    private volatile bool _inPrepare;
    private int _activePrepareBinds;
    private int _initCount;
    private volatile bool _refBatchesDisposed;
    private bool _disposed;

    private DuckDbArrowTableSource(
        DuckDBNativeConnection connection,
        string alias,
        Schema sourceSchema,
        IReadOnlyList<RecordBatch>? refBatches,
        ChannelReader<RecordBatch>? channelReader,
        CancellationToken ct,
        ILogger? logger)
    {
        _connection = connection;
        _alias = alias;
        _isRef = refBatches is not null;
        _refBatches = refBatches;
        _channelReader = channelReader;
        _ct = ct;

        if (refBatches is not null)
        {
            long rows = 0;
            for (var i = 0; i < refBatches.Count; i++) rows += refBatches[i].Length;
            _refTotalRows = (ulong)rows;
        }

        var count = sourceSchema.FieldsList.Count;
        _fieldNames = new string[count];
        _columns = new DuckDbArrowColumn[count];

        try
        {
            for (var i = 0; i < count; i++)
            {
                var field = sourceSchema.FieldsList[i];
                _fieldNames[i] = field.Name;
                _columns[i] = new DuckDbArrowColumn(connection, field, logger);
            }

            _selfHandle = GCHandle.Alloc(this);
        }
        catch
        {
            DisposeNativeResources();
            throw;
        }
    }

    public static DuckDbArrowTableSource RegisterRef(
        DuckDBNativeConnection connection,
        string functionName,
        string alias,
        Schema schema,
        IReadOnlyList<RecordBatch> batches,
        ILogger? logger = null)
    {
        var source = new DuckDbArrowTableSource(connection, alias, schema, batches, channelReader: null, CancellationToken.None, logger);
        try
        {
            source.Register(functionName);
            return source;
        }
        catch
        {
            source.Dispose();
            throw;
        }
    }

    public static DuckDbArrowTableSource RegisterStream(
        DuckDBNativeConnection connection,
        string functionName,
        string alias,
        Schema schema,
        ChannelReader<RecordBatch> reader,
        CancellationToken ct,
        ILogger? logger = null)
    {
        var source = new DuckDbArrowTableSource(connection, alias, schema, refBatches: null, reader, ct, logger);
        try
        {
            source.Register(functionName);
            return source;
        }
        catch
        {
            source.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Scopes prepare-time bind counting on a streaming (--from) source so duplicate query references
    /// fail during Prepare without rejecting DuckDB's post-prepare rebinds (e.g. read_parquet).
    /// </summary>
    public void BeginPrepare() => _inPrepare = true;

    public void EndPrepare() => _inPrepare = false;

    private void Register(string functionName)
    {
        var tf = NativeMethods.TableFunction.DuckDBCreateTableFunction();
        try
        {
            NativeMethods.TableFunction.DuckDBTableFunctionSetName(tf, functionName);
            NativeMethods.TableFunction.DuckDBTableFunctionSupportsProjectionPushdown(tf, true);
            NativeMethods.TableFunction.DuckDBTableFunctionSetExtraInfo(tf, GCHandle.ToIntPtr(_selfHandle), null);
            NativeMethods.TableFunction.DuckDBTableFunctionSetBind(tf, &BindCallback);
            NativeMethods.TableFunction.DuckDBTableFunctionSetInit(tf, &InitCallback);
            NativeMethods.TableFunction.DuckDBTableFunctionSetFunction(tf, &ExecCallback);

            if (NativeMethods.TableFunction.DuckDBRegisterTableFunction(_connection, tf) != DuckDBState.Success)
                throw new InvalidOperationException($"Failed to register DuckDB table function '{functionName}' for '{_alias}'.");
        }
        finally
        {
            NativeMethods.TableFunction.DuckDBDestroyTableFunction(ref tf);
        }
    }

    private static string ScannedMoreThanOnceMessage(string alias)
        => $"DuckDBSqlProcessor: the plan scans '{alias}' more than once, and a source is a stream a scan reads to its end: a second scan would find nothing. Read '{alias}' once in a CTE (WITH c AS MATERIALIZED (SELECT * FROM {alias}) ...) and select from that.";

    private static string UnknownColumnMessage(string alias, ulong columnId, int columnCount)
        => $"DuckDBSqlProcessor: the plan asks '{alias}' for column {columnId}, and '{alias}' has {columnCount} columns: a scan cannot fill a column its source does not have.";

    /// <summary>Whether <paramref name="columnId"/> is an identifier DuckDB reserves rather than a column.</summary>
    internal static bool IsReservedColumnId(ulong columnId)
        => columnId is ColumnIdentifierRowId or ColumnIdentifierEmpty;

    /// <summary>
    /// The refusal of a projection that names a column the source does not have, naming the source; null
    /// when each identifier is one of its <paramref name="columnCount"/> columns or a reserved one.
    /// </summary>
    internal static string? UnknownColumnError(string alias, IReadOnlyList<ulong> columnIds, int columnCount)
    {
        foreach (var columnId in columnIds)
        {
            if (columnId >= (ulong)columnCount && !IsReservedColumnId(columnId))
                return UnknownColumnMessage(alias, columnId, columnCount);
        }
        return null;
    }

    // ── Unmanaged callbacks (never let managed exceptions unwind across native frames) ──

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void BindCallback(IntPtr info)
    {
        try
        {
            var extraPtr = NativeMethods.TableFunction.DuckDBBindGetExtraInfo(info);
            var source = (DuckDbArrowTableSource)GCHandle.FromIntPtr(extraPtr).Target!;

            if (!source._isRef && source._inPrepare)
            {
                if (Interlocked.Increment(ref source._activePrepareBinds) > 1)
                {
                    Interlocked.Decrement(ref source._activePrepareBinds);
                    NativeMethods.TableFunction.DuckDBBindSetError(info, ScannedMoreThanOnceMessage(source._alias));
                    return;
                }

                // If DuckDB unwinds a failed bind attempt (e.g. extension auto-load in OnPlanningError),
                // ReleasePrepareBind decrements _activePrepareBinds before the retry binds again.
                var bindHandle = GCHandle.Alloc(source);
                NativeMethods.TableFunction.DuckDBBindSetBindData(info, GCHandle.ToIntPtr(bindHandle), &ReleasePrepareBind);
            }

            for (var i = 0; i < source._fieldNames.Length; i++)
                NativeMethods.TableFunction.DuckDBBindAddResultColumn(info, source._fieldNames[i], source._columns[i].LogicalType);

            if (source._isRef)
                NativeMethods.TableFunction.DuckDBBindSetCardinality(info, source._refTotalRows, isExact: true);
            else
                NativeMethods.TableFunction.DuckDBBindSetCardinality(info, StreamCardinalityEstimate, isExact: false);
        }
        catch (Exception ex)
        {
            NativeMethods.TableFunction.DuckDBBindSetError(info, ex.Message);
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void ReleasePrepareBind(IntPtr ptr)
    {
        if (ptr == IntPtr.Zero) return;
        var handle = GCHandle.FromIntPtr(ptr);
        if (handle.Target is DuckDbArrowTableSource source)
            Interlocked.Decrement(ref source._activePrepareBinds);
        handle.Free();
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void InitCallback(IntPtr info)
    {
        try
        {
            var extraPtr = NativeMethods.TableFunction.DuckDBInitGetExtraInfo(info);
            var source = (DuckDbArrowTableSource)GCHandle.FromIntPtr(extraPtr).Target!;

            if (!source._isRef && Interlocked.Increment(ref source._initCount) > 1)
            {
                NativeMethods.TableFunction.DuckDBInitSetError(info, ScannedMoreThanOnceMessage(source._alias));
                return;
            }

            var colCount = (int)NativeMethods.TableFunction.DuckDBInitGetColumnCount(info);
            var colIds = new ulong[colCount];
            for (var i = 0; i < colCount; i++)
                colIds[i] = NativeMethods.TableFunction.DuckDBInitGetColumnIndex(info, (ulong)i);

            // Judged once per scan, before the source gives a row.
            var unknownColumn = UnknownColumnError(source._alias, colIds, source._fieldNames.Length);
            if (unknownColumn is not null)
            {
                NativeMethods.TableFunction.DuckDBInitSetError(info, unknownColumn);
                return;
            }

            var state = new ScanState(colIds);
            var stateHandle = GCHandle.Alloc(state);
            NativeMethods.TableFunction.DuckDBInitSetInitData(info, GCHandle.ToIntPtr(stateHandle), &DestroyScanState);
        }
        catch (Exception ex)
        {
            NativeMethods.TableFunction.DuckDBInitSetError(info, ex.Message);
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void DestroyScanState(IntPtr ptr)
    {
        if (ptr == IntPtr.Zero) return;
        var handle = GCHandle.FromIntPtr(ptr);
        if (handle.Target is ScanState state)
            state.Dispose();
        handle.Free();
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void ExecCallback(IntPtr info, IntPtr output)
    {
        try
        {
            var extraPtr = NativeMethods.TableFunction.DuckDBFunctionGetExtraInfo(info);
            var initPtr = NativeMethods.TableFunction.DuckDBFunctionGetInitData(info);
            var source = (DuckDbArrowTableSource)GCHandle.FromIntPtr(extraPtr).Target!;
            var state = (ScanState)GCHandle.FromIntPtr(initPtr).Target!;

            var batch = source.AcquireCurrentBatch(state);
            if (batch is null)
            {
                DuckDbArrowNative.DuckDBDataChunkSetSize(output, 0);
                return;
            }

            var remaining = batch.Length - state.RowOffset;
            var sliceLen = Math.Min(DuckDbArrowColumn.VectorSize, remaining);
            var isWholeBatch = state.RowOffset == 0 && sliceLen == batch.Length;

            using var sliceBatch = isWholeBatch ? null : batch.SliceShared(state.RowOffset, sliceLen);
            var activeBatch = sliceBatch ?? batch;

            try
            {
                var projIds = state.ProjectedColumnIds;
                for (var k = 0; k < projIds.Length; k++)
                {
                    // A reserved identifier names nothing to read; Init refused every other one past the
                    // source's columns.
                    var colId = projIds[k];
                    if (IsReservedColumnId(colId))
                        continue;

                    var colIdx = (int)colId;
                    // A batch whose schema is not its arrays is refused before DuckDB reads a buffer; TryReference then
                    // judges the cells against what the branch announced.
                    DeclaredTypeGuard.Check(activeBatch.Schema.FieldsList[colIdx], activeBatch.Column(colIdx), $"the branch '{source._alias}'");
                    var retained = ArrowOwnership.RetainArray(activeBatch.Column(colIdx));
                    if (!source._columns[colIdx].TryReference(retained, output, (ulong)k, out var errorMsg))
                    {
                        NativeMethods.TableFunction.DuckDBFunctionSetError(info, errorMsg!);
                        return;
                    }
                }
            }
            finally
            {
                state.RowOffset += sliceLen;
                if (state.RowOffset >= batch.Length)
                    state.AdvancePastCurrentBatch(!source._isRef);
            }

            DuckDbArrowNative.DuckDBDataChunkSetSize(output, (ulong)sliceLen);
        }
        catch (OperationCanceledException)
        {
            NativeMethods.TableFunction.DuckDBFunctionSetError(info, "Cancelled");
        }
        catch (Exception ex)
        {
            NativeMethods.TableFunction.DuckDBFunctionSetError(info, ex.Message);
        }
    }

    private RecordBatch? AcquireCurrentBatch(ScanState state)
    {
        if (_isRef)
        {
            if (_refBatchesDisposed)
                return null;

            while (state.RefBatchIndex < _refBatches!.Count)
            {
                var current = _refBatches[state.RefBatchIndex];
                if (state.RowOffset < current.Length)
                    return current;
                state.RefBatchIndex++;
                state.RowOffset = 0;
            }
            return null;
        }

        while (state.StreamCurrentBatch is null || state.RowOffset >= state.StreamCurrentBatch.Length)
        {
            state.StreamCurrentBatch?.Dispose();
            state.StreamCurrentBatch = null;
            state.RowOffset = 0;

            if (!_channelReader!.TryRead(out var next))
            {
                if (!_channelReader.WaitToReadAsync(_ct).AsTask().GetAwaiter().GetResult())
                    return null;
                if (!_channelReader.TryRead(out next))
                    continue;
            }

            if (next.Length == 0)
            {
                next.Dispose();
                continue;
            }

            state.StreamCurrentBatch = next;
        }

        return state.StreamCurrentBatch;
    }

    /// <summary>
    /// Disposes the in-memory <c>--ref</c> Arrow batches after they have been materialized into a
    /// DuckDB <c>TEMP TABLE</c>, keeping the table function registration alive until connection close.
    /// </summary>
    public void ReleaseRefBatches()
    {
        if (!_isRef || _refBatchesDisposed || _refBatches is null)
            return;

        _refBatchesDisposed = true;
        foreach (var batch in _refBatches)
            batch.Dispose();
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        if (_selfHandle.IsAllocated)
            _selfHandle.Free();

        DisposeNativeResources();

        ReleaseRefBatches();
    }

    private void DisposeNativeResources()
    {
        foreach (var column in _columns)
            column?.Dispose();
    }

    private sealed class ScanState : IDisposable
    {
        public ulong[] ProjectedColumnIds { get; }
        public int RefBatchIndex;
        public RecordBatch? StreamCurrentBatch;
        public int RowOffset;

        public ScanState(ulong[] projectedColumnIds)
        {
            ProjectedColumnIds = projectedColumnIds;
        }

        public void AdvancePastCurrentBatch(bool disposeStreamBatch)
        {
            if (disposeStreamBatch)
            {
                StreamCurrentBatch?.Dispose();
                StreamCurrentBatch = null;
            }
            else
            {
                RefBatchIndex++;
            }
            RowOffset = 0;
        }

        public void Dispose()
        {
            StreamCurrentBatch?.Dispose();
            StreamCurrentBatch = null;
        }
    }
}
