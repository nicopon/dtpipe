using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Adapters.Shared.Infrastructure.DuckDb;
using DuckDB.NET.Native;
using Microsoft.Extensions.Logging;
using Appenders = DuckDB.NET.Native.NativeMethods.Appender;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// Writes Arrow batches to a DuckDB table through DuckDB's appender, a chunk of at most
/// <see cref="DuckDbArrowColumn.VectorSize"/> rows at a time. DuckDB copies a chunk before the call returns, so
/// nothing of a batch is held past <see cref="Append"/>; it buffers the rows, and writes them to the table as its
/// buffer fills and on <see cref="Close"/>.
/// </summary>
internal sealed class DuckDbArrowAppender : IDisposable
{
    private readonly DuckDBAppender _appender;
    private readonly DuckDbTargetColumn[] _columns;

    private DuckDbArrowAppender(DuckDBAppender appender, DuckDbTargetColumn[] columns)
    {
        _appender = appender;
        _columns = columns;
    }

    /// <summary>
    /// Opens the appender of a table, found on the connection's search path for what <paramref name="catalog"/> or
    /// <paramref name="schema"/> leaves null.
    /// <paramref name="columns"/> are those a source fills among the table's <paramref name="width"/>, each with the form its cells
    /// are rebuilt in. DuckDB gives the others their default, or a null.
    /// </summary>
    /// <exception cref="InvalidOperationException">DuckDB has no such table to write to, it writes fewer columns than the table
    /// lists, or one of those given takes no value of a source.</exception>
    public static DuckDbArrowAppender Open(
        DuckDBNativeConnection connection, string? catalog, string? schema, string table,
        int width, IReadOnlyList<(TargetConversion.Column Source, DuckDbCellForm? Form)> columns, ILogger logger)
    {
        var state = Appenders.DuckDBAppenderCreateExt(connection, catalog!, schema!, table, out var appender);
        var opened = new List<DuckDbTargetColumn>(columns.Count);
        try
        {
            if (state != DuckDBState.Success)
                throw new InvalidOperationException($"DuckDB cannot write to '{table}': {MessageOf(appender)}");

            var count = Appenders.DuckDBAppenderColumnCount(appender);
            if (count != (ulong)width)
                throw new InvalidOperationException(
                    $"DuckDB writes {count} columns of '{table}' and its catalog lists {width}: a generated column is not written.");

            var named = columns.Count < width ? columns : [];
            foreach (var (source, _) in named)
                if (DuckDbArrowNative.DuckDBAppenderAddColumn(appender, source.Target.Name) != DuckDBState.Success)
                    throw new InvalidOperationException($"DuckDB cannot write to column '{source.Target.Name}' of '{table}': {MessageOf(appender)}");

            for (var i = 0; i < columns.Count; i++)
                opened.Add(new DuckDbTargetColumn(
                    connection, Appenders.DuckDBAppenderColumnType(appender, (ulong)i), columns[i].Source, columns[i].Form, logger));

            return new DuckDbArrowAppender(appender, [.. opened]);
        }
        catch
        {
            foreach (var column in opened) column.Dispose();
            appender.Dispose();
            throw;
        }
    }

    /// <summary>Appends the rows of <paramref name="batch"/>, which stays the caller's. A failure leaves the rows already appended buffered.</summary>
    public void Append(RecordBatch batch, CancellationToken ct)
    {
        foreach (var column in _columns) column.Read(batch);
        var types = System.Array.ConvertAll(_columns, column => column.HandedType.DangerousGetHandle());

        for (var offset = 0; offset < batch.Length; offset += DuckDbArrowColumn.VectorSize)
        {
            ct.ThrowIfCancellationRequested();
            var count = Math.Min(DuckDbArrowColumn.VectorSize, batch.Length - offset);
            using var slice = count == batch.Length ? null : batch.SliceShared(offset, count);
            AppendRows(slice ?? batch, types);
        }
    }

    // One chunk per call: a chunk kept for the next would keep the last batch's buffers with it.
    private void AppendRows(RecordBatch rows, IntPtr[] types)
    {
        using var chunk = NativeMethods.DataChunks.DuckDBCreateDataChunk(types, (ulong)types.Length);
        for (var i = 0; i < _columns.Length; i++) _columns[i].Fill(chunk, i, rows);
        NativeMethods.DataChunks.DuckDBDataChunkSetSize(chunk, (ulong)rows.Length);
        RequireTaken(Appenders.DuckDBAppendDataChunk(_appender, chunk));
    }

    /// <summary>Writes the rows still buffered to the table.</summary>
    /// <exception cref="InvalidOperationException">A row breaks a constraint of the table.</exception>
    public void Close() => RequireTaken(Appenders.DuckDBAppenderClose(_appender));

    /// <summary>Drops the rows still buffered, which <see cref="Dispose"/> would write.</summary>
    public void Discard() => Appenders.DuckDBAppenderClear(_appender);

    /// <summary>Frees the appender, which writes the rows it still buffers: <see cref="Discard"/> them first to drop them.</summary>
    public void Dispose()
    {
        _appender.Dispose();
        foreach (var column in _columns) column.Dispose();
    }

    private void RequireTaken(DuckDBState state)
    {
        if (state != DuckDBState.Success)
            throw new InvalidOperationException($"DuckDB refused the rows: {MessageOf(_appender)}");
    }

    private static string MessageOf(DuckDBAppender appender)
    {
        using var error = Appenders.DuckDBAppenderErrorData(appender);
        return error.Message ?? "unknown error";
    }
}
