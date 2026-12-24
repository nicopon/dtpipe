using System.Runtime.CompilerServices;
using Apache.Arrow;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Adapters.Shared.Infrastructure.DuckDb;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Core.Expressions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Security;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// Reads a DuckDB query through the Arrow C Data interface.
/// </summary>
/// <remarks>
/// DuckDB is columnar: reading its rows through the ADO driver would box every cell and lose any
/// type the driver's schema table cannot name, so a STRUCT or a MAP would arrive as text. The
/// interface takes the columns as they already are, and it is the same one the SQL processor reads
/// through, so the two cannot report different values for the same column.
/// </remarks>
public sealed partial class DuckDataSourceReader : IStreamReader, IRequiresOptions<DuckDbReaderOptions>, IBatchSizeConfigurable
{
    private readonly DuckDBConnection _connection;
    private readonly SourceStatement _statement;

    /// <summary>The text DuckDB prepared at open: the bounded form, or the query as written.</summary>
    internal string AcceptedStatement { get; private set; } = "";
    private readonly string? _initSql;
    private readonly IStringContentResolver? _resolver;
    private readonly ILogger _logger;
    private readonly IMcpSecurityContext? _mcpSecurityContext;
    private readonly SemaphoreSlim _semaphore = new(1, 1);
    private DuckDbArrowResultReader? _arrowReader;

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }
    public Schema? Schema { get; private set; }

    // Accepted for interface parity but not enforced: DuckDB hands out its own fixed-size Arrow
    // chunks, and the reader passes them on rather than regrouping them. The byte cap matters on
    // the wire-decode readers (ADO, Postgres COPY).
    public int BatchSize { get; set; } = PipelineOptions.DefaultBatchSize;
    public long MaxBatchBytes { get; set; }

    // queryTimeout is accepted for call-site parity and ignored: it only ever reached
    // DuckDBCommand.CommandTimeout, which DuckDB.NET declares to satisfy the ADO contract and
    // never reads. Cancellation is the token.
    public DuckDataSourceReader(string connectionString, string query, DuckDbReaderOptions options, ILogger? logger = null, int queryTimeout = 0, IStringContentResolver? resolver = null, IMcpSecurityContext? mcpSecurityContext = null)
        : this(connectionString, new SourceStatement(query), options, logger, queryTimeout, resolver, mcpSecurityContext)
    {
    }

    public DuckDataSourceReader(string connectionString, SourceStatement statement, DuckDbReaderOptions options, ILogger? logger = null, int queryTimeout = 0, IStringContentResolver? resolver = null, IMcpSecurityContext? mcpSecurityContext = null)
    {
        _connection = new DuckDBConnection(DuckHubConnectionParser.Resolve(options.Variant, connectionString));

        ValidateQueryIsSafeSelect(statement.Query);

        _statement = statement;
        _initSql = options.InitSql;
        _resolver = resolver;
        _logger = logger ?? NullLogger.Instance;
        _mcpSecurityContext = mcpSecurityContext;
    }

    private static void ValidateQueryIsSafeSelect(string query)
        => SqlQueryGuard.RequireReadOnlyStatement(query, "PRAGMA", "DESCRIBE");

    public async Task OpenAsync(CancellationToken ct = default)
    {
        if (_connection.State != System.Data.ConnectionState.Open)
            await _connection.OpenAsync(ct);

        await InterruptibleCall.RunAsync(_connection.NativeConnection.Interrupt, () => OpenStatementAsync(ct), ct);
    }

    private async Task OpenStatementAsync(CancellationToken ct)
    {
        // Cap memory to prevent Jetsam overcommit kills when multiple branches run concurrently
        using (var limitCmd = _connection.CreateCommand())
        {
            var sql = "PRAGMA memory_limit='2GB'; PRAGMA threads=2;";
            if (_mcpSecurityContext?.IsMcpSession == true)
            {
                sql += " PRAGMA disable_external_access=true;";
            }
            limitCmd.CommandText = sql;
            await limitCmd.ExecuteNonQueryAsync(ct);
        }

        await DuckInitSqlRunner.RunAsync(_connection, _initSql, _resolver, ct);
        await DuckDbArrowResultReader.ApplyArrowSessionSettingsAsync(_connection, ct);

        // The bounded statement first, the query as written when DuckDB refuses to prepare it: a prepare
        // runs nothing, so the init SQL above runs once either way.
        var ((reader, schema), accepted) = await BoundedStatement.RunAsync(_statement, sql =>
        {
            var prepared = new DuckDbArrowResultReader(_connection, sql, _logger);
            try
            {
                return Task.FromResult((prepared, prepared.Prepare()));
            }
            catch
            {
                prepared.Dispose();
                throw;
            }
        }, fault => fault is InvalidOperationException, ct, logger: _logger);
        _arrowReader = reader;
        AcceptedStatement = accepted;
        Schema = schema;
        Columns = ArrowSchemaFactory.ToPipeColumns(Schema)
            // Not case-sensitive, like MySQL, SQLite and SQL Server and unlike PostgreSQL and
            // Oracle. The rule those two use — a stored name that differs from the engine's
            // folding must have been quoted when it was created — needs the engine to fold,
            // and DuckDB does not: a bare CREATE TABLE t(MyCol INT) stores "MyCol" and
            // resolves it case-insensitively.
            .Select(c => c with { IsCaseSensitive = false })
            .ToList();
    }

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync([EnumeratorCancellation] CancellationToken ct = default)
    {
        if (_arrowReader is null)
            throw new InvalidOperationException("Call OpenAsync first.");

        await _semaphore.WaitAsync(ct);
        try
        {
            await foreach (var batch in _arrowReader.ReadRecordBatchesAsync(ct))
                yield return batch;
        }
        finally
        {
            _semaphore.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _semaphore.WaitAsync();
        try
        {
            _arrowReader?.Dispose();
            _arrowReader = null;
            await _connection.DisposeAsync();
        }
        finally
        {
            _semaphore.Release();
            _semaphore.Dispose();
        }
    }
}
