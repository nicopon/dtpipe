using System.Data;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Ado;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Microsoft.Data.SqlClient;

namespace DtPipe.Adapters.SqlServer;

/// <summary>
/// Columnar stream reader for SQL Server. Produces Apache Arrow RecordBatches directly
/// from SqlDataReader via typed column consumers (no boxing).
/// </summary>
public sealed class SqlServerReader : AdoColumnarReader, IRequiresOptions<SqlServerReaderOptions>
{
    private Func<IArrowType, int, IAdoConsumer>? _consumerFactory;
    private SqlTransaction? _transaction;

    public SqlServerReader(string connectionString, string query, SqlServerReaderOptions options, int queryTimeout = 0)
        : this(connectionString, new SourceStatement(query), options, queryTimeout)
    {
    }

    public SqlServerReader(string connectionString, SourceStatement statement, SqlServerReaderOptions options, int queryTimeout = 0)
    {
        ValidateQueryIsSafeSelect(statement.Query, "EXEC", "EXECUTE");
        Statement = statement;
        Connection = new SqlConnection(connectionString);
        Command = new SqlCommand(statement.Query, (SqlConnection)Connection) { CommandTimeout = queryTimeout };
    }

    /// <summary>
    /// Whether the connected database allows snapshot isolation. Anything but a definite ON —
    /// OFF, either transition state, or a row the caller cannot read — answers no, because
    /// ReadCommitted is the level that always works.
    /// </summary>
    private async Task<bool> SupportsSnapshotAsync(CancellationToken ct)
    {
        await using var probe = new SqlCommand(
            "SELECT snapshot_isolation_state FROM sys.databases WHERE database_id = DB_ID()",
            (SqlConnection)Connection!);

        var state = await probe.ExecuteScalarAsync(ct);
        return state is byte on && on == 1;
    }

    public override async Task OpenAsync(CancellationToken ct = default)
    {
        await Connection!.OpenAsync(ct);

        // Snapshot gives a consistent read without blocking writers, but the database has to
        // allow it and a freshly created one does not — ALLOW_SNAPSHOT_ISOLATION is OFF by
        // default. Ask before choosing: SQL Server raises error 3952 when a statement first
        // touches a user object, not when the transaction opens, so catching around
        // BeginTransaction guards a line the error never reaches. One extra round trip buys a
        // level the server has already agreed to.
        var level = await SupportsSnapshotAsync(ct) ? IsolationLevel.Snapshot : IsolationLevel.ReadCommitted;
        _transaction = ((SqlConnection)Connection).BeginTransaction(level);
        Command!.Transaction = _transaction;

        // A refused statement may have ended the transaction (SqlTransaction.Connection turns null): the
        // query as written then reads in a new one at the same level.
        Reader = await ExecuteStatementAsync(CommandBehavior.SequentialAccess, ct, afterRefusal: () =>
        {
            if (_transaction?.Connection is null)
            {
                _transaction = ((SqlConnection)Connection!).BeginTransaction(level);
                Command!.Transaction = _transaction;
            }
            return Task.CompletedTask;
        });

        var dbColumns = ((SqlDataReader)Reader).GetColumnSchema();

        // Build PipeColumnInfo from DB schema (CLR types) — authoritative for DtPipe pipeline
        var columns = new List<PipeColumnInfo>(dbColumns.Count);
        foreach (var col in dbColumns)
        {
            var (precision, scale) = DeclaredWidth(col);
            columns.Add(new PipeColumnInfo(
                col.ColumnName,
                AnnouncedClrType(col.DataType, col.DataTypeName),
                col.AllowDBNull ?? true,
                IsCaseSensitive: false, // SQL Server is case-insensitive by default
                Precision: precision,
                Scale: scale
            ));
        }
        Columns = columns;

        // Build Arrow schema from PipeColumnInfo via ArrowTypeMapper — guarantees consistency
        Schema = ArrowSchemaFactory.Create(Columns);

        // Build consumer factory with DtPipe type semantics (handles Guid → BinaryType)
        var guidColumnIndexes = new HashSet<int>(
            dbColumns.Select((c, i) => (c, i))
                     .Where(x => x.c.DataType == typeof(Guid))
                     .Select(x => x.i));

        Config = new AdoToArrowConfigBuilder()
            .SetTypeResolver(DeclaredTypeResolver)
            .SetTargetBatchSize(BatchSize)
            .SetMaxBatchBytes(MaxBatchBytes)
            .Build();

        _consumerFactory = (arrowType, colIdx) =>
            guidColumnIndexes.Contains(colIdx)
                ? new GuidAsBytesConsumer(colIdx)
                : AdoConsumerFactory.Create(arrowType, colIdx);
    }

    protected override Func<IArrowType, int, IAdoConsumer>? GetConsumerFactory() => _consumerFactory;

    private static (int? Precision, int? Scale) DeclaredWidth(System.Data.Common.DbColumn col)
        => SqlServerColumns.FixedWidthOf(col.DataTypeName) is { } width
            ? (width.Precision, width.Scale)
            : ((int?)col.NumericPrecision, (int?)col.NumericScale);

    /// <summary>
    /// SqlClient reports a date column as <see cref="DateTime"/> and a time column as a <see cref="TimeSpan"/>; the
    /// column holds a date or a time of day, and is announced as one, so a date copied to a date column matches its
    /// type. Any other driver type is announced as the driver reports it.
    /// </summary>
    internal static Type AnnouncedClrType(Type? driverType, string? dataTypeName)
        => SqlServerColumns.Announced(driverType, dataTypeName);

    public override async ValueTask DisposeAsync()
    {
        if (Reader is not null)
        {
            await Reader.DisposeAsync();
            Reader = null;
        }

        if (_transaction is not null)
        {
            try { await _transaction.RollbackAsync(); } catch { }
            await _transaction.DisposeAsync();
            _transaction = null;
        }
        await base.DisposeAsync();
    }
}
