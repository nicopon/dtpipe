using System.Data;
using System.Text;
using Apache.Arrow;
using DtPipe.Adapters.Shared.Abstractions;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Models;
using Microsoft.Extensions.Logging;
using MySqlConnector;

namespace DtPipe.Adapters.MySql;

public sealed partial class MySqlDataWriter : BaseSqlDataWriter, IColumnTypeGate, IHoldsDeclaredColumns
{
    /// <summary>A column the type table has no row for is refused (<see cref="MySqlColumns.Refusal"/>).</summary>
    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Apache.Arrow.Schema schema)
        => DtPipe.Adapters.Shared.Infrastructure.ColumnTypeRefusals.Collect(schema, f =>
            DtPipe.Adapters.Shared.Infrastructure.ColumnTypeRefusals.WideInteger(f) ?? MySqlColumns.Refusal(f));

    private readonly MySqlWriterOptions _options;
    private readonly ILogger<MySqlDataWriter> _logger;
    private readonly ITypeMapper _typeMapper;

    private readonly ISqlDialect _dialect = new DtPipe.Adapters.MySql.MySqlDialect();
    public override ISqlDialect Dialect => _dialect;

    private readonly List<string> _keyColumns = new();

    /// <summary>Null until probed; see <see cref="ResolveBulkPathAsync"/>.</summary>
    private bool? _bulkAvailable;

    /// <summary>
    /// True when a PRIMARY KEY or UNIQUE index covers exactly the resolved key columns. MySQL's
    /// ON DUPLICATE KEY UPDATE keys off the table's indexes, never off a caller-supplied conflict
    /// target, so without this the clause is a silent no-op that inserts duplicates.
    /// </summary>
    private bool _constraintVerified;

    public override bool RequiresTargetInspection => _options.Strategy != MySqlWriteStrategy.Recreate;

    protected override ITypeMapper GetTypeMapper() => _typeMapper;

    public MySqlDataWriter(string connectionString, MySqlWriterOptions options, ILogger<MySqlDataWriter> logger, ITypeMapper typeMapper)
        : base(MySqlConnectionHelper.EnableLocalInfile(connectionString))
    {
        _options = options;
        _logger = logger;
        _typeMapper = typeMapper;
    }

    protected override IDbConnection CreateConnection(string connectionString) => new MySqlConnection(connectionString);

    /// <summary>
    /// MySQL has no schema layer below the database, so "schema" here means the database name.
    /// An unqualified table resolves against the connection's default database, which is what
    /// leaving the schema empty achieves — <see cref="BaseSqlDataWriter.BuildQuotedTableName"/>
    /// emits the bare table name in that case.
    /// </summary>
    protected override Task<(string Schema, string Table)> ResolveTargetTableAsync(CancellationToken ct) => PlaceRequestedTableAsync(ct);

    protected override async Task<TargetSchemaInfo?> ApplyWriteStrategyAsync(string resolvedSchema, string resolvedTable, CancellationToken ct)
    {
        var result = _options.Strategy switch
        {
            MySqlWriteStrategy.Recreate => await ApplyRecreateStrategyAsync(ct),
            MySqlWriteStrategy.Truncate => await ApplyTruncateStrategyAsync(ct),
            MySqlWriteStrategy.DeleteThenInsert => await ApplyDeleteThenInsertStrategyAsync(ct),
            _ => await ApplyAppendStrategyAsync(ct),
        };

        if (_options.Strategy is MySqlWriteStrategy.Upsert or MySqlWriteStrategy.Ignore)
        {
            await ResolveKeysAsync(_keyColumns, ct);
            await VerifyKeyConstraintAsync(ct);
        }

        return result;
    }

    /// <summary>
    /// Confirms that some unique index matches the resolved keys exactly. A strict subset would
    /// make the upsert collide on fewer columns than asked; a strict superset would never collide
    /// at all. Only an exact match makes ON DUPLICATE KEY UPDATE mean what --key said.
    /// </summary>
    private async Task VerifyKeyConstraintAsync(CancellationToken ct)
    {
        _constraintVerified = false;
        if (_keyColumns.Count == 0) return;

        var wanted = new HashSet<string>(_keyColumns, StringComparer.OrdinalIgnoreCase);
        foreach (var index in await LoadUniqueIndexesAsync(ct))
        {
            if (index.Value.Count == wanted.Count && wanted.SetEquals(index.Value))
            {
                _constraintVerified = true;
                return;
            }
        }

        _logger.LogWarning(
            "MySQL: target table {Table} has no PRIMARY KEY or UNIQUE index matching the key columns ({Keys}). " +
            "INSERT ... ON DUPLICATE KEY UPDATE cannot detect the conflict, so {Strategy} falls back to an " +
            "explicit DELETE+INSERT. Add a unique index on those columns to use the fast path.",
            _quotedTargetTableName, string.Join(", ", _keyColumns), _options.Strategy);
    }

    // ── Write paths ──────────────────────────────────────────────────────────

    public override async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        using (batch)
        {
            if (batch.Length == 0) return;

            await EnsureConnectionOpenAsync(ct);
            var conversion = await ConversionAsync(ct);

            Func<string, CancellationToken, Task> load = await ResolveBulkPathAsync(ct)
                ? (destination, token) => BulkCopyAsync(destination, conversion, batch, token)
                : (destination, token) => InsertAsync(destination, conversion, batch, token);

            if (_options.Strategy is MySqlWriteStrategy.Upsert or MySqlWriteStrategy.Ignore)
                await WriteViaStagingAsync(conversion, load, ct);
            else
                await load(_quotedTargetTableName, ct);
        }
    }

    /// <summary>
    /// Runs <paramref name="load"/> against a temporary staging table shaped like the target, then
    /// applies the dialect's merge script. Bulk copy has no upsert mode of its own — MySqlBulkCopy's
    /// Replace conflict option overwrites unlisted columns with defaults, which is not an upsert —
    /// so the merge has to happen in SQL, on a table the load can target freely.
    /// </summary>
    private async Task WriteViaStagingAsync(TargetConversion conversion, Func<string, CancellationToken, Task> load, CancellationToken ct)
    {
        var stagingTable = _dialect.Quote($"dtp_stage_{Guid.NewGuid():N}");

        // TEMPORARY keeps the table scoped to this connection, so concurrent branches writing the
        // same target never collide, and a crashed process leaves nothing behind to clean up.
        await ExecuteNonQueryAsync($"CREATE TEMPORARY TABLE {stagingTable} LIKE {_quotedTargetTableName}", ct);

        try
        {
            await load(stagingTable, ct);

            var spec = new MergeSpec(
                QuotedTargetTable: _quotedTargetTableName,
                SourceTable: stagingTable,
                KeyColumns: _keyColumns,
                Columns: conversion.Columns.Select(c => new PipeColumnInfo(c.Target.Name, typeof(object), false)).ToList(),
                Mode: _options.Strategy == MySqlWriteStrategy.Ignore ? MergeMode.Ignore : MergeMode.Upsert,
                ConstraintVerified: _constraintVerified);

            foreach (var statement in _dialect.BuildStagingMerge(spec)
                         .Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                await ExecuteNonQueryAsync(statement, ct);
            }
        }
        finally
        {
            try { await ExecuteNonQueryAsync($"DROP TEMPORARY TABLE IF EXISTS {stagingTable}", ct); }
            catch (Exception ex) { _logger.LogWarning(ex, "Failed to drop staging table {TableName}", stagingTable); }
        }
    }

    /// <summary>
    /// Loads one batch inside its own transaction. LOAD DATA stores a value its column cannot
    /// hold clamped to the column's bound and reports a warning instead of failing, so the batch
    /// commits only when the load reported none; any other exit (a warning, a driver exception,
    /// cancellation) disposes the transaction uncommitted, which rolls it back and leaves the
    /// connection with no open transaction. The transaction spans this load only: the strategy's
    /// DDL runs before it, and earlier batches stay committed. A non-transactional engine
    /// (MyISAM) keeps the rows whatever the rollback.
    /// </summary>
    private async Task BulkCopyAsync(string destination, TargetConversion conversion, RecordBatch batch, CancellationToken ct)
    {
        var connection = (MySqlConnection)_connection!;
        await using var transaction = await connection.BeginTransactionAsync(ct);

        // The transaction must be handed to the bulk copy: MySqlConnector refuses a command
        // that does not carry the connection's active transaction.
        var bulk = new MySqlBulkCopy(connection, transaction)
        {
            DestinationTableName = destination,
            BulkCopyTimeout = 0,
        };

        for (var i = 0; i < conversion.Columns.Count; i++)
            bulk.ColumnMappings.Add(new MySqlBulkCopyColumnMapping(i, conversion.Columns[i].Target.Name));

        using var reader = new ObjectListDataReader(conversion, batch);
        var result = await bulk.WriteToServerAsync(reader, ct);

        if (result.Warnings.Count > 0)
        {
            throw new InvalidOperationException(
                $"MySQL bulk load into {destination} reported {result.Warnings.Count} warning(s); " +
                $"first: {result.Warnings[0].Message}. The batch's load was rolled back.");
        }

        await transaction.CommitAsync(ct);
    }

    /// <summary>
    /// Batched multi-row INSERT, used when LOAD DATA LOCAL INFILE is unavailable. Statements are
    /// capped by placeholder count rather than row count: MySQL's protocol limit is on the number
    /// of parameters, so the safe row count depends on how wide the table is.
    /// </summary>
    private async Task InsertAsync(string destination, TargetConversion conversion, RecordBatch batch, CancellationToken ct)
    {
        const int MaxPlaceholdersPerStatement = 2000;

        var cells = conversion.Read(batch).Select(c => c.Reader()).ToArray();
        var rowsPerStatement = Math.Max(1, MaxPlaceholdersPerStatement / cells.Length);
        var columnList = string.Join(", ", conversion.Columns.Select(c => _dialect.Quote(c.Target.Name)));

        await using var transaction = await ((MySqlConnection)_connection!).BeginTransactionAsync(ct);
        try
        {
            for (var offset = 0; offset < batch.Length; offset += rowsPerStatement)
            {
                var count = Math.Min(rowsPerStatement, batch.Length - offset);

                var sql = new StringBuilder($"INSERT INTO {destination} ({columnList}) VALUES ");
                using var cmd = (MySqlCommand)_connection.CreateCommand();
                cmd.Transaction = (MySqlTransaction)transaction;

                for (var r = 0; r < count; r++)
                {
                    if (r > 0) sql.Append(", ");
                    sql.Append('(');
                    for (var c = 0; c < cells.Length; c++)
                    {
                        if (c > 0) sql.Append(", ");
                        var name = $"@p{r}_{c}";
                        sql.Append(name);
                        cmd.Parameters.AddWithValue(name, cells[c](offset + r) ?? DBNull.Value);
                    }
                    sql.Append(')');
                }

                cmd.CommandText = sql.ToString();
                await cmd.ExecuteNonQueryAsync(ct);
            }

            await transaction.CommitAsync(ct);
        }
        catch
        {
            await transaction.RollbackAsync(ct);
            throw;
        }
    }

    /// <summary>
    /// Decides once whether the bulk path is usable. <c>MySqlBulkCopy</c> is LOAD DATA LOCAL
    /// INFILE underneath, which needs the client flag (set in the connection string) *and* the
    /// server's local_infile, OFF by default since MySQL 8 and changeable only with SUPER. Probing
    /// it turns an obscure mid-stream driver error into one decision and one warning.
    /// </summary>
    private async Task<bool> ResolveBulkPathAsync(CancellationToken ct)
    {
        if (_bulkAvailable.HasValue) return _bulkAvailable.Value;

        if (_options.InsertMode == MySqlInsertMode.Standard)
        {
            _bulkAvailable = false;
            return false;
        }

        var enabled = false;
        try
        {
            using var cmd = (MySqlCommand)_connection!.CreateCommand();
            cmd.CommandText = "SELECT @@GLOBAL.local_infile";
            var value = await cmd.ExecuteScalarAsync(ct);
            enabled = value is not null && value != DBNull.Value && Convert.ToInt64(value) == 1;
        }
        catch (MySqlException ex)
        {
            _logger.LogDebug(ex, "MySQL: could not read @@GLOBAL.local_infile; assuming bulk load is unavailable.");
        }

        if (!enabled)
        {
            _logger.LogWarning(
                "MySQL: server has local_infile=OFF, so LOAD DATA LOCAL INFILE (the bulk path) is refused. " +
                "Falling back to batched multi-row INSERT. Set local_infile=ON on the server to enable bulk loading.");
        }

        _bulkAvailable = enabled;
        return enabled;
    }

    /// <summary>
    /// A TINYINT(1) and a BIT(n) read as booleans and hold integers: a number goes to the integer they hold, never to the
    /// boolean that would write 1 for a 5. A TIME reads as a duration, which has no text form: a text goes to it as a time
    /// of day.
    /// </summary>
    protected override TargetConversion.Column Holding(TargetConversion.Column column, PipeColumnInfo source)
    {
        var read = _typeMapper.MapFromProviderType(column.Target.NativeType);
        Type? held = read == typeof(TimeSpan) && source.ClrType == typeof(string) ? typeof(TimeOnly)
            : read != typeof(bool) || source.ClrType == typeof(bool) || source.ClrType == typeof(string) ? null
            : column.Target.NativeType.StartsWith("bit", StringComparison.OrdinalIgnoreCase) ? typeof(ulong) : typeof(sbyte);
        column = column with { Keep = MySqlColumns.KeepOf(column.SourceName, column.Target.NativeType, column.Target.Scale) };
        return held is null ? column
            : column with { Target = column.Target with { Field = TargetField.Of(column.Target.Name, held, null, null, column.Target.IsNullable) } };
    }

    // ── DDL ──────────────────────────────────────────────────────────────────

    /// <summary>
    /// MySQL cannot index a LONGTEXT column without a prefix length, so a string column that takes
    /// part in the PRIMARY KEY is narrowed to VARCHAR. Non-key string columns keep LONGTEXT.
    /// Same shape as the SQL Server writer's NVARCHAR(MAX) → NVARCHAR(450) substitution.
    /// </summary>
    protected override string GetCreateTableSql(string tableName, IEnumerable<PipeColumnInfo> columns)
    {
        var requestedKeys = GetRequestedPrimaryKeys();
        var keySet = requestedKeys != null
            ? new HashSet<string>(requestedKeys, StringComparer.OrdinalIgnoreCase)
            : new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        var colList = columns.ToList();
        var sb = new StringBuilder();
        sb.Append($"CREATE TABLE {tableName} (");

        for (var i = 0; i < colList.Count; i++)
        {
            if (i > 0) sb.Append(", ");
            var col = colList[i];
            var safeName = SqlIdentifierHelper.GetSafeIdentifier(Dialect, col);
            var nativeType = GetTypeMapper().MapToProviderType(col);
            if (keySet.Contains(col.Name) && nativeType.Equals("LONGTEXT", StringComparison.OrdinalIgnoreCase))
                nativeType = MySqlTypeConverter.KeyStringType;
            // A PRIMARY KEY member cannot be nullable in MySQL; it would be silently coerced to
            // NOT NULL anyway, so stating it keeps the DDL and the resulting schema in agreement.
            var nullability = keySet.Contains(col.Name) ? " NOT NULL" : "";
            sb.Append($"{safeName} {nativeType}{nullability}");
        }

        if (requestedKeys != null && requestedKeys.Count > 0)
        {
            var resolvedKeys = ColumnHelper.ResolveKeyColumns(string.Join(",", requestedKeys), colList);
            var safeKeys = resolvedKeys.Select(keyName =>
            {
                var col = colList.First(c => c.Name == keyName);
                return SqlIdentifierHelper.GetSafeIdentifier(Dialect, col);
            });
            sb.Append($", PRIMARY KEY ({string.Join(", ", safeKeys)})");
        }

        sb.Append(')');
        return sb.ToString();
    }

    protected override string GetTruncateTableSql(string tableName) => $"TRUNCATE TABLE {tableName}";
    protected override string GetDropTableSql(string tableName) => $"DROP TABLE {tableName}";

    protected override ValueTask DisposeResourcesAsync() => ValueTask.CompletedTask;

    // IKeyValidator
    public override string? GetWriteStrategy() => _options.Strategy.ToString();
    protected override string? GetRequestedKeySpec() => _options.Key;

    protected override string? GetRequestedTableSpec() => _options.Table;
    public override bool RequiresPrimaryKey() => _options.Strategy is MySqlWriteStrategy.Upsert or MySqlWriteStrategy.Ignore;
}
