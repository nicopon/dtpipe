using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Apache.Arrow;
using DtPipe.Adapters.Shared.Abstractions;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Models;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.Sqlite;

public sealed class SqliteDataWriter : BaseSqlDataWriter, IColumnTypeGate
{

    /// <summary>
    /// A column the type table has no row for is refused (<see cref="SqliteColumns.Refusal"/>). A date and a time of day are
    /// written as the ISO text SQLite's date functions read.
    /// </summary>
    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Apache.Arrow.Schema schema)
        => ColumnTypeRefusals.Collect(schema, f => ColumnTypeRefusals.WideInteger(f) ?? SqliteColumns.Refusal(f));

    /// <summary>
    /// A column takes a value as it comes, since SQLite types the cell and not the column, but for what its affinity would
    /// change without a word: a decimal under REAL affinity, whose text becomes a double whatever it rounds (INTEGER and
    /// NUMERIC keep a text they would round, TEXT any); a text under a numeric affinity (INTEGER, REAL or NUMERIC), stored as a
    /// number when it reads as one, an INTEGER when it is one that fits, else a REAL, which keeps 15 digits; and a NaN, which
    /// any column stores as NULL.
    /// </summary>
    protected override TargetConversion.Column Holding(TargetConversion.Column column, PipeColumnInfo source)
    {
        var (name, native) = (column.SourceName, column.Target.NativeType);
        var decimalBecomesDouble = SqliteColumns.ClrOf(native) == typeof(double);
        var textBecomesNumber = HasNumericAffinity(native);

        return column with
        {
            Target = column.Target with { Field = null },
            Keep = Kept,
            KeepJudges = sent => sent == typeof(double) || sent == typeof(float)
                || sent == typeof(decimal) && decimalBecomesDouble || sent == typeof(string) && textBecomesNumber
        };

        object Kept(object value) => value switch
        {
            double.NaN or float.NaN => throw new ValueNotKeptException(
                $"Column '{name}' would store the source's NaN as NULL: filter the value out, or read the column as text " +
                "(declare it 'string', or cast it in the query)."),
            decimal number when decimalBecomesDouble && !TextNumber.DoubleHolds(number.ToString(CultureInfo.InvariantCulture), out _)
                => throw new ValueNotKeptException(
                    $"Column '{name}' is {native}, which SQLite stores as a double, and the source sends a number one would round: keep it as text " +
                    "(declare the column 'string', or cast it in the query)."),
            string text when textBecomesNumber && RoundedAsNumber(text) => throw new ValueNotKeptException(
                $"Column '{name}' is {native}, whose numeric affinity would store a number the source sends as a REAL, which rounds it: " +
                "write it to a TEXT column, or round it in the query."),
            _ => value
        };
    }

    // SQLite's rules of affinity, in their order: INT, then CHAR, CLOB or TEXT, then BLOB or no type, then numeric.
    private static bool HasNumericAffinity(string declared)
    {
        var type = declared.ToUpperInvariant();
        if (type.Contains("INT")) return true;
        if (type.Contains("CHAR") || type.Contains("CLOB") || type.Contains("TEXT")) return false;
        return !(type.Contains("BLOB") || type.Trim().Length == 0);
    }

    // A text SQLite reads as a number it would store as a REAL with fewer digits: the one the writers' converter refuses
    // into a column of doubles, read by the same TextNumber.
    private static bool RoundedAsNumber(string text)
        => double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out _)
           && !TextNumber.TryReadInteger<long>(text, out _)
           && !TextNumber.DoubleHolds(text, out _);

    private static object ToBindValue(object value) => value switch
    {
        DateOnly d => d.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture),
        TimeOnly t => t.ToString("HH:mm:ss.ffffff", System.Globalization.CultureInfo.InvariantCulture),
        _ => value
    };

    private readonly SqliteWriterOptions _options;
    private readonly ILogger<SqliteDataWriter> _logger;
    private readonly ITypeMapper _typeMapper;
    private List<string> _keyColumns = new();

    private readonly ISqlDialect _dialect = new DtPipe.Adapters.Sqlite.SqliteDialect();
    public override ISqlDialect Dialect => _dialect;

    public override bool RequiresTargetInspection => _options.Strategy != SqliteWriteStrategy.Recreate;

    protected override ITypeMapper GetTypeMapper() => _typeMapper;

    public SqliteDataWriter(string connectionString, SqliteWriterOptions options, ILogger<SqliteDataWriter> logger, ITypeMapper typeMapper) : base(connectionString)
    {
        _options = options;
        _logger = logger;
        _typeMapper = typeMapper;
    }

    protected override void Interrupt() => SqliteConnectionHelper.Interrupt(_connection);

    protected override IDbConnection CreateConnection(string connectionString)
    {
        return new SqliteConnection(connectionString);
    }

    protected override Task<(string Schema, string Table)> ResolveTargetTableAsync(CancellationToken ct) => PlaceRequestedTableAsync(ct);

    // The writer attaches no other database, so the file's own is the one qualifier.
    protected override bool HasSchemas => false;
    protected override Task<string?> OwnDatabaseAsync(CancellationToken ct) => Task.FromResult<string?>("main");

    protected override async Task<TargetSchemaInfo?> ApplyWriteStrategyAsync(string resolvedSchema, string resolvedTable, CancellationToken ct)
    {
        TargetSchemaInfo? result = null;
        if (_options.Strategy == SqliteWriteStrategy.Recreate)
        {
            result = await base.ApplyRecreateStrategyAsync(ct);
        }
        else if (_options.Strategy == SqliteWriteStrategy.Truncate)
        {
            result = await base.ApplyTruncateStrategyAsync(ct);
        }
        else if (_options.Strategy == SqliteWriteStrategy.DeleteThenInsert)
        {
            result = await base.ApplyDeleteThenInsertStrategyAsync(ct);
        }
        else
        {
            result = await base.ApplyAppendStrategyAsync(ct);
        }

        await InitKeysAsync(ct);
        return result;
    }

    protected override async Task EnsureTableExistsBaseAsync(CancellationToken ct)
    {
        if (!await TableExistsAsync(ct))
        {
            var createTableSql = GetCreateTableSql(_quotedTargetTableName, _columns!);
            await ExecuteNonQueryAsync(createTableSql, ct);
            InvalidateSchemaCache();
        }
    }

    private async Task InitKeysAsync(CancellationToken ct)
    {
        if (_options.Strategy == SqliteWriteStrategy.Upsert || _options.Strategy == SqliteWriteStrategy.Ignore)
        {
            await base.ResolveKeysAsync(_keyColumns, ct);
        }
    }

    private async Task<bool> TableExistsAsync(CancellationToken ct)
    {
        var (_, table) = await PlaceRequestedTableAsync(ct);
        using var existsCmd = (DbCommand)_connection!.CreateCommand();
        existsCmd.CommandText = $"SELECT name FROM sqlite_master WHERE type='table' AND name='{table.Replace("'", "''")}'";
        return await existsCmd.ExecuteScalarAsync(ct) != null;
    }

    /// <summary>
    /// Inserts the records of a batch one by one, which is how SQLite takes them, in one transaction, each cell read as its
    /// target's column. The writer owns the batch and disposes it.
    /// </summary>
    public override async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        using (batch)
        {
            if (batch.Length == 0) return;
            var conversion = await ConversionAsync(ct);
            await InterruptibleCall.RunAsync(Interrupt, () => InsertAsync(conversion, batch, ct), ct);
        }
    }

    private async Task InsertAsync(TargetConversion conversion, RecordBatch batch, CancellationToken ct)
    {
        if (_connection!.State != ConnectionState.Open) await ((DbConnection)_connection).OpenAsync(ct);

        var cells = conversion.Read(batch).Select(c => c.Reader()).ToArray();
        var columns = conversion.Columns.Select(c => new PipeColumnInfo(c.Target.Name, typeof(object), true, c.Target.IsCaseSensitive)).ToList();

        await using var transaction = await ((DbConnection)_connection).BeginTransactionAsync(ct);

        var paramNames = string.Join(", ", Enumerable.Range(0, columns.Count).Select(i => $"@p{i}"));
        var columnNames = string.Join(", ", columns.Select(c => SqlIdentifierHelper.GetSafeIdentifier(_dialect, c)));

        using var cmd = (SqliteCommand)_connection.CreateCommand();
        cmd.Transaction = (SqliteTransaction)transaction;

        var sql = new StringBuilder();
        if (_options.Strategy == SqliteWriteStrategy.Ignore)
        {
            sql.Append($"INSERT OR IGNORE INTO {_quotedTargetTableName} ({columnNames}) VALUES ({paramNames})");
        }
        else if (_options.Strategy == SqliteWriteStrategy.Upsert)
        {
            // F9: conflict-clause shape is dialect-owned; VALUES stay writer-side params.
            sql.Append($"INSERT INTO {_quotedTargetTableName} ({columnNames}) VALUES ({paramNames}) ");
            sql.Append(_dialect.BuildParameterizedConflictClause(_keyColumns, columns));
        }
        else
        {
            sql.Append($"INSERT INTO {_quotedTargetTableName} ({columnNames}) VALUES ({paramNames})");
        }

        cmd.CommandText = sql.ToString();
        for (var i = 0; i < columns.Count; i++)
        {
            cmd.Parameters.Add(new SqliteParameter($"@p{i}", null));
        }

        for (var row = 0; row < batch.Length; row++)
        {
            for (var i = 0; i < cells.Length; i++)
            {
                cmd.Parameters[i].Value = cells[i](row) is { } value ? ToBindValue(CompositeCellJson.RenderIfComposite(value)!) : DBNull.Value;
            }
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await transaction.CommitAsync(ct);
    }


    protected override ValueTask DisposeResourcesAsync()
    {
        return ValueTask.CompletedTask;
    }

    protected override async Task<TargetSchemaInfo?> InspectTargetInternalAsync(CancellationToken ct = default)
    {
        await using var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync(ct);
        return await InterruptibleCall.RunAsync(
            () => SqliteConnectionHelper.Interrupt(connection), () => InspectAsync(connection, ct), ct);
    }

    private async Task<TargetSchemaInfo?> InspectAsync(SqliteConnection connection, CancellationToken ct)
    {
        var (_, tableName) = await PlaceRequestedTableAsync(ct);
        var quotedName = Dialect.Quote(tableName);

        // Check if table exists
        using var existsCmd = connection.CreateCommand();
        existsCmd.CommandText = $"SELECT name FROM sqlite_master WHERE type='table' AND name='{tableName.Replace("'", "''")}'";
        var exists = await existsCmd.ExecuteScalarAsync(ct) != null;

        if (!exists) return new TargetSchemaInfo([], false, null, null, null);

        // Get columns using PRAGMA table_info
        using var columnsCmd = connection.CreateCommand();
        columnsCmd.CommandText = $"PRAGMA table_info({quotedName})";

        var pkColumns = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var columns = new List<TargetColumnInfo>();

        using var reader = await columnsCmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var colName = reader.GetString(1);
            var dataType = reader.GetString(2);
            var notNull = reader.GetInt32(3) == 1;
            var isPk = reader.GetInt32(5) > 0;

            if (isPk) pkColumns.Add(colName);

            columns.Add(new TargetColumnInfo(
                colName,
                dataType.ToUpperInvariant(),
                _typeMapper.FieldOf(colName, dataType, null, null, !notNull && !isPk),
                !notNull && !isPk,
                isPk,
                false,
                ExtractMaxLength(dataType))
            {
                IsFilledByDatabase = !reader.IsDBNull(4) && !reader.GetString(4).Equals("NULL", StringComparison.OrdinalIgnoreCase)
            });
        }

        // An INTEGER column that is the key alone is the row's number, which SQLite gives.
        if (pkColumns.Count == 1 && columns.FindIndex(c => c.IsPrimaryKey && c.NativeType == "INTEGER") is var key and >= 0)
            columns[key] = columns[key] with { IsFilledByDatabase = true };

        long? rowCount = null;
        try
        {
            using var countCmd = connection.CreateCommand();
            countCmd.CommandText = $"SELECT COUNT(*) FROM {quotedName}";
            var countResult = await countCmd.ExecuteScalarAsync(ct);
            rowCount = countResult == null ? null : Convert.ToInt64(countResult);
        }
        catch { }

        long? sizeBytes = null;
        try
        {
            var builder = new SqliteConnectionStringBuilder(_connectionString);
            if (!string.IsNullOrEmpty(builder.DataSource) && File.Exists(builder.DataSource))
            {
                sizeBytes = new FileInfo(builder.DataSource).Length;
            }
        }
        catch { }

        return new TargetSchemaInfo(columns, true, rowCount, sizeBytes, pkColumns.Count > 0 ? pkColumns.ToList() : null);
    }

    private static int? ExtractMaxLength(string dataType)
    {
        var match = Regex.Match(dataType, @"\((\d+)\)");
        if (match.Success && int.TryParse(match.Groups[1].Value, out var length)) return length;
        return null;
    }

    protected override string GetTruncateTableSql(string tableName) => $"DELETE FROM {tableName}"; // VACUUM is handled outside usually

    protected override string GetDropTableSql(string tableName) => $"DROP TABLE {tableName}";


    // IKeyValidator Override
    public override string? GetWriteStrategy() => _options.Strategy.ToString();
    protected override string? GetRequestedKeySpec() => _options.Key;

    protected override string? GetRequestedTableSpec() => _options.Table;
    public override bool RequiresPrimaryKey() => _options.Strategy is SqliteWriteStrategy.Upsert or SqliteWriteStrategy.Ignore;
}
