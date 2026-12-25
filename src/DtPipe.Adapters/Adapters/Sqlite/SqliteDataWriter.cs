using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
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
    private long _recordsWritten;

    /// <summary>
    /// A column the type table has no row for is refused (<see cref="SqliteColumns.Refusal"/>). A date and a time of day are
    /// written as the ISO text SQLite's date functions read.
    /// </summary>
    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Apache.Arrow.Schema schema)
        => ColumnTypeRefusals.Collect(schema, f => ColumnTypeRefusals.WideInteger(f) ?? SqliteColumns.Refusal(f));

    // Whether a decimal bound to this column lands as a double. Under REAL affinity SQLite turns the text
    // of a decimal into one whatever it rounds; INTEGER and NUMERIC keep a text they would round, TEXT any.
    private bool[]? _decimalBecomesDouble;

    private async ValueTask<bool[]> DecimalBecomesDoubleAsync(CancellationToken ct)
    {
        var target = await InspectTargetAsync(ct);
        return _columns!.Select(c =>
            target?.Columns.FirstOrDefault(t => string.Equals(t.Name, c.Name, StringComparison.OrdinalIgnoreCase)) is not { } column
            || _typeMapper.MapFromProviderType(column.NativeType) == typeof(double)).ToArray();
    }

    // Whether a text bound to this column becomes a number: a column whose affinity is numeric (INTEGER, REAL or
    // NUMERIC) stores a text that reads as a number as an INTEGER when it is one that fits, else as a REAL, which keeps
    // 15 digits. A text that does not read as a number is kept as it is, whatever the column declares.
    private bool[]? _textBecomesNumber;

    private async ValueTask<bool[]> TextBecomesNumberAsync(CancellationToken ct)
    {
        var target = await InspectTargetAsync(ct);
        return _columns!.Select(c =>
            target?.Columns.FirstOrDefault(t => string.Equals(t.Name, c.Name, StringComparison.OrdinalIgnoreCase)) is { } column
            && HasNumericAffinity(column.NativeType)).ToArray();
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

    private static object? ToBindValue(object? value) => value switch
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
    /// Inserts the records of a batch one by one, which is how SQLite takes them, in one transaction: a cell reads
    /// as its column's reading (<see cref="ArrowTypeMap.CompileValueReader"/>), compiled once per column of the
    /// batch. The writer owns the batch and disposes it.
    /// </summary>
    public override async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        using (batch)
        {
            if (batch.Length == 0) return;
            var cells = new Func<int, object?>[batch.ColumnCount];
            for (var i = 0; i < cells.Length; i++)
                cells[i] = ArrowTypeMap.CompileValueReader(batch.Column(i), batch.Schema.GetFieldByIndex(i));
            await InterruptibleCall.RunAsync(Interrupt, () => InsertAsync(batch.Length, (row, column) => cells[column](row), ct), ct);
        }
    }

    private async Task InsertAsync(int count, Func<int, int, object?> cell, CancellationToken ct)
    {
        if (_connection!.State != ConnectionState.Open) await ((DbConnection)_connection).OpenAsync(ct);

        await using var transaction = await ((DbConnection)_connection).BeginTransactionAsync(ct);

        var paramNames = string.Join(", ", Enumerable.Range(0, _columns!.Count).Select(i => $"@p{i}"));
        var columnNames = string.Join(", ", _columns.Select(c => SqlIdentifierHelper.GetSafeIdentifier(_dialect, c)));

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
            sql.Append(_dialect.BuildParameterizedConflictClause(_keyColumns, _columns));
        }
        else
        {
            sql.Append($"INSERT INTO {_quotedTargetTableName} ({columnNames}) VALUES ({paramNames})");
        }

        cmd.CommandText = sql.ToString();
        _decimalBecomesDouble ??= await DecimalBecomesDoubleAsync(ct);
        _textBecomesNumber ??= await TextBecomesNumberAsync(ct);

        for (int i = 0; i < _columns.Count; i++)
        {
            cmd.Parameters.Add(new SqliteParameter($"@p{i}", null));
        }

        for (var row = 0; row < count; row++)
        {
            _recordsWritten++;
            for (int i = 0; i < _columns.Count; i++)
            {
                var value = cell(row, i);
                // SQLite stores a NaN as NULL, with no error of its own.
                if (value is double.NaN or float.NaN)
                    throw new ColumnValueRefusedException(
                        $"Record {_recordsWritten}", _columns[i].Name, value.GetType().Name.ToLowerInvariant(),
                        "holds NaN, which SQLite stores as NULL",
                        "Filter the value out, or read the column as text: declare it 'string', or cast it in the source query.");
                if (value is decimal number && _decimalBecomesDouble[i]
                    && !TextNumber.DoubleHolds(number.ToString(CultureInfo.InvariantCulture), out _))
                    throw new ColumnValueRefusedException(
                        $"Record {_recordsWritten}", _columns[i].Name, "decimal",
                        "holds a number a SQLite REAL column would round",
                        "Keep it as text: declare the column 'string', or cast it in the source query.");
                if (value is string text && _textBecomesNumber[i] && RoundedAsNumber(text))
                    throw new ColumnValueRefusedException(
                        $"Record {_recordsWritten}", _columns[i].Name, "string",
                        "holds a number this column's numeric affinity would store as a REAL, which rounds it",
                        "Keep it as text: write it to a TEXT column, or round it in the source query.");
                cmd.Parameters[i].Value = ToBindValue(CompositeCellJson.RenderIfComposite(value)) ?? DBNull.Value;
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
                _typeMapper.MapFromProviderType(dataType),
                !notNull && !isPk,
                isPk,
                false,
                ExtractMaxLength(dataType)
            ));
        }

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
