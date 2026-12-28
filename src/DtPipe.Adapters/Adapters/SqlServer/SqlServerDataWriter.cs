using System.Data;
using System.Text;
using Apache.Arrow;
using DtPipe.Adapters.Shared.Abstractions;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Models;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.SqlServer;

public class SqlServerDataWriter : BaseSqlDataWriter, IColumnTypeGate, IHoldsDeclaredColumns
{
    /// <summary>
    /// An integer column the type table has no row for is refused, never widened (<see cref="SqlServerColumns.Refusal"/>).
    /// </summary>
    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Apache.Arrow.Schema schema)
        => DtPipe.Adapters.Shared.Infrastructure.ColumnTypeRefusals.Collect(schema, f =>
            DtPipe.Adapters.Shared.Infrastructure.ColumnTypeRefusals.WideInteger(f) ?? SqlServerColumns.Refusal(f));

    private readonly SqlServerWriterOptions _options;
    private SqlBulkCopy? _bulkCopy;
    private bool _isDbCaseSensitive = false;
    private readonly ILogger<SqlServerDataWriter> _logger;

    // Explicit backing field for dialect to implement abstract property
    private readonly ISqlDialect _dialect = new DtPipe.Adapters.SqlServer.SqlServerDialect();
    public override ISqlDialect Dialect => _dialect;

    public override bool RequiresTargetInspection => _options.Strategy != SqlServerWriteStrategy.Recreate;
    // The batches read as the target's columns.
    private TargetConversion? _conversion;

    protected override ITypeMapper GetTypeMapper() => _typeMapper;

    private readonly ITypeMapper _typeMapper;

    public SqlServerDataWriter(string connectionString, SqlServerWriterOptions options, ILogger<SqlServerDataWriter> logger, ITypeMapper typeMapper) : base(connectionString)
    {
        _options = options;
        _logger = logger;
        _typeMapper = typeMapper;
    }

    protected override IDbConnection CreateConnection(string connectionString)
    {
        return new SqlConnection(connectionString);
    }


    protected override async Task<string?> OwnDatabaseAsync(CancellationToken ct)
    {
        await EnsureConnectionOpenAsync(ct);
        return _connection!.Database;
    }

    protected override async Task<(string Schema, string Table)> ResolveTargetTableAsync(CancellationToken ct)
    {
        var placed = await PlaceRequestedTableAsync(ct);

        // 1. Try native resolution using OBJECT_SCHEMA_NAME/OBJECT_NAME
        var resolved = await ResolveTableNativeAsync(_connection as SqlConnection, _options.Table, ct);
        if (resolved != null)
        {
            return resolved.Value;
        }

        // 2. A table that does not exist, in dbo by default
        return placed.Schema.Length == 0 ? ("dbo", placed.Table) : placed;
    }

    private static async Task<(string Schema, string Table)?> ResolveTableNativeAsync(SqlConnection? connection, string inputName, CancellationToken ct)
    {
        if (connection == null) return null;

        var sql = @"
            SELECT
                OBJECT_SCHEMA_NAME(OBJECT_ID(@input)),
                OBJECT_NAME(OBJECT_ID(@input))
            WHERE OBJECT_ID(@input) IS NOT NULL";

        using var cmd = new SqlCommand(sql, connection);
        cmd.CommandTimeout = 600;
        cmd.Parameters.AddWithValue("@input", inputName);

        using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            if (!reader.IsDBNull(0) && !reader.IsDBNull(1))
            {
                return (reader.GetString(0), reader.GetString(1));
            }
        }
        return null;
    }

    protected override TargetConversion.Column Holding(TargetConversion.Column column, PipeColumnInfo source)
        => column with { Keep = SqlServerColumns.KeepOf(column.SourceName, column.Target.NativeType) };

    private async Task EnsureBulkCopyInitializedAsync(CancellationToken ct)
    {
        if (_bulkCopy != null) return;

        _conversion = await ConversionAsync(ct);

        // Without CheckConstraints a bulk load skips the target's CHECK and FOREIGN KEY constraints,
        // writes the rows they refuse with exit 0 and leaves each constraint untrusted. The staging
        // copies of Upsert and Ignore need no option: the staging table holds no constraint, and
        // the MERGE into the target is an ordinary statement the constraints check.
        // EnableStreaming stays off, here and on the staging copy. With it, SqlBulkCopy reads a MAX
        // column through GetStream or GetTextReader instead of GetValue: each value the reader holds
        // is copied once more, and a value that is not text reaches GetString, which cannot cast it,
        // where GetValue lets the bulk copy convert it to the column's type.
        _bulkCopy = new SqlBulkCopy((SqlConnection)_connection!,
            SqlBulkCopyOptions.TableLock | SqlBulkCopyOptions.UseInternalTransaction | SqlBulkCopyOptions.CheckConstraints, null)
        {
            DestinationTableName = _quotedTargetTableName,
            BatchSize = 0,
            BulkCopyTimeout = 0
        };

        // Map columns by name
        foreach (var col in _conversion.Columns.Select(c => c.Target.Name))
        {
            _bulkCopy.ColumnMappings.Add(col, col);
        }
    }

    protected override async Task<TargetSchemaInfo?> ApplyWriteStrategyAsync(string resolvedSchema, string resolvedTable, CancellationToken ct)
    {
        if (_options.Strategy == SqlServerWriteStrategy.Recreate)
        {
            return await ApplyRecreateStrategyAsync(ct);
        }
        else if (_options.Strategy == SqlServerWriteStrategy.Truncate)
        {
            return await ApplyTruncateStrategyAsync(ct);
        }
        else if (_options.Strategy == SqlServerWriteStrategy.DeleteThenInsert)
        {
            return await ApplyDeleteThenInsertStrategyAsync(ct);
        }
        else
        {
            // Append/Upsert/Ignore
            var schemaInfo = await ApplyAppendStrategyAsync(ct);
            if (_options.Strategy == SqlServerWriteStrategy.Upsert || _options.Strategy == SqlServerWriteStrategy.Ignore)
            {
                await AnalyzeKeysAsync(ct);
            }
            return schemaInfo;
        }
    }

    protected override async Task EnsureTableExistsBaseAsync(CancellationToken ct)
    {
        var existing = await InspectTargetAsync(ct);
        if (existing?.Exists != true)
        {
            var createSql = GetCreateTableSql(_quotedTargetTableName, _columns!);
            try
            {
                await ExecuteNonQueryAsync(createSql, ct);
                InvalidateSchemaCache();
            }
            catch (SqlException ex) when (ex.Number == 2714) { /* Ignore race */ }
        }
    }

    private List<string> _keyColumns = new();

    private async Task AnalyzeKeysAsync(CancellationToken ct)
    {
        await base.ResolveKeysAsync(_keyColumns, ct);
    }

    public override async ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
    {
        await EnsureConnectionOpenAsync(ct);
        using var cmd = new SqlCommand(command, (SqlConnection)_connection!);
        cmd.CommandTimeout = 0; // Disable timeout for maintenance commands
        await InterruptibleCall.RunAsync(cmd.Cancel, () => cmd.ExecuteNonQueryAsync(ct), ct);
    }

    protected override ValueTask DisposeResourcesAsync()
    {
        if (_bulkCopy is IDisposable d) d.Dispose();
        return ValueTask.CompletedTask;
    }

    protected override string GetTruncateTableSql(string tableName) => $"TRUNCATE TABLE {tableName}";
    protected override string GetDropTableSql(string tableName) => $"DROP TABLE {tableName}";

    protected override string AddColumnKeyword => "ADD";

    protected override async ValueTask OnInitializedAsync(CancellationToken ct)
    {
        await DetectDatabaseCollationAsync(ct);
    }

    /// <summary>
    /// SqlBulkCopy reads each cell of the batch as its Arrow reading (an <c>arrow.uuid</c> column as a
    /// <see cref="Guid"/>). A cell of the column's own type goes as it is, and one of a number type the column's
    /// holds whole is left to the bulk copy, which converts it exactly; any other goes through the column's
    /// converter, which gives the column's type or refuses.
    /// </summary>
    public override async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        // The writer owns the batch (IDataWriter contract) and disposes it here.
        using (batch)
        {
            if (batch.Length == 0) return;

            await EnsureBulkCopyInitializedAsync(ct);

            using var reader = new ObjectListDataReader(_conversion!, batch);
            if (_options.Strategy is SqlServerWriteStrategy.Upsert or SqlServerWriteStrategy.Ignore)
                await ExecuteMergeFromReaderAsync(reader, ct);
            else
                await _bulkCopy!.WriteToServerAsync(reader, ct);
        }
    }

    private async Task ExecuteMergeFromReaderAsync(IDataReader reader, CancellationToken ct)
    {
        var stageTable = $"#Stage_{Guid.NewGuid():N}";
        await ExecuteNonQueryAsync($"SELECT TOP 0 * INTO [{stageTable}] FROM {_quotedTargetTableName}", ct);

        try
        {
            using var stageBulk = new SqlBulkCopy(
                (SqlConnection)_connection!,
                SqlBulkCopyOptions.TableLock | SqlBulkCopyOptions.UseInternalTransaction,
                null)
            {
                DestinationTableName = stageTable,
                BatchSize = 0,
                BulkCopyTimeout = 0
            };

            foreach (var col in _conversion!.Columns.Select(c => c.Target.Name))
                stageBulk.ColumnMappings.Add(col, col);

            await stageBulk.WriteToServerAsync(reader, ct);
            await MergeFromStagingAsync(stageTable, ct);
        }
        finally
        {
            try { await ExecuteNonQueryAsync($"DROP TABLE IF EXISTS [{stageTable}]", ct); } catch { }
        }
    }

    private async Task MergeFromStagingAsync(string stagingTable, CancellationToken ct)
    {
        // F9: MERGE generation is dialect-owned.
        var mode = _options.Strategy switch
        {
            SqlServerWriteStrategy.Upsert => MergeMode.Upsert,
            SqlServerWriteStrategy.Ignore => MergeMode.Ignore,
            _ => MergeMode.Insert,
        };
        var spec = new MergeSpec(
            QuotedTargetTable: _quotedTargetTableName,
            SourceTable: stagingTable,
            KeyColumns: _keyColumns,
            Columns: _conversion!.Columns.Select(c => _columns![c.Ordinal]).ToList(),
            Mode: mode);

        await ExecuteNonQueryAsync(_dialect.BuildStagingMerge(spec), ct);
    }


    #region Helpers (Introspection & Collation) - Kept from original

    private async Task DetectDatabaseCollationAsync(CancellationToken ct)
    {
        if (_connection == null) return;
        try
        {
            var dbCmd = _connection.CreateCommand();
            dbCmd.CommandTimeout = 600;
            dbCmd.CommandText = "SELECT collation_name FROM sys.databases WHERE name = DB_NAME()";
            if (dbCmd is SqlCommand sqlCmd)
            {
                var result = await sqlCmd.ExecuteScalarAsync(ct);
                if (result != null && result != DBNull.Value)
                {
                    var collation = (string)result;
                    _isDbCaseSensitive = collation.Contains("_CS", StringComparison.OrdinalIgnoreCase);
                }
            }
        }
        catch { _isDbCaseSensitive = false; }
    }

    // ISchemaInspector ... (Kept similar to original but using _connection from base)
    protected override async Task<TargetSchemaInfo?> InspectTargetInternalAsync(CancellationToken ct = default)
    {
        // Create NEW connection for inspection to avoid interference with main connection state/transaction if any
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(ct);

        // Resolve target using native logic
        var resolved = await ResolveTableNativeAsync(connection, _options.Table, ct);
        if (resolved == null) return new TargetSchemaInfo([], false, null, null, null);

        var (schema, table) = resolved.Value;

        await DetectDatabaseCollationAsync(ct); // Update local state for CS check

        // 2. Get Columns
        var cols = new List<TargetColumnInfo>();
        {
            var colCmd = new SqlCommand(@"
                SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, COLLATION_NAME, DATETIME_PRECISION,
                       CASE WHEN COLUMN_DEFAULT IS NOT NULL OR DATA_TYPE = 'timestamp'
                              OR COLUMNPROPERTY(T.ID, COLUMN_NAME, 'IsIdentity') = 1 OR COLUMNPROPERTY(T.ID, COLUMN_NAME, 'IsComputed') = 1
                              OR COLUMNPROPERTY(T.ID, COLUMN_NAME, 'GeneratedAlwaysType') > 0 THEN 1 ELSE 0 END AS IS_FILLED
                FROM INFORMATION_SCHEMA.COLUMNS
                CROSS APPLY (SELECT OBJECT_ID(QUOTENAME(TABLE_SCHEMA) + '.' + QUOTENAME(TABLE_NAME)) AS ID) T
                WHERE TABLE_SCHEMA = @Schema AND TABLE_NAME = @Table
                ORDER BY ORDINAL_POSITION", connection);
            colCmd.CommandTimeout = 600;
            colCmd.Parameters.AddWithValue("@Schema", schema);
            colCmd.Parameters.AddWithValue("@Table", table);

            using var reader = await colCmd.ExecuteReaderAsync(ct);
            int nameIdx = reader.GetOrdinal("COLUMN_NAME");
            int typeIdx = reader.GetOrdinal("DATA_TYPE");
            int nullIdx = reader.GetOrdinal("IS_NULLABLE");
            int maxIdx = reader.GetOrdinal("CHARACTER_MAXIMUM_LENGTH");
            int precIdx = reader.GetOrdinal("NUMERIC_PRECISION");
            int scaleIdx = reader.GetOrdinal("NUMERIC_SCALE");
            int collIdx = reader.GetOrdinal("COLLATION_NAME");
            int dtPrecIdx = reader.FieldCount > 7 ? reader.GetOrdinal("DATETIME_PRECISION") : -1;
            int filledIdx = reader.GetOrdinal("IS_FILLED");

            while (await reader.ReadAsync(ct))
            {
                var name = reader.GetString(nameIdx);
                var type = reader.GetString(typeIdx);
                var nullable = reader.GetString(nullIdx) == "YES";
                var maxLength = reader.IsDBNull(maxIdx) ? null : (int?)Convert.ToInt32(reader[maxIdx]);
                var precision = reader.IsDBNull(precIdx) ? null : (int?)Convert.ToInt32(reader[precIdx]);
                var scale = reader.IsDBNull(scaleIdx) ? null : (int?)Convert.ToInt32(reader[scaleIdx]);
                var collation = reader.IsDBNull(collIdx) ? null : reader.GetString(collIdx);
                var datetimePrecision = (dtPrecIdx != -1 && !reader.IsDBNull(dtPrecIdx)) ? (int?)Convert.ToInt32(reader[dtPrecIdx]) : null;
                bool isColCaseSensitive = collation != null
                    ? collation.Contains("_CS", StringComparison.OrdinalIgnoreCase)
                    : _isDbCaseSensitive;

                cols.Add(new TargetColumnInfo(
                    name, type, _typeMapper.FieldOf(name, type, precision, scale, nullable), nullable, false, false, maxLength, isColCaseSensitive)
                {
                    FractionDigits = datetimePrecision,
                    IsFilledByDatabase = reader.GetInt32(filledIdx) == 1
                });
            }
        }

        // Get Primary Key
        var pkCols = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        {
            var pkCmd = new SqlCommand(@"
                SELECT KCU.COLUMN_NAME
                FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS TC
                JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE KCU ON TC.CONSTRAINT_NAME = KCU.CONSTRAINT_NAME
                    AND TC.TABLE_SCHEMA = KCU.TABLE_SCHEMA
                WHERE TC.CONSTRAINT_TYPE = 'PRIMARY KEY'
                  AND TC.TABLE_SCHEMA = @Schema
                  AND TC.TABLE_NAME = @Table
                ORDER BY KCU.ORDINAL_POSITION", connection);
            pkCmd.CommandTimeout = 600;
            pkCmd.Parameters.AddWithValue("@Schema", schema);
            pkCmd.Parameters.AddWithValue("@Table", table);
            using var pkReader = await pkCmd.ExecuteReaderAsync(ct);
            while (await pkReader.ReadAsync(ct)) pkCols.Add(pkReader.GetString(0));
        }

        // Get Unique Columns
        var uniqueCols = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        {
            var uqCmd = new SqlCommand(@"
                SELECT KCU.COLUMN_NAME
                FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS TC
                JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE KCU ON TC.CONSTRAINT_NAME = KCU.CONSTRAINT_NAME
                    AND TC.TABLE_SCHEMA = KCU.TABLE_SCHEMA
                WHERE TC.CONSTRAINT_TYPE = 'UNIQUE'
                  AND TC.TABLE_SCHEMA = @Schema
                  AND TC.TABLE_NAME = @Table
                ORDER BY KCU.ORDINAL_POSITION", connection);
            uqCmd.CommandTimeout = 600;
            uqCmd.Parameters.AddWithValue("@Schema", schema);
            uqCmd.Parameters.AddWithValue("@Table", table);
            using var uqReader = await uqCmd.ExecuteReaderAsync(ct);
            while (await uqReader.ReadAsync(ct)) uniqueCols.Add(uqReader.GetString(0));
        }

        // Get Row Count Estimate
        var countCmd = new SqlCommand(@"
            SELECT SUM(p.rows)
            FROM sys.partitions p
            JOIN sys.tables t ON p.object_id = t.object_id
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE t.name = @Table AND s.name = @Schema AND p.index_id < 2", connection);
        countCmd.CommandTimeout = 600;
        countCmd.Parameters.AddWithValue("@Schema", schema);
        countCmd.Parameters.AddWithValue("@Table", table);
        var countResult = await countCmd.ExecuteScalarAsync(ct);
        long? rowCount = countResult != null && countResult != DBNull.Value ? Convert.ToInt64(countResult) : null;

        return new TargetSchemaInfo(cols, true, rowCount, null, pkCols.Count > 0 ? pkCols.ToList() : null, uniqueCols.Count > 0 ? uniqueCols.ToList() : null, IsRowCountEstimate: true);
    }


    #endregion

    /// <summary>
    /// SQL Server does not allow NVARCHAR(MAX) as a PRIMARY KEY / index key column (900-byte limit).
    /// For key columns, substitute NVARCHAR(450) — the largest NVARCHAR length that fits in an index.
    /// Non-key string columns keep NVARCHAR(MAX).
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

        for (int i = 0; i < colList.Count; i++)
        {
            if (i > 0) sb.Append(", ");
            var col = colList[i];
            var safeName = SqlIdentifierHelper.GetSafeIdentifier(Dialect, col);
            var nativeType = GetTypeMapper().NativeTypeOf(col.Field);
            if (keySet.Contains(col.Name) && nativeType.Equals("NVARCHAR(MAX)", StringComparison.OrdinalIgnoreCase))
                nativeType = "NVARCHAR(450)";
            sb.Append($"{safeName} {nativeType}");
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

        sb.Append(")");
        return sb.ToString();
    }

    // IKeyValidator methods
    public override string? GetWriteStrategy() => _options.Strategy.ToString();
    protected override string? GetRequestedKeySpec() => _options.Key;

    protected override string? GetRequestedTableSpec() => _options.Table;
    public override bool RequiresPrimaryKey() => _options.Strategy is SqlServerWriteStrategy.Upsert or SqlServerWriteStrategy.Ignore;
}
