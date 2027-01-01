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
        => ColumnTypeRefusals.Collect(schema, f => ColumnTypeRefusals.WideInteger(f) ?? SqlServerColumns.Refusal(f));

    private readonly SqlServerWriterOptions _options;
    private readonly ILogger<SqlServerDataWriter> _logger;
    private readonly ITypeMapper _typeMapper;
    private readonly ISqlDialect _dialect = new SqlServerDialect();
    private readonly List<string> _keyColumns = new();
    private SqlBulkCopy? _bulkCopy;

    public override ISqlDialect Dialect => _dialect;

    protected override ITypeMapper GetTypeMapper() => _typeMapper;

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

        // A table that does not exist is made in dbo by default.
        return await ResolveTableNativeAsync((SqlConnection)_connection!, _options.Table, ct)
            ?? (placed.Schema.Length == 0 ? ("dbo", placed.Table) : placed);
    }

    private static async Task<(string Schema, string Table)?> ResolveTableNativeAsync(SqlConnection connection, string inputName, CancellationToken ct)
    {
        using var cmd = CatalogCommand(connection, @"
            SELECT
                OBJECT_SCHEMA_NAME(OBJECT_ID(@input)),
                OBJECT_NAME(OBJECT_ID(@input))
            WHERE OBJECT_ID(@input) IS NOT NULL", ("@input", inputName));

        using var reader = await cmd.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) && !reader.IsDBNull(0) && !reader.IsDBNull(1)
            ? (reader.GetString(0), reader.GetString(1))
            : null;
    }

    private static SqlCommand CatalogCommand(SqlConnection connection, string sql, params (string Name, string Value)[] parameters)
    {
        var cmd = new SqlCommand(sql, connection) { CommandTimeout = 600 };
        foreach (var (name, value) in parameters) cmd.Parameters.AddWithValue(name, value);
        return cmd;
    }

    protected override TargetConversion.Column Holding(TargetConversion.Column column, PipeColumnInfo source)
        => column with { Keep = SqlServerColumns.KeepOf(column.SourceName, column.Target.NativeType) };

    /// <remarks>
    /// EnableStreaming stays off. With it, SqlBulkCopy reads a MAX column through GetStream or GetTextReader instead of GetValue:
    /// each value the reader holds is copied once more, and a value that is not text reaches GetString, which cannot cast it,
    /// where GetValue lets the bulk copy convert it to the column's type.
    /// </remarks>
    private SqlBulkCopy BulkCopyInto(string table, TargetConversion conversion, SqlBulkCopyOptions options = SqlBulkCopyOptions.Default)
    {
        var copy = new SqlBulkCopy((SqlConnection)_connection!,
            options | SqlBulkCopyOptions.TableLock | SqlBulkCopyOptions.UseInternalTransaction, null)
        {
            DestinationTableName = table,
            BatchSize = 0,
            BulkCopyTimeout = 0
        };
        foreach (var name in conversion.Columns.Select(c => c.Target.Name)) copy.ColumnMappings.Add(name, name);
        return copy;
    }

    protected override async ValueTask OnInitializedAsync(CancellationToken ct)
    {
        if (RequiresPrimaryKey()) await ResolveKeysAsync(_keyColumns, ct);
    }

    /// <summary>A run that creates the same table at the same time may be first (error 2714): the table is there, as it made it.</summary>
    protected override async Task EnsureTableExistsBaseAsync(CancellationToken ct)
    {
        try
        {
            await base.EnsureTableExistsBaseAsync(ct);
        }
        catch (SqlException ex) when (ex.Number == 2714)
        {
            InvalidateSchemaCache();
        }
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

    protected override string AddColumnKeyword => "ADD";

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

            var conversion = await ConversionAsync(ct);
            using var reader = new ObjectListDataReader(conversion, batch);
            if (RequiresPrimaryKey())
            {
                await MergeAsync(conversion, reader, ct);
                return;
            }

            // Without CheckConstraints a bulk load skips the target's CHECK and FOREIGN KEY constraints,
            // writes the rows they refuse with exit 0 and leaves each constraint untrusted. The staging
            // copy of a merge needs no option: the staging table holds no constraint, and the MERGE into
            // the target is an ordinary statement the constraints check.
            _bulkCopy ??= BulkCopyInto(_quotedTargetTableName, conversion, SqlBulkCopyOptions.CheckConstraints);
            await _bulkCopy.WriteToServerAsync(reader, ct);
        }
    }

    private async Task MergeAsync(TargetConversion conversion, IDataReader reader, CancellationToken ct)
    {
        var stageTable = $"#Stage_{Guid.NewGuid():N}";
        await ExecuteNonQueryAsync($"SELECT TOP 0 * INTO [{stageTable}] FROM {_quotedTargetTableName}", ct);

        try
        {
            using var stageBulk = BulkCopyInto(stageTable, conversion);
            await stageBulk.WriteToServerAsync(reader, ct);

            var spec = new MergeSpec(
                QuotedTargetTable: _quotedTargetTableName,
                SourceTable: stageTable,
                KeyColumns: _keyColumns,
                Columns: conversion.Columns.Select(c => _columns![c.Ordinal]).ToList(),
                Mode: _options.Strategy == SqlServerWriteStrategy.Ignore ? MergeMode.Ignore : MergeMode.Upsert);
            await ExecuteNonQueryAsync(_dialect.BuildStagingMerge(spec), ct);
        }
        finally
        {
            try { await ExecuteNonQueryAsync($"DROP TABLE IF EXISTS [{stageTable}]", ct); } catch { }
        }
    }

    protected override async Task<TargetSchemaInfo?> InspectTargetInternalAsync(CancellationToken ct = default)
    {
        // A connection of its own: the writer's may hold a transaction, or a bulk copy.
        await using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync(ct);

        var resolved = await ResolveTableNativeAsync(connection, _options.Table, ct);
        if (resolved == null) return new TargetSchemaInfo([], false, null, null, null);
        var (schema, table) = resolved.Value;

        SqlCommand OfTable(string sql) => CatalogCommand(connection, sql, ("@Schema", schema), ("@Table", table));

        var cols = new List<TargetColumnInfo>();
        using (var colCmd = OfTable(@"
            SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, DATETIME_PRECISION,
                   COALESCE(COLLATION_NAME, CONVERT(sysname, DATABASEPROPERTYEX(DB_NAME(), 'Collation'))),
                   CASE WHEN COLUMN_DEFAULT IS NOT NULL OR DATA_TYPE = 'timestamp'
                          OR COLUMNPROPERTY(T.ID, COLUMN_NAME, 'IsIdentity') = 1 OR COLUMNPROPERTY(T.ID, COLUMN_NAME, 'IsComputed') = 1
                          OR COLUMNPROPERTY(T.ID, COLUMN_NAME, 'GeneratedAlwaysType') > 0 THEN 1 ELSE 0 END
            FROM INFORMATION_SCHEMA.COLUMNS
            CROSS APPLY (SELECT OBJECT_ID(QUOTENAME(TABLE_SCHEMA) + '.' + QUOTENAME(TABLE_NAME)) AS ID) T
            WHERE TABLE_SCHEMA = @Schema AND TABLE_NAME = @Table
            ORDER BY ORDINAL_POSITION"))
        using (var reader = await colCmd.ExecuteReaderAsync(ct))
        {
            int? NumberAt(int ordinal) => reader.IsDBNull(ordinal) ? null : Convert.ToInt32(reader[ordinal]);

            while (await reader.ReadAsync(ct))
            {
                var name = reader.GetString(0);
                var type = reader.GetString(1);
                var nullable = reader.GetString(2) == "YES";
                var field = _typeMapper.FieldOf(name, type, NumberAt(4), NumberAt(5), nullable);
                var isCaseSensitive = !reader.IsDBNull(7) && reader.GetString(7).Contains("_CS", StringComparison.OrdinalIgnoreCase);

                cols.Add(new TargetColumnInfo(name, type, field, nullable, false, false, NumberAt(3), isCaseSensitive)
                {
                    FractionDigits = NumberAt(6),
                    IsFilledByDatabase = reader.GetInt32(8) == 1
                });
            }
        }

        async Task<List<string>?> ColumnsUnderAsync(string constraint)
        {
            using var cmd = OfTable($@"
                SELECT KCU.COLUMN_NAME
                FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS TC
                JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE KCU ON TC.CONSTRAINT_NAME = KCU.CONSTRAINT_NAME
                    AND TC.TABLE_SCHEMA = KCU.TABLE_SCHEMA
                WHERE TC.CONSTRAINT_TYPE = '{constraint}'
                  AND TC.TABLE_SCHEMA = @Schema
                  AND TC.TABLE_NAME = @Table
                ORDER BY KCU.ORDINAL_POSITION");
            var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct)) names.Add(reader.GetString(0));
            return names.Count > 0 ? names.ToList() : null;
        }

        using var countCmd = OfTable(@"
            SELECT SUM(p.rows)
            FROM sys.partitions p
            JOIN sys.tables t ON p.object_id = t.object_id
            JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE t.name = @Table AND s.name = @Schema AND p.index_id < 2");
        var rows = await countCmd.ExecuteScalarAsync(ct);

        return new TargetSchemaInfo(cols, true, rows is null or DBNull ? null : Convert.ToInt64(rows), null,
            await ColumnsUnderAsync("PRIMARY KEY"), await ColumnsUnderAsync("UNIQUE"), IsRowCountEstimate: true);
    }

    /// <summary>
    /// SQL Server indexes no NVARCHAR(MAX), and no key over 900 bytes: a string column of the PRIMARY KEY is an NVARCHAR(450), the
    /// longest that fits.
    /// </summary>
    protected override string KeyTypeOf(string nativeType)
        => nativeType.Equals("NVARCHAR(MAX)", StringComparison.OrdinalIgnoreCase) ? "NVARCHAR(450)" : nativeType;

    public override string? GetWriteStrategy() => _options.Strategy.ToString();
    protected override string? GetRequestedKeySpec() => _options.Key;
    protected override string? GetRequestedTableSpec() => _options.Table;
}
