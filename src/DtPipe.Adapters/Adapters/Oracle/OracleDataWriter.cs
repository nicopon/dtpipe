using Apache.Arrow;
using DtPipe.Adapters.Shared.Abstractions;
using DtPipe.Adapters.Shared.Infrastructure;
using Oracle.ManagedDataAccess.Client;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using System.Data;
using System.Text;
using DtPipe.Adapters.Oracle;
using Microsoft.Extensions.Logging;
using DtPipe.Core.Helpers;

public sealed class OracleDataWriter : BaseSqlDataWriter, IColumnTypeGate, IHoldsDeclaredColumns
{
    /// <summary>A column the type table has no row for is refused (<see cref="OracleColumns.Refusal"/>).</summary>
    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Apache.Arrow.Schema schema)
        => ColumnTypeRefusals.Collect(schema, f => ColumnTypeRefusals.WideInteger(f) ?? OracleColumns.Refusal(f));

    private readonly OracleWriterOptions _options;
    private readonly ILogger<OracleDataWriter> _logger;
    private readonly ITypeMapper _typeMapper;
    private OracleBulkCopy? _bulkCopy;
    private OracleCommand? _insertCommand;
    private OracleParameter[]? _insertParameters;
    private OracleCommand? _mergeCommand;
    private OracleParameter[]? _mergeParameters;
    // The batches read as the target's columns.
    private TargetConversion? _conversion;

    // Helper property to avoid casting _connection everywhere
    private OracleConnection OracleConnection => (OracleConnection)_connection!;

    private List<string> _keyColumns = new();

    public override ISqlDialect Dialect => new DtPipe.Adapters.Oracle.OracleDialect();

    public override bool RequiresTargetInspection => _options.Strategy != OracleWriteStrategy.Recreate;

    protected override ITypeMapper GetTypeMapper() => _typeMapper;

    public OracleDataWriter(string connectionString, OracleWriterOptions options, ILogger<OracleDataWriter> logger, ITypeMapper typeMapper)
        : base(connectionString)
    {
        _options = options;
        _logger = logger;
        _typeMapper = typeMapper;
        if (_logger.IsEnabled(LogLevel.Debug)) _logger.LogDebug("OracleDataWriter created");
    }

    #region BaseSqlDataWriter Implementation

    protected override async Task<TargetSchemaInfo?> InspectTargetInternalAsync(CancellationToken ct = default)
    {
        // An empty schema is the session's own.
        var (schema, table) = await PlaceRequestedTableAsync(ct);
        return await new OracleSchemaInspector(_connectionString, schema, table, _logger).InspectTargetAsync(ct);
    }

    protected override IDbConnection CreateConnection(string connectionString)
        => new OracleConnection(connectionString);

    protected override async Task<(string Schema, string Table)> ResolveTargetTableAsync(CancellationToken ct)
    {
        var placed = await PlaceRequestedTableAsync(ct);
        try
        {
            var resolved = await OracleSchemaInspector.ResolveTargetTableAsync(OracleConnection, _options.Table, ct);
            return (resolved.Schema, resolved.Table);
        }
        catch (OracleException ex) when (ex.Number == 6550 || ex.Number == 6564 || ex.Message.Contains("ORA-06550") || ex.Message.Contains("ORA-06564"))
        {
            // Object doesn't exist yet
            return placed;
        }
    }

    protected override async Task<TargetSchemaInfo?> ApplyWriteStrategyAsync(string resolvedSchema, string resolvedTable, CancellationToken ct)
    {
        var result = _options.Strategy switch
        {
            OracleWriteStrategy.Recreate => await ApplyRecreateStrategyAsync(ct),
            OracleWriteStrategy.Truncate => await ApplyTruncateStrategyAsync(ct),
            OracleWriteStrategy.DeleteThenInsert => await ApplyDeleteThenInsertStrategyAsync(ct),
            _ => await ApplyAppendStrategyAsync(ct),
        };

        if (_options.Strategy is OracleWriteStrategy.Upsert or OracleWriteStrategy.Ignore)
        {
            await ResolveKeysAsync(_keyColumns, ct);
        }

        return result;
    }

    protected override async ValueTask OnInitializedAsync(CancellationToken ct)
    {
        _conversion = await ConversionAsync(ct);
        InitializeCommands(_conversion.Columns);
    }

    protected override async Task ExecuteDropTableSafeAsync(CancellationToken ct)
    {
        try
        {
            await ExecuteNonQueryAsync(GetDropTableSql(_quotedTargetTableName), ct);
        }
        catch (OracleException ex) when (ex.Number == 942) { /* ORA-00942: table or view does not exist */ }
    }

    /// <summary>
    /// A TIMESTAMP WITH TIME ZONE or WITH LOCAL TIME ZONE reads as a moment and holds an instant: the instant is written there,
    /// with its offset, whatever the source sends, since a moment bound to it takes the session's zone, the host's.
    /// </summary>
    protected override TargetConversion.Column Holding(TargetConversion.Column column, PipeColumnInfo source)
        => column.Target.NativeType.Contains("TIME ZONE", StringComparison.OrdinalIgnoreCase)
            ? column with { Target = column.Target with { Field = TargetField.Of(column.Target.Name, typeof(DateTimeOffset), null, null, column.Target.IsNullable) } }
            : column with { Keep = OracleColumns.KeepOf(column.SourceName, column.Target, _options.InsertMode == OracleInsertMode.Bulk) };

    protected override string GetTruncateTableSql(string tableName)
        => $"TRUNCATE TABLE {tableName}";

    protected override string GetDropTableSql(string tableName)
        => $"DROP TABLE {tableName}";

    protected override string AddColumnKeyword => "ADD";

    /// <summary>
    /// Binds a batch a column at a time, which is what the driver's array binding takes, each cell read as its target's
    /// column. The writer owns the batch and disposes it.
    /// </summary>
    public override async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        using (batch)
        {
            if (batch.Length > 0) await WriteAsync(batch, ct);
        }
    }

    private async ValueTask WriteAsync(RecordBatch batch, CancellationToken ct)
    {
        if (_conversion is null) throw new InvalidOperationException("Not initialized");
        var rowCount = batch.Length;

        if (_options.Strategy == OracleWriteStrategy.Upsert || _options.Strategy == OracleWriteStrategy.Ignore)
        {
            if (_mergeCommand == null || _mergeParameters == null) throw new InvalidOperationException("Merge command not initialized");

            if (_logger.IsEnabled(LogLevel.Debug))
                _logger.LogDebug("Executing Merge for batch of {Count} rows", rowCount);
            _mergeCommand.ArrayBindCount = rowCount;
            BindColumns(_mergeParameters, _conversion.Read(batch), rowCount);
            await _mergeCommand.ExecuteNonQueryAsync(ct);
            return;
        }

        var effectiveMode = _options.InsertMode ?? OracleInsertMode.Standard;

        if (effectiveMode == OracleInsertMode.Standard || effectiveMode == OracleInsertMode.Append)
        {
            // Standard/Append INSERT using Array Binding
            if (_insertCommand == null || _insertParameters == null)
                throw new InvalidOperationException("Insert command not initialized");

            _insertCommand.ArrayBindCount = rowCount;
            BindColumns(_insertParameters, _conversion.Read(batch), rowCount);

            try
            {
                await _insertCommand.ExecuteNonQueryAsync(ct);
                if (_logger.IsEnabled(LogLevel.Debug))
                    _logger.LogDebug("Inserted {Count} rows via Array Binding ({Mode})...", rowCount, effectiveMode);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new InvalidOperationException($"Array Binding Insert Failed.{Environment.NewLine}SQL: {_insertCommand.CommandText}{Environment.NewLine}Error: {ex.Message}", ex);
            }
        }
        else
        {
            if (_bulkCopy == null) throw new InvalidOperationException("BulkCopy not initialized");

            _bulkCopy.BatchSize = rowCount;
            if (_logger.IsEnabled(LogLevel.Debug))
                _logger.LogDebug("Starting BulkCopy for batch of {Count} rows into {Table}", rowCount, _quotedTargetTableName);
            var watch = System.Diagnostics.Stopwatch.StartNew();

            // The bulk copy reads a record at a time the values the array binding binds.
            using var dataReader = new ObjectListDataReader(_conversion, batch, OracleTypeConverter.ToBindValue);
            await Task.Run(() => _bulkCopy.WriteToServer(dataReader), ct);
            watch.Stop();
            if (_logger.IsEnabled(LogLevel.Debug))
                _logger.LogDebug("BulkCopy finished in {ElapsedMs}ms", watch.ElapsedMilliseconds);
        }
    }

    /// <summary>
    /// Binds each column's cells as one array of its parameter. Used by both Insert (Array Binding) and Merge (MERGE SQL) paths.
    /// </summary>
    private static void BindColumns(OracleParameter[] parameters, IReadOnlyList<TargetCells> cells, int rowCount)
    {
        for (var column = 0; column < parameters.Length; column++)
        {
            var cell = cells[column].Reader();
            var values = new object[rowCount];
            for (var row = 0; row < rowCount; row++)
                values[row] = cell(row) is { } value ? OracleTypeConverter.ToBindValue(value) : DBNull.Value;
            parameters[column].Value = values;
        }
    }

    public override async ValueTask CompleteAsync(CancellationToken ct = default)
    {
        await ValueTask.CompletedTask;
    }


    protected override async ValueTask DisposeResourcesAsync()
    {
        if (_bulkCopy != null)
        {
            ((IDisposable)_bulkCopy).Dispose();
            _bulkCopy = null;
        }

        if (_insertCommand != null)
        {
            _insertCommand.Dispose();
            _insertCommand = null;
        }

        if (_mergeCommand != null)
        {
            _mergeCommand.Dispose();
            _mergeCommand = null;
        }

        await ValueTask.CompletedTask;
    }

    public override string? GetWriteStrategy() => _options.Strategy.ToString();

    protected override string? GetRequestedKeySpec() => _options.Key;

    protected override string? GetRequestedTableSpec() => _options.Table;

    public override bool RequiresPrimaryKey()
    {
        return _options.Strategy is
            OracleWriteStrategy.Upsert or
            OracleWriteStrategy.Ignore;
    }


    private void InitializeCommands(IReadOnlyList<TargetConversion.Column> placed)
    {
        // The columns written, under the names and the case of the table's.
        var columns = placed.Select(c => new PipeColumnInfo(c.Target.Field!, c.Target.IsCaseSensitive)).ToList();

        if (_options.Strategy == OracleWriteStrategy.Upsert || _options.Strategy == OracleWriteStrategy.Ignore)
        {
            bool isUpsert = _options.Strategy == OracleWriteStrategy.Upsert;
            foreach (var key in _keyColumns)
            {
                if (!columns.Any(c => string.Equals(c.Name, key, StringComparison.OrdinalIgnoreCase)))
                    throw new InvalidOperationException($"Key column '{key}' is not a column of both the source and {_quotedTargetTableName}.");
            }

            var mergeSql = OracleSqlBuilder.BuildMergeSql(
                _quotedTargetTableName,
                columns,
                _keyColumns,
                Dialect,
                isUpsert,
                _options.DateTimeMapping);

            if (_logger.IsEnabled(LogLevel.Debug))
                _logger.LogDebug("Generated MERGE SQL: {Sql}", mergeSql);

            _mergeCommand = OracleConnection.CreateCommand();
            _mergeCommand.BindByName = true;
            _mergeCommand.CommandText = mergeSql;

            _mergeParameters = AddParameters(_mergeCommand, placed);
        }
        else if (_options.InsertMode == OracleInsertMode.Bulk)
        {
            _bulkCopy = new OracleBulkCopy(OracleConnection);

            // IMPORTANT: OracleBulkCopy requires SEPARATE properties for schema and table.
            // It does NOT accept "SCHEMA.TABLE" in DestinationTableName.

            if (_quotedTargetTableName.Contains('.'))
            {
                var parts = _quotedTargetTableName.Split('.');
                // Remove quotes if present (e.g., "SYSTEM"."MyTable" -> SYSTEM, MyTable)
                var schema = parts[0].Trim('"');
                var table = parts[1].Trim('"');

                _bulkCopy.DestinationSchemaName = schema;
                _bulkCopy.DestinationTableName = table;
            }
            else
            {
                // No schema prefix, use table name only (defaults to connection user's schema)
                _bulkCopy.DestinationTableName = _quotedTargetTableName.Trim('"');
            }

            _bulkCopy.BulkCopyTimeout = 0;
            foreach (var col in columns)
            {
                _bulkCopy.ColumnMappings.Add(col.Name, SqlIdentifierHelper.GetSafeIdentifier(Dialect, col));
            }
        }
        else
        {
            bool useAppendHint = _options.InsertMode == OracleInsertMode.Append;
            var insertSql = OracleSqlBuilder.BuildInsertSql(
                _quotedTargetTableName,
                columns,
                Dialect,
                useAppendHint,
                _options.DateTimeMapping);

            if (_logger.IsEnabled(LogLevel.Debug))
                _logger.LogDebug("Generated Insert SQL: {Sql}", insertSql);

            _insertCommand = OracleConnection.CreateCommand();
            _insertCommand.BindByName = true;
            _insertCommand.CommandText = insertSql;

            _insertParameters = AddParameters(_insertCommand, placed);
        }
    }

    // A parameter per column written, of the type its column takes: a BLOB is not bound as a RAW is.
    private static OracleParameter[] AddParameters(OracleCommand command, IReadOnlyList<TargetConversion.Column> placed)
    {
        var parameters = new OracleParameter[placed.Count];
        for (var i = 0; i < parameters.Length; i++)
        {
            parameters[i] = command.CreateParameter();
            parameters[i].ParameterName = $"v{i}";
            parameters[i].OracleDbType = OracleColumns.BindTypeOf(placed[i].Target.NativeType);
            command.Parameters.Add(parameters[i]);
        }
        return parameters;
    }

    #endregion


}
