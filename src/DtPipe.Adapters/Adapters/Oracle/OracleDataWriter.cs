using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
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
    private Func<object?, object?>[]? _converters;

    // Helper property to avoid casting _connection everywhere
    private OracleConnection OracleConnection => (OracleConnection)_connection!;

    // Maps column names to target DB types (e.g. "ID" -> OracleDbType.Raw)
    private Dictionary<string, OracleDbType>? _targetColumnTypes;

    // What each target column keeps of a value and its type as Oracle spells it, by name, and the source's columns, read
    // before the columns take the target's types: the converters judge a value of the one against the other.
    private Dictionary<string, ColumnKeeps>? _targetKeeps;
    private Dictionary<string, string>? _nativeTypes;
    private PipeColumnInfo[]? _sourceColumns;

    // The target columns that hold an instant (WITH TIME ZONE, WITH LOCAL TIME ZONE), by name, which the type map reads
    // as DateTime. The converter writes an instant there, with its offset, whatever the source sends: a DateTime bound
    // to such a column takes the session's zone, the host's.
    private HashSet<string>? _instantColumns;

    private List<string> _keyColumns = new();
    private List<int> _keyIndices = new();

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
        return await new OracleSchemaInspector(_connectionString, _options.Table, _logger).InspectTargetAsync(ct);
    }

    protected override IDbConnection CreateConnection(string connectionString)
        => new OracleConnection(connectionString);

    protected override async Task<(string Schema, string Table)> ResolveTargetTableAsync(CancellationToken ct)
    {
        try
        {
            var resolved = await OracleSchemaInspector.ResolveTargetTableAsync(OracleConnection, _options.Table, ct);
            return (resolved.Schema, resolved.Table);
        }
        catch (OracleException ex) when (ex.Number == 6550 || ex.Number == 6564 || ex.Message.Contains("ORA-06550") || ex.Message.Contains("ORA-06564"))
        {
            // Object doesn't exist yet - return raw input
            return ("", _options.Table);
        }
    }

    protected override async Task<TargetSchemaInfo?> ApplyWriteStrategyAsync(string resolvedSchema, string resolvedTable, CancellationToken ct)
    {
        _sourceColumns = _columns!.ToArray();
        TargetSchemaInfo? result = null;
        switch (_options.Strategy)
        {
            case OracleWriteStrategy.Recreate:
                result = await base.ApplyRecreateStrategyAsync(ct);
                break;
            case OracleWriteStrategy.Truncate:
                result = await base.ApplyTruncateStrategyAsync(ct);
                break;
            case OracleWriteStrategy.Append:
                result = await base.ApplyAppendStrategyAsync(ct);
                break;
            case OracleWriteStrategy.DeleteThenInsert:
                result = await base.ApplyDeleteThenInsertStrategyAsync(ct);
                break;
            case OracleWriteStrategy.Upsert:
            case OracleWriteStrategy.Ignore:
                await ApplyUpsertIgnoreStrategyAsync(ct);
                break;
        }

        await SyncFromTargetAsync(ct);
        return result;
    }

    protected override async ValueTask OnInitializedAsync(CancellationToken ct)
    {
        InitializeCommands();
        await ValueTask.CompletedTask;
    }

    protected override async Task ExecuteDropTableSafeAsync(CancellationToken ct)
    {
        try
        {
            await ExecuteNonQueryAsync(GetDropTableSql(_quotedTargetTableName), ct);
        }
        catch (OracleException ex) when (ex.Number == 942) { /* ORA-00942: table or view does not exist */ }
    }

    private async Task ApplyUpsertIgnoreStrategyAsync(CancellationToken ct)
    {
        // 1. Sync columns from target
        var targetInfo = await InspectTargetAsync(ct);
        if (targetInfo != null)
        {
            SyncColumnsFromIntrospection(targetInfo);
        }

        // 2. Resolve Keys using base class logic
        await base.ResolveKeysAsync(_keyColumns, ct);

        // 3. Resolve key indices (Oracle-specific)
        foreach (var key in _keyColumns)
        {
            var idx = -1;
            for (int i = 0; i < _columns!.Count; i++)
            {
                if (string.Equals(_columns[i].Name, key, StringComparison.OrdinalIgnoreCase))
                {
                    idx = i;
                    break;
                }
            }
            if (idx == -1) throw new InvalidOperationException($"Key column '{key}' not found in source columns.");
            _keyIndices.Add(idx);
        }
    }

    private async Task SyncFromTargetAsync(CancellationToken ct)
    {
        // Introspect target types (Fix for ORA-00932 BLOB/RAW mismatch)
        try
        {
            var schemaInfo = await InspectTargetAsync(ct);
            if (schemaInfo != null)
            {
                SyncColumnsFromIntrospection(schemaInfo);
                _targetColumnTypes = new Dictionary<string, OracleDbType>(StringComparer.OrdinalIgnoreCase);
                _targetKeeps = new Dictionary<string, ColumnKeeps>(StringComparer.OrdinalIgnoreCase);
                _nativeTypes = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                _instantColumns = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                foreach (var col in schemaInfo.Columns)
                {
                    if (col.NativeType.Contains("TIME ZONE", StringComparison.OrdinalIgnoreCase)) _instantColumns.Add(col.Name);
                    var dbType = OracleColumns.BindTypeOfNative(col.NativeType);
                    if (dbType.HasValue)
                    {
                        _targetColumnTypes[col.Name] = dbType.Value;
                    }
                    _targetKeeps[col.Name] = KeepsOf(col);
                    _nativeTypes[col.Name] = col.NativeType;
                }
            }
        }
        catch (Exception ex)
        {
            if (_logger.IsEnabled(LogLevel.Warning))
                _logger.LogWarning(ex, "Failed to inspect target schema types. Parameter binding will rely on Source types.");
        }
    }

    // Oracle reports the digits of a second a TIMESTAMP keeps as its scale, and a DATE keeps whole seconds.
    private static ColumnKeeps KeepsOf(TargetColumnInfo column)
    {
        var type = column.InferredClrType ?? typeof(string);
        if (type != typeof(DateTime) && type != typeof(DateTimeOffset)) return ColumnKeeps.Of(type, column.Precision, column.Scale);
        return column.NativeType.StartsWith("DATE", StringComparison.OrdinalIgnoreCase)
            ? new ColumnKeeps(FractionDigits: 0)
            : ColumnKeeps.Of(type, column.Scale, null);
    }

    protected override string GetTruncateTableSql(string tableName)
        => $"TRUNCATE TABLE {tableName}";

    protected override string GetDropTableSql(string tableName)
        => $"DROP TABLE {tableName}";

    protected override string AddColumnKeyword => "ADD";

    /// <summary>
    /// Binds a batch a column at a time, which is what the driver's array binding takes: a cell reads as its column's
    /// reading (<see cref="ArrowTypeMap.CompileValueReader"/>), compiled once per column of the batch, and goes through
    /// the column's converter. The writer owns the batch and disposes it.
    /// </summary>
    public override async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        using (batch)
        {
            if (batch.Length == 0) return;
            var cells = new Func<int, object?>[batch.ColumnCount];
            for (var i = 0; i < cells.Length; i++)
                cells[i] = ArrowTypeMap.CompileValueReader(batch.Column(i), batch.Schema.GetFieldByIndex(i));
            await WriteAsync(batch.Length, (row, column) => cells[column](row), ct);
        }
    }

    private async ValueTask WriteAsync(int rowCount, Func<int, int, object?> cell, CancellationToken ct)
    {
        if (_columns is null) throw new InvalidOperationException("Not initialized");

        if (_options.Strategy == OracleWriteStrategy.Upsert || _options.Strategy == OracleWriteStrategy.Ignore)
        {
            if (_mergeCommand == null || _mergeParameters == null) throw new InvalidOperationException("Merge command not initialized");

            if (_logger.IsEnabled(LogLevel.Debug))
                _logger.LogDebug("Executing Merge for batch of {Count} rows", rowCount);
            _mergeCommand.ArrayBindCount = rowCount;
            BindColumns(_mergeParameters, rowCount, cell);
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
            BindColumns(_insertParameters, rowCount, cell);

            try
            {
                await _insertCommand.ExecuteNonQueryAsync(ct);
                if (_logger.IsEnabled(LogLevel.Debug))
                    _logger.LogDebug("Inserted {Count} rows via Array Binding ({Mode})...", rowCount, effectiveMode);
            }
            catch (Exception ex)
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

            // The bulk copy reads the cells the converters give, as the array binding binds them.
            using var dataReader = new ObjectArrayDataReader(_columns, Converted(rowCount, cell));
            await Task.Run(() => _bulkCopy.WriteToServer(dataReader), ct);
            watch.Stop();
            if (_logger.IsEnabled(LogLevel.Debug))
                _logger.LogDebug("BulkCopy finished in {ElapsedMs}ms", watch.ElapsedMilliseconds);
        }
    }

    // The driver's bulk copy reads a record at a time: the cells of each, through the column's converter.
    private List<object?[]> Converted(int rowCount, Func<int, int, object?> cell)
    {
        var converted = new List<object?[]>(rowCount);
        for (var row = 0; row < rowCount; row++)
        {
            var cells = new object?[_columns!.Count];
            for (var i = 0; i < cells.Length; i++)
            {
                var value = cell(row, i);
                cells[i] = value is null || value == DBNull.Value ? null : _converters![i](value) is { } c && c != DBNull.Value ? c : null;
            }
            converted.Add(cells);
        }
        return converted;
    }

    /// <summary>
    /// Binds each column's cells as one array of its parameter, through the column's converter.
    /// Used by both Insert (Array Binding) and Merge (MERGE SQL) paths.
    /// </summary>
    private void BindColumns(OracleParameter[] paramsArray, int rowCount, Func<int, int, object?> cell)
    {
        for (int colIndex = 0; colIndex < _columns!.Count; colIndex++)
        {
            var colValues = new object?[rowCount];
            var colType = _columns[colIndex].ClrType;
            bool isBool = colType == typeof(bool);

            for (int rowIndex = 0; rowIndex < rowCount; rowIndex++)
            {
                var val = cell(rowIndex, colIndex);
                if (val is null || val == DBNull.Value)
                {
                    colValues[rowIndex] = DBNull.Value;
                }
                else if (isBool)
                {
                    colValues[rowIndex] = ((bool)val) ? 1 : 0;
                }
                else
                {
                    colValues[rowIndex] = _converters![colIndex](val);
                }
            }
            paramsArray[colIndex].Value = colValues;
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



    private void InitializeCommands()
    {
        _converters = new Func<object?, object?>[_columns!.Count];
        for (int i = 0; i < _columns.Count; i++)
        {
            var keeps = _targetKeeps is not null && _targetKeeps.TryGetValue(_columns[i].Name, out var kept) ? kept : default;
            var source = _sourceColumns?[i] ?? _columns[i];
            var target = _instantColumns?.Contains(_columns[i].Name) == true ? typeof(DateTimeOffset) : _columns[i].ClrType;
            var spelling = ColumnSpelling.Of(_nativeTypes?.GetValueOrDefault(_columns[i].Name), source.Field);
            var convert = ColumnConverterFactory.Build(source.ClrType, target, _columns[i].Name, keeps, spelling);
            // A list or a struct is JSON in a text column, and has no form in any other, which the converter refuses.
            if (target == typeof(string)) convert = CompositeCellJson.Wrap(convert);
            _converters[i] = v => convert(v) is { } c ? OracleTypeConverter.ToBindValue(c) : null;
        }

        if (_options.Strategy == OracleWriteStrategy.Upsert || _options.Strategy == OracleWriteStrategy.Ignore)
        {
            bool isUpsert = _options.Strategy == OracleWriteStrategy.Upsert;
            var (mergeSql, types) = OracleSqlBuilder.BuildMergeSql(
                _quotedTargetTableName,
                _columns!,
                _keyColumns,
                Dialect,
                isUpsert,
                _options.DateTimeMapping);

            if (_logger.IsEnabled(LogLevel.Debug))
                _logger.LogDebug("Generated MERGE SQL: {Sql}", mergeSql);

            _mergeCommand = OracleConnection.CreateCommand();
            _mergeCommand.BindByName = true;
            _mergeCommand.CommandText = mergeSql;

            _mergeParameters = new OracleParameter[_columns!.Count];
            for (int i = 0; i < _columns.Count; i++)
            {
                var p = _mergeCommand.CreateParameter();
                p.ParameterName = $"v{i}";

                // Override type if target is known (e.g. RAW vs BLOB)
                if (_targetColumnTypes != null && _targetColumnTypes.TryGetValue(_columns[i].Name, out var targetType))
                {
                    p.OracleDbType = targetType;
                }
                else
                {
                    p.OracleDbType = types[i];
                }

                _mergeCommand.Parameters.Add(p);
                _mergeParameters[i] = p;
            }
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
            foreach (var col in _columns!)
            {
                // Columns are already globally normalized in InitializeAsync
                _bulkCopy.ColumnMappings.Add(col.Name, SqlIdentifierHelper.GetSafeIdentifier(Dialect, col));
            }
        }
        else
        {
            bool useAppendHint = _options.InsertMode == OracleInsertMode.Append;
            var (insertSql, types) = OracleSqlBuilder.BuildInsertSql(
                _quotedTargetTableName,
                _columns!,
                Dialect,
                useAppendHint,
                _options.DateTimeMapping);

            if (_logger.IsEnabled(LogLevel.Debug))
                _logger.LogDebug("Generated Insert SQL: {Sql}", insertSql);

            _insertCommand = OracleConnection.CreateCommand();
            _insertCommand.BindByName = true;
            _insertCommand.CommandText = insertSql;

            _insertParameters = new OracleParameter[_columns!.Count];
            for (int i = 0; i < _columns.Count; i++)
            {
                _insertParameters[i] = _insertCommand.CreateParameter();
                _insertParameters[i].ParameterName = $"v{i}";

                // Override type if target is known
                if (_targetColumnTypes != null && _targetColumnTypes.TryGetValue(_columns[i].Name, out var targetType))
                {
                    _insertParameters[i].OracleDbType = targetType;
                }
                else
                {
                    _insertParameters[i].OracleDbType = types[i];
                }

                _insertCommand.Parameters.Add(_insertParameters[i]);
            }
        }
    }

    #endregion


}
