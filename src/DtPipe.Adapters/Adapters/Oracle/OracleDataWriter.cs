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
    private readonly List<string> _keyColumns = new();

    // The batches read as the target's columns, and the one way they go there: a bulk copy, or a statement (an INSERT or a MERGE)
    // that binds an array per column.
    private TargetConversion? _conversion;
    private OracleBulkCopy? _bulkCopy;
    private OracleCommand? _statement;

    private OracleConnection OracleConnection => (OracleConnection)_connection!;

    public override ISqlDialect Dialect => OracleDialect.Instance;

    protected override ITypeMapper GetTypeMapper() => _typeMapper;

    public OracleDataWriter(string connectionString, OracleWriterOptions options, ILogger<OracleDataWriter> logger, ITypeMapper typeMapper)
        : base(connectionString)
    {
        _options = options;
        _logger = logger;
        _typeMapper = typeMapper;
    }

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
            return await OracleSchemaInspector.ResolveTargetTableAsync(OracleConnection, _options.Table, ct);
        }
        catch (OracleException ex) when (ex.Number == 6550 || ex.Number == 6564 || ex.Message.Contains("ORA-06550") || ex.Message.Contains("ORA-06564"))
        {
            // Object doesn't exist yet
            return placed;
        }
    }

    protected override async ValueTask OnInitializedAsync(CancellationToken ct)
    {
        if (RequiresPrimaryKey()) await ResolveKeysAsync(_keyColumns, ct);
        _conversion = await ConversionAsync(ct);
        PrepareWrite(_conversion.Columns);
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
        _logger.LogDebug("Writing a batch of {Count} rows into {Table}", batch.Length, _quotedTargetTableName);

        if (_bulkCopy is { } bulkCopy)
        {
            bulkCopy.BatchSize = batch.Length;
            // The bulk copy reads a record at a time the values the array binding binds.
            using var dataReader = new ObjectListDataReader(_conversion, batch, OracleTypeConverter.ToBindValue);
            await Task.Run(() => bulkCopy.WriteToServer(dataReader), ct);
            return;
        }

        _statement!.ArrayBindCount = batch.Length;
        BindColumns(_statement.Parameters, _conversion.Read(batch), batch.Length);
        try
        {
            await _statement.ExecuteNonQueryAsync(ct);
        }
        catch (Exception ex) when (!RequiresPrimaryKey() && ex is not OperationCanceledException)
        {
            throw new InvalidOperationException($"Array Binding Insert Failed.{Environment.NewLine}SQL: {_statement.CommandText}{Environment.NewLine}Error: {ex.Message}", ex);
        }
    }

    // Each column's cells, as one array of its parameter.
    private static void BindColumns(OracleParameterCollection parameters, IReadOnlyList<TargetCells> cells, int rowCount)
    {
        for (var column = 0; column < parameters.Count; column++)
        {
            var cell = cells[column].Reader();
            var values = new object[rowCount];
            for (var row = 0; row < rowCount; row++)
                values[row] = cell(row) is { } value ? OracleTypeConverter.ToBindValue(value) : DBNull.Value;
            parameters[column].Value = values;
        }
    }

    protected override ValueTask DisposeResourcesAsync()
    {
        ((IDisposable?)_bulkCopy)?.Dispose();
        _bulkCopy = null;
        _statement?.Dispose();
        _statement = null;
        return ValueTask.CompletedTask;
    }

    public override string? GetWriteStrategy() => _options.Strategy.ToString();
    protected override string? GetRequestedKeySpec() => _options.Key;
    protected override string? GetRequestedTableSpec() => _options.Table;

    private void PrepareWrite(IReadOnlyList<TargetConversion.Column> placed)
    {
        // The columns written, under the names and the case of the table's.
        var columns = placed.Select(c => new PipeColumnInfo(c.Target.Field!, c.Target.IsCaseSensitive)).ToList();

        string sql;
        if (RequiresPrimaryKey())
        {
            if (_keyColumns.Find(key => !columns.Any(c => string.Equals(c.Name, key, StringComparison.OrdinalIgnoreCase))) is { } absent)
                throw new InvalidOperationException($"Key column '{absent}' is not a column of both the source and {_quotedTargetTableName}.");
            sql = OracleSqlBuilder.BuildMergeSql(_quotedTargetTableName, columns, _keyColumns, Dialect, isUpsert: _options.Strategy == OracleWriteStrategy.Upsert);
        }
        else if (_options.InsertMode == OracleInsertMode.Bulk)
        {
            // OracleBulkCopy takes the schema and the table apart, and both bare: a "SCHEMA.TABLE" is no name to it. Without a
            // schema, the table is the session's own.
            var name = QualifiedTableName.Split(_quotedTargetTableName, '"', '"');
            _bulkCopy = new OracleBulkCopy(OracleConnection) { DestinationTableName = name[^1], BulkCopyTimeout = 0 };
            if (name.Length > 1) _bulkCopy.DestinationSchemaName = name[0];
            foreach (var col in columns) _bulkCopy.ColumnMappings.Add(col.Name, SqlIdentifierHelper.GetSafeIdentifier(Dialect, col));
            return;
        }
        else
        {
            sql = OracleSqlBuilder.BuildInsertSql(_quotedTargetTableName, columns, Dialect, useAppendHint: _options.InsertMode == OracleInsertMode.Append);
        }

        _logger.LogDebug("Each batch runs: {Sql}", sql);
        _statement = OracleConnection.CreateCommand();
        _statement.BindByName = true;
        _statement.CommandText = sql;

        // A parameter per column written, of the type its column takes: a BLOB is not bound as a RAW is.
        for (var i = 0; i < placed.Count; i++)
            _statement.Parameters.Add(new OracleParameter($"v{i}", OracleColumns.BindTypeOf(placed[i].Target.NativeType)));
    }
}
