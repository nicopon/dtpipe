using DtPipe.Adapters.Shared.Abstractions;
using System.Collections;
using System.Data;
using System.Reflection;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Ado;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Expressions;
using DtPipe.Core.Security;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// A natively columnar data writer for DuckDB that focuses on high-performance Arrow ingestion.
/// Does not support IRowDataWriter; row-based sources are automatically bridged to Arrow by the orchestrator.
/// <para>
/// A run is one transaction, opened by <see cref="InitializeAsync"/> and committed at the end of
/// <see cref="CompleteAsync"/>: what the strategy does to the target (DROP, CREATE, TRUNCATE, DELETE), the
/// rows and the merge land together or not at all, so a failed or cancelled run leaves the target as it
/// was. A lake catalog attached through the init SQL records the run as one snapshot. Schema migration and
/// the hooks run outside it.
/// </para>
/// </summary>
public sealed class DuckDbDataWriter : IColumnarDataWriter, ISchemaInspector, IKeyValidator, ISchemaMigrator, IColumnTypeGate
{
    /// <summary>
    /// What the DuckDB.NET appender has no form for is refused before the target is touched, never
    /// converted: a STRUCT and a MAP, a list of anything but a scalar, a duration. So is an unsigned
    /// 128-bit column (UHUGEINT): the type mapper has no column type for it and <see cref="AppendValue"/>
    /// no case, so it would land as text.
    /// </summary>
    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Schema schema)
        => ColumnTypeRefusals.Collect(schema, f => f.DataType switch
        {
            StructType or MapType => [StringType.Default],
            ListType or FixedSizeListType when DuckDbTypeConverter.ListElementOf(ArrowTypeMapper.GetClrTypeFromField(f)) is null => [StringType.Default],
            DurationType => [Int64Type.Default, StringType.Default],
            _ => ArrowTypeMapper.GetClrTypeFromField(f) == typeof(UInt128) ? ColumnTypeRefusals.WideInteger(f) : null
        });

    private readonly string _connectionString;
    private readonly DuckDbWriterOptions _options;
    private readonly ILogger<DuckDbDataWriter> _logger;
    private readonly ITypeMapper _typeMapper;
    private readonly ISqlDialect _dialect = new DtPipe.Adapters.Shared.Dialects.DuckDbDialect();

    public bool RequiresTargetInspection => _options.Strategy != DuckDbWriteStrategy.Recreate;

    private IDbConnection? _connection;
    private System.Data.Common.DbTransaction? _transaction;
    private bool _initSqlApplied;
    private string? _quotedTargetTableName;
    // The staging table of Upsert and Ignore: quoted for SQL, bare for the appender.
    private string? _stagingTable;
    private string? _stagingTableName;
    private string? _unquotedSchema;
    private string? _unquotedTable;
    private IReadOnlyList<PipeColumnInfo>? _columns;
    private TargetSchemaInfo? _cachedSchema;
    private List<string> _keyColumns = new();

    public void InvalidateSchemaCache() => _cachedSchema = null;

    // The catalog's data_type spells a decimal's width in its name.
    private static readonly System.Text.RegularExpressions.Regex DeclaredDecimal =
        new(@"^DECIMAL\((\d+),\s*(\d+)\)$", System.Text.RegularExpressions.RegexOptions.IgnoreCase | System.Text.RegularExpressions.RegexOptions.Compiled);

    private IDisposable? _appender;
    private int[]? _columnMapping;
    private Type[]? _targetTypes;
    private IReadOnlyList<TargetColumnInfo>? _targetColumns;
    // The type a value must have when it reaches the appender, per target column; null for a column
    // of a type the writer does not know, whose values reach the appender unchecked.
    private Type?[]? _checkedTypes;
    // Per target column, the appender of a LIST or ARRAY column; null for any other.
    private Action<IDuckDBAppenderRow, IEnumerable>?[]? _listAppenders;
    private Func<object?, object?>[]? _cellConverters;

    private readonly IStringContentResolver? _resolver;

    public DuckDbDataWriter(string connectionString, DuckDbWriterOptions options, ILogger<DuckDbDataWriter> logger, ITypeMapper typeMapper, IStringContentResolver? resolver = null)
    {
        _connectionString = DuckHubConnectionParser.Resolve(options.Variant, connectionString);
        _options = options;
        _logger = logger;
        _typeMapper = typeMapper;
        _resolver = resolver;
    }

    public async ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        _columns = columns;
        await EnsureConnectionOpenAsync(ct);

        // Resolve Table/Schema
        var parts = _options.Table.Split('.');
        if (parts.Length == 2)
        {
            _unquotedSchema = parts[0];
            _unquotedTable = parts[1];
        }
        else
        {
            _unquotedSchema = null;
            _unquotedTable = _options.Table;
        }
        _quotedTargetTableName = BuildQuotedTableName(_unquotedSchema, _unquotedTable);

        // Opened after the init SQL, which may ATTACH the catalog the target lives in.
        _transaction = await ((System.Data.Common.DbConnection)_connection!).BeginTransactionAsync(ct);

        // Apply Write Strategy
        await ApplyWriteStrategyAsync(ct);

        // Initialize Internal Mapping / Appender
        await PrepareAppenderAsync(ct);
    }

    public async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_appender is null || _columnMapping is null) throw new InvalidOperationException("Not initialized");

        try
        {
            using var reader = new RecordBatchDataReader(batch);
            await Task.Run(() =>
            {
                var appender = (DuckDBAppender)_appender;
                while (reader.Read())
                {
                    var row = appender.CreateRow();
                    for (int i = 0; i < _columnMapping.Length; i++)
                    {
                        var sourceIndex = _columnMapping[i];
                        if (sourceIndex == -1)
                        {
                            row.AppendNullValue();
                        }
                        else
                        {
                            var val = reader.GetValue(sourceIndex);
                            if (val == null || val == DBNull.Value)
                                row.AppendNullValue();
                            else
                            {
                                // AppendValue refuses a value of another type than its column, naming the
                                // column. A value its column cannot hold arrives as an OverflowException that
                                // does not name it: the converter's, for a number or a text out of the
                                // column's range, or the appender's, for a decimal with more digits than its
                                // precision.
                                try { AppendValue(row, val, i); }
                                catch (OverflowException ex)
                                {
                                    throw new InvalidOperationException($"Column '{_columns![sourceIndex].Name}' cannot hold a value of the source.", ex);
                                }
                            }
                        }
                    }
                    row.EndRow();
                }
            }, ct);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "DuckDB Arrow Appender Failed: {Message}", ex.Message);
            DiscardBufferedRows();
            throw;
        }
    }

    // Closing the appender flushes the complete rows it still buffers. Clearing first drops them: closed
    // after the run's rollback, the appender would flush them outside any transaction.
    private void DiscardBufferedRows()
    {
        try { ((DuckDBAppender?)_appender)?.Clear(); }
        catch (Exception ex) { _logger.LogDebug(ex, "DuckDB appender could not discard its buffer"); }
    }

    private void AppendValue(IDuckDBAppenderRow row, object val, int column)
    {
        if (_listAppenders![column] is { } appendList)
        {
            if (val is string or byte[] or IDictionary || val is not IEnumerable elements)
                throw TypeMismatch(column);
            appendList(row, elements);
            return;
        }

        // For Arrow path, RecordBatchDataReader already provides typed values,
        // but we still use ValueConverter to ensure perfect alignment with target types
        // (e.g. if Arrow has Int64 but DB has Int32).
        object? valueToAppend = val;
        try
        {
            valueToAppend = _cellConverters![column](val);
        }
        // A value the converter cannot convert goes on as it is, and the check below refuses it unless the
        // appender writes it right. An OverflowException is a value out of its column's range and leaves
        // here: the appender does not check a number against the column and would store it folded,
        // possibly in another row's cell.
        catch (Exception ex) when (ex is not OverflowException) { }

        // Each case names the type it hands the appender, which must be the column's. The appender stores
        // a value of another type as its raw bytes, at the width of that type, possibly in another row's
        // cell, or refuses it without naming the column; such a value is refused here, before the
        // appender sees it. A value with no case is handed as its text.
        var columnType = _checkedTypes![column];
        switch (valueToAppend)
        {
            case bool b: Expect(typeof(bool)); row.AppendValue(b); break;
            case sbyte sb: Expect(typeof(sbyte)); row.AppendValue(sb); break;
            case short s: Expect(typeof(short)); row.AppendValue(s); break;
            case int i: Expect(typeof(int)); row.AppendValue(i); break;
            case long l: Expect(typeof(long)); row.AppendValue(l); break;
            case byte b: Expect(typeof(byte)); row.AppendValue(b); break;
            case ushort us: Expect(typeof(ushort)); row.AppendValue(us); break;
            case uint ui: Expect(typeof(uint)); row.AppendValue(ui); break;
            case ulong ul: Expect(typeof(ulong)); row.AppendValue(ul); break;
            case Int128 hi: Expect(typeof(Int128)); row.AppendValue((System.Numerics.BigInteger?)hi); break;
            case float f: Expect(typeof(float)); row.AppendValue(f); break;
            case double d: Expect(typeof(double)); row.AppendValue(d); break;
            case decimal dec: Expect(typeof(decimal)); row.AppendValue(dec); break;
            case string str: Expect(typeof(string)); row.AppendValue(str); break;
            case DateTime dt: Expect(typeof(DateTime)); row.AppendValue(dt); break;
            case DateTimeOffset dto: Expect(typeof(DateTimeOffset)); row.AppendValue(dto); break;
            case DateOnly date: Expect(typeof(DateOnly)); row.AppendValue((global::DuckDB.NET.Native.DuckDBDateOnly)date); break;
            case TimeOnly time: Expect(typeof(TimeOnly)); row.AppendValue((global::DuckDB.NET.Native.DuckDBTimeOnly)time); break;
            case Guid g: Expect(typeof(Guid)); row.AppendValue(g); break;
            case byte[] bytes: Expect(typeof(byte[])); row.AppendValue(bytes); break;
            default:
                Expect(typeof(string));
                row.AppendValue(valueToAppend?.ToString() ?? string.Empty);
                break;
        }

        void Expect(Type handed)
        {
            if (columnType is not null && handed != columnType && !AppenderConverts(handed, columnType))
                throw TypeMismatch(column);
        }
    }

    // The values of another type than its column that the appender writes right: a timestamp into a
    // DATE, as its date, and a text into a BLOB, as its UTF-8 bytes.
    private static bool AppenderConverts(Type handed, Type columnType)
        => (handed == typeof(DateTime) && columnType == typeof(DateOnly))
           || (handed == typeof(string) && columnType == typeof(byte[]));

    // The mapper reads a type it does not know as text (STRUCT, ENUM, INTERVAL, …) and a list of decimals
    // as a decimal: such a column is not checked, and its values reach the appender as they are.
    private static bool IsChecked(TargetColumnInfo column)
        => !column.NativeType.EndsWith(']')
           && ((column.InferredClrType is { } type && type != typeof(string)) || column.NativeType == "VARCHAR");

    // The appender writes a LIST or an ARRAY of scalars, typed on what the target declares: handed the
    // JSON of a list, it refuses a text, and handed another element type, it stores its raw bytes. It has
    // no form for a STRUCT, a MAP or a UNION, or for a list of them or of lists.
    private Action<IDuckDBAppenderRow, IEnumerable>? ListAppender(TargetColumnInfo column)
    {
        var isList = column.NativeType.EndsWith(']');
        if (!isList && !IsComposite(column.NativeType)) return null;

        var element = isList ? column.NativeType[..column.NativeType.LastIndexOf('[')] : column.NativeType;
        var clr = element.EndsWith(']') || IsComposite(element) ? null : _typeMapper.MapFromProviderType(element);
        if (clr is null || DuckDbTypeConverter.ListElementOf(typeof(List<>).MakeGenericType(clr)) is null)
            throw new InvalidOperationException(
                $"Column '{column.Name}' is {column.NativeType}, which the DuckDB appender cannot write: " +
                "write to a column of another type.");

        var nullable = clr.IsValueType ? typeof(Nullable<>).MakeGenericType(clr) : clr;
        return (Action<IDuckDBAppenderRow, IEnumerable>)typeof(DuckDbDataWriter)
            .GetMethod(nameof(BuildListAppender), BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(nullable)
            .Invoke(null, [column.Name])!;

        static bool IsComposite(string nativeType)
            => nativeType.StartsWith("STRUCT(", StringComparison.OrdinalIgnoreCase)
               || nativeType.StartsWith("MAP(", StringComparison.OrdinalIgnoreCase)
               || nativeType.StartsWith("UNION(", StringComparison.OrdinalIgnoreCase);
    }

    private static Action<IDuckDBAppenderRow, IEnumerable> BuildListAppender<T>(string column)
    {
        var convert = ColumnConverterFactory.Build(null, typeof(T), column);
        return (row, elements) =>
        {
            var typed = new List<T>();
            foreach (var element in elements)
                typed.Add(element is null ? default! : (T)convert(element)!);
            row.AppendValue<T>(typed);
        };
    }

    private InvalidOperationException TypeMismatch(int column)
    {
        var target = _targetColumns![column];
        var source = _columns![_columnMapping![column]];
        var cast = $"CAST({SqlIdentifierHelper.GetSafeIdentifier(_dialect, source.Name)} AS {target.NativeType})";
        return new InvalidOperationException(
            $"Column '{source.Name}' is {target.NativeType} and the source sends {_typeMapper.MapToProviderType(source)}, " +
            $"which the writer does not convert: cast it in the query, {cast}.");
    }

    public async ValueTask CompleteAsync(CancellationToken ct = default)
    {
        // Closing the appender flushes its last rows into the run's transaction.
        _appender?.Dispose();
        _appender = null;

        if (_stagingTable != null && _connection != null)
        {
            var targetInfo = await InspectTargetAsync(ct);
            var pkCols = targetInfo?.PrimaryKeyColumns ?? new List<string>();
            bool hasRequiredConstraints = _keyColumns.All(k => pkCols.Contains(k, StringComparer.OrdinalIgnoreCase));

            // F9: SQL generation is dialect-owned — including the DELETE+INSERT
            // fallback when the target lacks matching constraints.
            var mode = _options.Strategy switch
            {
                DuckDbWriteStrategy.Ignore => MergeMode.Ignore,
                DuckDbWriteStrategy.Upsert => MergeMode.Upsert,
                _ => MergeMode.Insert,
            };
            var spec = new MergeSpec(
                // Initialized in InitializeAsync (BuildQuotedTableName); CompleteAsync
                // cannot run before it on this writer's lifecycle.
                QuotedTargetTable: _quotedTargetTableName!,
                SourceTable: _stagingTable,
                KeyColumns: _keyColumns,
                Columns: _columns!,
                Mode: mode,
                ConstraintVerified: hasRequiredConstraints && _keyColumns.Count > 0);

            if (!spec.ConstraintVerified)
            {
                _logger.LogWarning("DuckDB: Target table {Table} lacks a PRIMARY KEY or UNIQUE constraint matching the specified keys ({Keys}). Falling back to a less-optimized manual DELETE+INSERT strategy for {Strategy}.", _quotedTargetTableName, string.Join(", ", _keyColumns), _options.Strategy);
            }

            var script = _dialect.BuildStagingMerge(spec);
            foreach (var statement in script.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                await ExecuteNonQueryAsync(statement, ct);
            }

            // A failed merge leaves the staging table to the rollback, which removes it with the run.
            await ExecuteNonQueryAsync($"DROP TABLE {_stagingTable}", ct);
            _stagingTable = null;
            _stagingTableName = null;
        }

        if (_transaction != null)
        {
            await _transaction.CommitAsync(ct);
            await _transaction.DisposeAsync();
            _transaction = null;
        }
    }

    public async ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
    {
        await EnsureConnectionOpenAsync(ct);

        // A hook runs outside the run's transaction. One still open here belongs to a run that did not
        // complete (the on-error and finally hooks follow a failure): it is rolled back first, or the
        // hook's own effect would be undone with it.
        await AbandonRunAsync();
        await ExecuteNonQueryAsync(command, ct);
    }

    public async ValueTask DisposeAsync()
    {
        await AbandonRunAsync();

        if (_connection != null)
        {
            if (_connection is IAsyncDisposable ad) await ad.DisposeAsync();
            else _connection.Dispose();
            _connection = null;
        }
    }

    #region Internal Logic (Strategy, Connection, DDL)

    /// <summary>
    /// Rolls back a run that ended without the commit of <see cref="CompleteAsync"/>, after discarding the
    /// appender's buffered rows. A rollback that fails leaves the transaction to the connection's close,
    /// which never commits it.
    /// </summary>
    private async Task AbandonRunAsync()
    {
        if (_appender != null)
        {
            DiscardBufferedRows();
            try { _appender.Dispose(); }
            catch (Exception ex) { _logger.LogDebug(ex, "DuckDB appender could not be closed"); }
            _appender = null;
        }

        if (_transaction == null) return;

        try { await _transaction.RollbackAsync(); }
        catch (Exception ex) { _logger.LogDebug(ex, "DuckDB: the run's transaction could not be rolled back"); }
        finally
        {
            await _transaction.DisposeAsync();
            _transaction = null;
            _stagingTable = null;
            _stagingTableName = null;
        }
    }

    private async Task EnsureConnectionOpenAsync(CancellationToken ct)
    {
        if (_connection == null)
        {
            _connection = new DuckDBConnection(_connectionString);
        }

        if (_connection.State != ConnectionState.Open)
        {
            if (_connection is System.Data.Common.DbConnection dbConn) await dbConn.OpenAsync(ct);
            else _connection.Open();

            if (!_initSqlApplied)
            {
                _initSqlApplied = true;
                await DuckInitSqlRunner.RunAsync((System.Data.Common.DbConnection)_connection, _options.InitSql, _resolver, ct);
            }
        }
    }

    private async Task ExecuteNonQueryAsync(string sql, CancellationToken ct)
    {
        if (_connection == null) throw new InvalidOperationException("Connection not open");
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = sql;
        if (cmd is System.Data.Common.DbCommand dbCmd) await dbCmd.ExecuteNonQueryAsync(ct);
        else cmd.ExecuteNonQuery();
    }

    private async Task ApplyWriteStrategyAsync(CancellationToken ct)
    {
        InvalidateSchemaCache();
        bool exists = await TableExistsAsync(_unquotedSchema!, _unquotedTable!, ct);

        if (_options.Strategy == DuckDbWriteStrategy.Recreate)
        {
            TargetSchemaInfo? existingSchema = null;
            try { existingSchema = await InspectTargetAsync(ct); } catch { }

            var keyCols = string.IsNullOrEmpty(_options.Key) ? null : ColumnHelper.ResolveKeyColumns(_options.Key, _columns!);

            if (existingSchema?.Exists == true && existingSchema.Columns.Count > 0)
            {
                var divergence = RecreateDivergence.Describe(
                    _quotedTargetTableName!,
                    existingSchema.Columns.Select(c => c.Name),
                    _columns!.Select(c => c.Name),
                    existingSchema.PrimaryKeyColumns,
                    sourceNamesAKey: keyCols is { Count: > 0 });
                if (divergence is not null) RecreateDivergence.Warn(divergence);
            }

            await ExecuteNonQueryAsync($"DROP TABLE IF EXISTS {_quotedTargetTableName}", ct);
            await CreateTargetAsync(keyCols, ct);
            // The inspection above cached the table that was just replaced.
            InvalidateSchemaCache();
        }
        else if (_options.Strategy == DuckDbWriteStrategy.Truncate && exists)
        {
            await ExecuteNonQueryAsync($"TRUNCATE TABLE {_quotedTargetTableName}", ct);
        }
        else if (_options.Strategy == DuckDbWriteStrategy.DeleteThenInsert && exists)
        {
            await ExecuteNonQueryAsync($"DELETE FROM {_quotedTargetTableName}", ct);
        }
        else if (!exists)
        {
            var keyCols = string.IsNullOrEmpty(_options.Key) ? null : ColumnHelper.ResolveKeyColumns(_options.Key, _columns!);
            await CreateTargetAsync(keyCols, ct);
        }

        if (_options.Strategy is DuckDbWriteStrategy.Upsert or DuckDbWriteStrategy.Ignore)
        {
            await SetupUpsertStagingAsync(ct);
        }
    }

    // A catalog attached through the init SQL may hold no constraints at all, and refuses the PRIMARY KEY
    // --key asks for. The failure is the run's: its rollback restores a table a Recreate dropped.
    private async Task CreateTargetAsync(IReadOnlyList<string>? keyCols, CancellationToken ct)
    {
        try
        {
            await ExecuteNonQueryAsync(GenerateCreateTableSql(_quotedTargetTableName!, _columns!, keyCols), ct);
        }
        catch (Exception ex) when (keyCols is { Count: > 0 } && ex is not OperationCanceledException)
        {
            throw new InvalidOperationException(
                $"Creating {_quotedTargetTableName} with PRIMARY KEY ({string.Join(", ", keyCols)}) failed: {ex.Message} " +
                "The run is rolled back, so the target is left as it was. A catalog that holds no constraints " +
                "creates its tables without --key.", ex);
        }
    }

    private async Task<bool> TableExistsAsync(string? schema, string table, CancellationToken ct)
    {
        using var cmd = _connection!.CreateCommand();
        // DuckDB lowercases unquoted names in information_schema. 
        // Using LOWER() ensures we find the table regardless of whether the test created it 
        // unquoted (lowercase) or quoted (case-preserved).
        if (string.IsNullOrEmpty(schema))
        {
            cmd.CommandText = $"SELECT COUNT(*) FROM information_schema.tables WHERE LOWER(table_name) = LOWER('{table}')";
        }
        else
        {
            cmd.CommandText = $"SELECT COUNT(*) FROM information_schema.tables WHERE LOWER(table_schema) = LOWER('{schema}') AND LOWER(table_name) = LOWER('{table}')";
        }

        if (cmd is System.Data.Common.DbCommand dbCmd)
        {
            var res = await dbCmd.ExecuteScalarAsync(ct);
            return Convert.ToInt32(res) > 0;
        }
        else
        {
            var res = cmd.ExecuteScalar();
            return Convert.ToInt32(res) > 0;
        }
    }

    private async Task SetupUpsertStagingAsync(CancellationToken ct)
    {
        // Same order as BaseSqlDataWriter.ResolveKeysAsync: the key the target declares, then --key.
        var targetInfo = await InspectTargetAsync(ct);
        if (targetInfo?.PrimaryKeyColumns != null) _keyColumns.AddRange(targetInfo.PrimaryKeyColumns);

        if (_keyColumns.Count == 0 && !string.IsNullOrEmpty(_options.Key))
            _keyColumns.AddRange(ColumnHelper.ResolveKeyColumns(_options.Key, _columns!));

        if (_keyColumns.Count == 0) throw new InvalidOperationException($"Strategy {_options.Strategy} requires a defined Key.");

        // TEMP: the staging table lives in the connection's own temporary catalog, never in the target's,
        // so a lake attached as the target never stores it.
        _stagingTableName = $"{_unquotedTable}_stage_{Guid.NewGuid():N}";
        _stagingTable = _dialect.Quote(_stagingTableName);
        await ExecuteNonQueryAsync($"CREATE TEMP TABLE {_stagingTable} AS SELECT * FROM {_quotedTargetTableName} WHERE 1=0", ct);
    }

    private async Task PrepareAppenderAsync(CancellationToken ct)
    {
        var targetInfo = await InspectTargetAsync(ct);
        if (targetInfo != null && targetInfo.Columns.Count > 0)
        {
            _columnMapping = new int[targetInfo.Columns.Count];
            _targetTypes = new Type[targetInfo.Columns.Count];
            _targetColumns = targetInfo.Columns;
            _checkedTypes = new Type?[targetInfo.Columns.Count];
            _cellConverters = new Func<object?, object?>[targetInfo.Columns.Count];
            _listAppenders = new Action<IDuckDBAppenderRow, IEnumerable>?[targetInfo.Columns.Count];
            for (int i = 0; i < targetInfo.Columns.Count; i++)
            {
                var targetCol = targetInfo.Columns[i];
                _targetTypes[i] = targetCol.InferredClrType ?? typeof(string);
                _checkedTypes[i] = IsChecked(targetCol) ? _targetTypes[i] : null;
                // F12: build the per-column converter once at init instead of calling
                // ValueConverter.ConvertValue on every cell.
                _cellConverters[i] = CompositeCellJson.Wrap(ColumnConverterFactory.Build(null, _targetTypes[i], targetCol.Name));
                var sourceIdx = -1;
                for (int s = 0; s < _columns!.Count; s++)
                {
                    if (string.Equals(_columns[s].Name, targetCol.Name, StringComparison.OrdinalIgnoreCase)) { sourceIdx = s; break; }
                }
                _columnMapping[i] = sourceIdx;
                if (sourceIdx >= 0) _listAppenders[i] = ListAppender(targetCol);
            }
        }
        else
        {
            _columnMapping = Enumerable.Range(0, _columns!.Count).ToArray();
            _targetTypes = _columns.Select(c => c.ClrType).ToArray();
            _checkedTypes = new Type?[_columns.Count];
            _listAppenders = new Action<IDuckDBAppenderRow, IEnumerable>?[_columns.Count];
        }

        if (_stagingTableName != null)
        {
            // Unqualified: the temporary catalog comes first in DuckDB's search path.
            _appender = ((DuckDBConnection)_connection!).CreateAppender(_stagingTableName);
        }
        else if (_unquotedSchema != null && _unquotedSchema != "main")
        {
            _appender = ((DuckDBConnection)_connection!).CreateAppender(_unquotedSchema, _unquotedTable!);
        }
        else
        {
            _appender = ((DuckDBConnection)_connection!).CreateAppender(_unquotedTable!);
        }
    }

    private string BuildQuotedTableName(string? schema, string table)
    {
        var t = _dialect.Quote(table);
        if (string.IsNullOrEmpty(schema)) return t;
        var s = _dialect.Quote(schema);
        return $"{s}.{t}";
    }

    private string GenerateCreateTableSql(string tableName, IEnumerable<PipeColumnInfo> columns, IReadOnlyList<string>? keyColumns = null)
    {
        var sb = new StringBuilder();
        sb.Append($"CREATE TABLE {tableName} (");
        var list = columns.ToList();
        for (int i = 0; i < list.Count; i++)
        {
            if (i > 0) sb.Append(", ");
            var col = list[i];
            var safeName = _dialect.Quote(col.Name);
            var nativeType = _typeMapper.MapToProviderType(col);
            sb.Append($"{safeName} {nativeType}");
        }

        if (keyColumns != null && keyColumns.Count > 0)
        {
            sb.Append($", PRIMARY KEY ({string.Join(", ", keyColumns.Select(k => _dialect.Quote(k)))})");
        }

        sb.Append(")");
        return sb.ToString();
    }

    #endregion

    #region ISchemaInspector, IKeyValidator, ISchemaMigrator

    public async Task<TargetSchemaInfo?> InspectTargetAsync(CancellationToken ct = default)
    {
        if (_cachedSchema != null) return _cachedSchema;
        await EnsureConnectionOpenAsync(ct);

        var schemaName = _unquotedSchema;
        var tableName = _unquotedTable ?? _options.Table;

        if (!await TableExistsAsync(schemaName, tableName, ct))
            return new TargetSchemaInfo([], false, null, null, null);

        var columns = new List<TargetColumnInfo>();
        var pkCols = new List<string>();
        var uniqueCols = new List<string>();

        using var cmd = _connection!.CreateCommand();

        // Constraints, read the way the other engines read them: the primary key in declaration order,
        // and every column under a UNIQUE constraint. A table in another schema that shares the name
        // must not lend its key, so the lookup is pinned to the schema (the connection's own by default).
        var constraintSchema = string.IsNullOrEmpty(schemaName) ? "current_schema()" : $"'{schemaName.Replace("'", "''")}'";
        cmd.CommandText =
            "SELECT constraint_type, unnest(constraint_column_names) FROM duckdb_constraints() "
          + $"WHERE LOWER(table_name) = LOWER('{tableName.Replace("'", "''")}') AND LOWER(schema_name) = LOWER({constraintSchema}) "
          + "AND constraint_type IN ('PRIMARY KEY', 'UNIQUE')";
        if (cmd is System.Data.Common.DbCommand constraintCmd)
        {
            using var constraintReader = await constraintCmd.ExecuteReaderAsync(ct);
            while (await constraintReader.ReadAsync(ct))
            {
                var target = constraintReader.GetString(0) == "PRIMARY KEY" ? pkCols : uniqueCols;
                target.Add(constraintReader.GetString(1));
            }
        }

        var schemaFilter = string.IsNullOrEmpty(schemaName) ? "" : $"AND LOWER(table_schema) = LOWER('{schemaName}')";
        cmd.CommandText = $"SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE LOWER(table_name) = LOWER('{tableName}') {schemaFilter} ORDER BY ordinal_position";

        if (cmd is System.Data.Common.DbCommand dbCmd)
        {
            using var reader = await dbCmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var name = reader.GetString(0);
                var type = reader.GetString(1);
                var isNullableStr = reader.GetString(2);
                bool notNull = string.Equals(isNullableStr, "NO", StringComparison.OrdinalIgnoreCase);

                var width = DeclaredDecimal.Match(type);
                columns.Add(new TargetColumnInfo(
                    name, type.ToUpperInvariant(), _typeMapper.MapFromProviderType(type), !notNull,
                    pkCols.Contains(name, StringComparer.OrdinalIgnoreCase),
                    uniqueCols.Contains(name, StringComparer.OrdinalIgnoreCase), null,
                    Precision: width.Success ? int.Parse(width.Groups[1].ValueSpan) : null,
                    Scale: width.Success ? int.Parse(width.Groups[2].ValueSpan) : null));
            }
        }

        var quotedTarget = BuildQuotedTableName(schemaName, tableName);
        long? rowCount = null;
        try
        {
            cmd.CommandText = $"SELECT COUNT(*) FROM {quotedTarget}";
            if (cmd is System.Data.Common.DbCommand dbCmdRow)
            {
                var res = await dbCmdRow.ExecuteScalarAsync(ct);
                rowCount = Convert.ToInt64(res);
            }
            else
            {
                var res = cmd.ExecuteScalar();
                rowCount = Convert.ToInt64(res);
            }
        }
        catch { /* Fallback if count fails */ }

        _cachedSchema = new TargetSchemaInfo(columns, true, rowCount, null,
            pkCols.Count > 0 ? pkCols : null, uniqueCols.Count > 0 ? uniqueCols.Distinct(StringComparer.OrdinalIgnoreCase).ToList() : null);
        return _cachedSchema;
    }


    public string? GetWriteStrategy() => _options.Strategy.ToString();
    public IReadOnlyList<string>? GetRequestedPrimaryKeys() => KeyHelper.ParseKeySpec(_options.Key);
    public bool RequiresPrimaryKey() => _options.Strategy is DuckDbWriteStrategy.Upsert or DuckDbWriteStrategy.Ignore;

    public async ValueTask MigrateSchemaAsync(DtPipe.Core.Validation.SchemaCompatibilityReport report, CancellationToken ct)
    {
        var missingColumns = report.Columns
            .Where(c => c.Status == DtPipe.Core.Validation.CompatibilityStatus.MissingInTarget && c.SourceColumn != null)
            .Select(c => c.SourceColumn!)
            .ToList();

        if (missingColumns.Count == 0) return;

        await EnsureConnectionOpenAsync(ct);
        foreach (var col in missingColumns)
        {
            var safeName = _dialect.Quote(col.Name);
            var nativeType = _typeMapper.MapToProviderType(col);
            await ExecuteNonQueryAsync($"ALTER TABLE {_quotedTargetTableName} ADD COLUMN {safeName} {nativeType}", ct);
        }

        InvalidateSchemaCache();
    }
    #endregion
}
