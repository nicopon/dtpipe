using DtPipe.Adapters.Shared.Abstractions;
using System.Data;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Expressions;
using DtPipe.Core.Security;
using DuckDB.NET.Data;
using DuckDB.NET.Native;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// A natively columnar data writer for DuckDB that focuses on high-performance Arrow ingestion.
/// <para>
/// A run is one transaction, opened by <see cref="InitializeAsync"/> and committed at the end of
/// <see cref="CompleteAsync"/>: what the strategy does to the target (DROP, CREATE, TRUNCATE, DELETE), the
/// rows and the merge land together or not at all, so a failed or cancelled run leaves the target as it
/// was. A lake catalog attached through the init SQL records the run as one snapshot. Schema migration and
/// the hooks run outside it.
/// </para>
/// </summary>
public sealed class DuckDbDataWriter : IDataWriter, ISchemaInspector, IKeyValidator, ISchemaMigrator, IColumnTypeGate, ITargetGate, ITargetConversion, IHoldsDeclaredColumns
{
    /// <summary>What the type table has no column type for is refused before the target is touched (<see cref="DuckDbColumns.Refusal"/>).</summary>
    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Schema schema)
        => ColumnTypeRefusals.Collect(schema, DuckDbColumns.Refusal);

    /// <summary>
    /// A name DuckDB cannot place (a catalog that is not attached, a name that is both a catalog and a schema) is refused in
    /// a sample as in the run. A <c>Recreate</c> reads no target beforehand, so its DROP meets the name first. So are several
    /// columns of the rows that go to one column of the table, before a strategy empties it.
    /// </summary>
    public async Task<IReadOnlyList<TargetRefusal>> RefuseAgainstTargetAsync(Schema schema, CancellationToken ct = default)
    {
        if (RequiresTargetInspection && _target.Qualifiers.Count > 0)
        {
            await EnsureConnectionOpenAsync(ct);
            try
            {
                await DescribeTargetAsync(ct);
            }
            catch (InvalidOperationException ex)
            {
                return [new TargetRefusal(null, ex.Message)];
            }
        }
        return await SameNameColumns.InOneTableAsync(schema, IsSameColumn,
            async () => RequiresTargetInspection ? await InspectTargetAsync(ct) : null);
    }

    private readonly string _connectionString;
    private readonly DuckDbWriterOptions _options;
    private readonly ILogger<DuckDbDataWriter> _logger;
    private readonly ITypeMapper _typeMapper;
    private readonly ISqlDialect _dialect = new DtPipe.Adapters.DuckDB.DuckDbDialect();

    public bool RequiresTargetInspection => _options.Strategy != DuckDbWriteStrategy.Recreate;

    private IDbConnection? _connection;
    private System.Data.Common.DbTransaction? _transaction;
    private bool _initSqlApplied;
    // The target --table names, known from the start: the engine inspects and migrates it before InitializeAsync. Every
    // statement names it by the one quoted text, so DuckDB resolves them all to one table.
    private readonly DuckDbTableName _target;
    private readonly string _quotedTargetTableName;
    // The staging table of Upsert and Ignore: quoted for SQL, bare for the appender.
    private string? _stagingTable;
    private string? _stagingTableName;
    private IReadOnlyList<PipeColumnInfo>? _columns;
    private TargetSchemaInfo? _cachedSchema;
    // What the target's columns take, by name, as the inspection behind _cachedSchema found them.
    private readonly Dictionary<string, (DuckDbCellForm? Form, bool Writable)> _held = new(StringComparer.OrdinalIgnoreCase);
    // The source's columns the target has a place for.
    private List<PipeColumnInfo> _placed = [];
    private List<string> _keyColumns = new();

    public void InvalidateSchemaCache() => _cachedSchema = null;

    private DuckDbArrowAppender? _appender;

    private readonly IStringContentResolver? _resolver;

    public DuckDbDataWriter(string connectionString, DuckDbWriterOptions options, ILogger<DuckDbDataWriter> logger, ITypeMapper typeMapper, IStringContentResolver? resolver = null)
    {
        _connectionString = DuckHubConnectionParser.Resolve(options.Variant, connectionString);
        _options = options;
        _logger = logger;
        _typeMapper = typeMapper;
        _resolver = resolver;

        _target = DuckDbTableName.Parse(_options.Table);
        _quotedTargetTableName = _target.Quoted;
    }

    public async ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        _columns = columns;
        await EnsureConnectionOpenAsync(ct);

        // Opened after the init SQL, which may ATTACH the catalog the target lives in.
        _transaction = await ((System.Data.Common.DbConnection)_connection!).BeginTransactionAsync(ct);

        // Apply Write Strategy
        await ApplyWriteStrategyAsync(ct);

        // Initialize Internal Mapping / Appender
        await PrepareAppenderAsync(ct);
    }

    public async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        using (batch)
        {
            if (_appender is not { } appender) throw new InvalidOperationException("Not initialized");

            try
            {
                await Task.Run(() => appender.Append(batch, ct), ct);
            }
            catch (Exception ex)
            {
                if (ex is not OperationCanceledException) _logger.LogError(ex, "DuckDB Arrow Appender Failed: {Message}", ex.Message);
                appender.Discard();
                throw;
            }
        }
    }

    public async ValueTask CompleteAsync(CancellationToken ct = default)
    {
        // The last rows enter the table in the run's transaction.
        _appender?.Close();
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
                QuotedTargetTable: _quotedTargetTableName,
                SourceTable: _stagingTable,
                KeyColumns: _keyColumns,
                Columns: _placed,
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
            _appender.Discard();
            _appender.Dispose();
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
                var connection = (DuckDBConnection)_connection;
                await InterruptibleCall.RunAsync(connection.NativeConnection.Interrupt,
                    () => DuckInitSqlRunner.RunAsync(connection, _options.InitSql, _resolver, ct), ct);
            }
        }
    }

    private async Task ExecuteNonQueryAsync(string sql, CancellationToken ct)
    {
        if (_connection is not DuckDBConnection connection) throw new InvalidOperationException("Connection not open");
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await InterruptibleCall.RunAsync(connection.NativeConnection.Interrupt, () => cmd.ExecuteNonQueryAsync(ct), ct);
    }

    private async Task ApplyWriteStrategyAsync(CancellationToken ct)
    {
        InvalidateSchemaCache();

        if (_options.Strategy == DuckDbWriteStrategy.Recreate)
        {
            TargetSchemaInfo? existingSchema = null;
            try { existingSchema = await InspectTargetAsync(ct); } catch { }

            var keyCols = string.IsNullOrEmpty(_options.Key) ? null : ColumnHelper.ResolveKeyColumns(_options.Key, _columns!);

            if (existingSchema?.Exists == true && existingSchema.Columns.Count > 0)
            {
                var divergence = RecreateDivergence.Describe(
                    _quotedTargetTableName,
                    existingSchema.Columns.Select(c => c.Name),
                    _columns!.Select(c => c.Name),
                    existingSchema.PrimaryKeyColumns,
                    sourceNamesAKey: keyCols is { Count: > 0 });
                if (divergence is not null) RecreateDivergence.Warn(divergence);
            }

            await ExecuteNonQueryAsync($"DROP TABLE IF EXISTS {_quotedTargetTableName}", ct);
            await CreateTargetAsync(keyCols, ct);
        }
        else if (await InspectTargetAsync(ct) is not { Exists: true })
        {
            var keyCols = string.IsNullOrEmpty(_options.Key) ? null : ColumnHelper.ResolveKeyColumns(_options.Key, _columns!);
            await CreateTargetAsync(keyCols, ct);
        }
        else if (_options.Strategy == DuckDbWriteStrategy.Truncate)
        {
            await ExecuteNonQueryAsync($"TRUNCATE TABLE {_quotedTargetTableName}", ct);
        }
        else if (_options.Strategy == DuckDbWriteStrategy.DeleteThenInsert)
        {
            await ExecuteNonQueryAsync($"DELETE FROM {_quotedTargetTableName}", ct);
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
            await ExecuteNonQueryAsync(GenerateCreateTableSql(_quotedTargetTableName, _columns!, keyCols), ct);
        }
        catch (Exception ex) when (keyCols is { Count: > 0 } && ex is not OperationCanceledException)
        {
            throw new InvalidOperationException(
                $"Creating {_quotedTargetTableName} with PRIMARY KEY ({string.Join(", ", keyCols)}) failed: {ex.Message} " +
                "The run is rolled back, so the target is left as it was. A catalog that holds no constraints " +
                "creates its tables without --key.", ex);
        }
        // The inspection before it cached the target's absence, or the table just replaced.
        InvalidateSchemaCache();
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
        _stagingTableName = $"{_target.Table}_stage_{Guid.NewGuid():N}";
        _stagingTable = _dialect.Quote(_stagingTableName);
        await ExecuteNonQueryAsync($"CREATE TEMP TABLE {_stagingTable} AS SELECT * FROM {_quotedTargetTableName} WHERE 1=0", ct);
    }

    private async Task PrepareAppenderAsync(CancellationToken ct)
    {
        var target = await InspectTargetAsync(ct);
        if (target is not { Columns.Count: > 0 })
            throw new InvalidOperationException($"DuckDB lists no column of {_quotedTargetTableName} to write to.");

        var sources = Placed(_columns!, target);
        TargetConversion.RequireAColumn(_quotedTargetTableName, sources, _columns!.Select(c => c.Name));
        _placed = [.. sources.OrderBy(c => c.Ordinal).Select(c => _columns![c.Ordinal])];
        var columns = sources.Select(source => (source, _held[source.Target.Name].Form)).ToArray();
        // The staging table goes unqualified: the temporary catalog comes first in DuckDB's search path.
        var (catalog, schema, table) = _stagingTableName is { } staging
            ? (null, null, staging)
            : await AppenderTargetAsync(ct);
        _appender = DuckDbArrowAppender.Open(((DuckDBConnection)_connection!).NativeConnection, catalog, schema, table, target.Columns.Count, columns, _logger);
    }

    /// <summary>
    /// The target for the appender, which takes a catalog and a schema apart where a statement takes one name. The first of
    /// two parts is the catalog that bears its name, else a schema: DuckDB refused the name before this if it is both.
    /// </summary>
    private async Task<(string? Catalog, string? Schema, string Table)> AppenderTargetAsync(CancellationToken ct)
    {
        switch (_target.Qualifiers)
        {
            case [var catalog, var schema]: return (catalog, schema, _target.Table);
            case [var qualifier]:
                using (var cmd = ((DuckDBConnection)_connection!).CreateCommand())
                {
                    cmd.CommandText = $"SELECT count(*) FROM duckdb_databases() WHERE LOWER(database_name) = LOWER({Literal(qualifier)})";
                    return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct)) > 0
                        ? (qualifier, null, _target.Table)
                        : (null, qualifier, _target.Table);
                }
            default: return (null, null, _target.Table);
        }
    }

    private static string Literal(string text) => $"'{text.Replace("'", "''")}'";

    /// <inheritdoc/>
    public IBatchConversion Into(IReadOnlyList<PipeColumnInfo> columns, TargetSchemaInfo target) => new TargetConversion(Placed(columns, target));

    /// <inheritdoc/>
    public ColumnConversion? Judge(PipeColumnInfo column, TargetColumnInfo target)
        => _held.TryGetValue(target.Name, out var held) && held.Writable && held.Form is { } form ? form.Judge(column.Field) : ColumnConversion.None;

    private static bool IsSameColumn(string source, string target) => string.Equals(source, target, StringComparison.OrdinalIgnoreCase);

    // The target's columns the source has one for, of the same name, case ignored; DuckDB fills the others.
    private List<TargetConversion.Column> Placed(IReadOnlyList<PipeColumnInfo> columns, TargetSchemaInfo target)
    {
        var placed = new List<TargetConversion.Column>(target.Columns.Count);
        foreach (var column in target.Columns)
        {
            for (var i = 0; i < columns.Count; i++)
            {
                if (!IsSameColumn(columns[i].Name, column.Name)) continue;
                placed.Add(Filling(column, i, columns[i]));
                break;
            }
        }
        return placed;
    }

    // The conversion of a cell is its form's, for the run and for a sample; what a refusal says names the cast to write.
    private TargetConversion.Column Filling(TargetColumnInfo target, int ordinal, PipeColumnInfo source)
    {
        var (form, writable) = _held[target.Name];
        if (!writable)
        {
            throw new InvalidOperationException(
                $"Column '{target.Name}' is {target.NativeType}, which the DuckDB appender cannot write: " +
                "write to a column of another type.");
        }

        var cast = $"CAST({SqlIdentifierHelper.GetSafeIdentifier(_dialect, source.Name)} AS {target.NativeType})";
        var column = new TargetConversion.Column(ordinal, source.Name, target);
        return column with
        {
            Convert = sent =>
            {
                var convert = form?.From(sent);
                return value =>
                {
                    try { return convert is null ? throw new InvalidCastException() : convert(value); }
                    catch (OverflowException) { throw new OverflowException(DuckDbCellForm.NotHeld(column)); }
                    catch (DuckDbCellForm.LossException)
                    {
                        throw new ValueNotKeptException(
                            $"Column '{source.Name}' is {target.NativeType} and would keep only a part of a value of the source: " +
                            $"round or cast it in the query, {cast}.");
                    }
                    catch (InvalidCastException)
                    {
                        throw new InvalidOperationException(
                            $"Column '{source.Name}' is {target.NativeType} and the source sends {_typeMapper.NativeTypeOf(source.Field)}, " +
                            $"which the writer does not convert: cast it in the query, {cast}.");
                    }
                };
            }
        };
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
            var nativeType = _typeMapper.NativeTypeOf(col.Field);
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

        if (await DescribeTargetAsync(ct) is not { } described)
            return _cachedSchema = new TargetSchemaInfo([], false, null, null, null);

        var (pkCols, uniqueCols) = await DeclaredKeysAsync(
            [.. described.Where(c => c.Key == "PRI").Select(c => c.Name)], [.. described.Where(c => c.Key == "UNI").Select(c => c.Name)], ct);

        ReadHeld([.. described.Select(c => c.Name)]);
        var columns = described.Select(c =>
        {
            var width = DecimalSpelling.WidthOf(c.Type);
            var field = _typeMapper.FieldOf(c.Name, c.Type, width?.Precision, width?.Scale, c.Nullable);
            return new TargetColumnInfo(
                c.Name, c.Type.ToUpperInvariant(), field, c.Nullable,
                pkCols.Contains(c.Name, StringComparer.OrdinalIgnoreCase),
                uniqueCols.Contains(c.Name, StringComparer.OrdinalIgnoreCase))
            {
                IsFilledByDatabase = c.HasDefault
            };
        }).ToList();

        using var cmd = _connection!.CreateCommand();
        long? rowCount = null;
        try
        {
            cmd.CommandText = $"SELECT COUNT(*) FROM {_quotedTargetTableName}";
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
            pkCols.Count > 0 ? pkCols : null, uniqueCols.Count > 0 ? uniqueCols : null);
        return _cachedSchema;
    }

    // What each column of the target takes, read off its DuckDB type, which a query that gives no row carries whole: the
    // members of an ENUM, the length of an ARRAY.
    private void ReadHeld(IReadOnlyList<string> names)
    {
        _held.Clear();
        var connection = ((DuckDBConnection)_connection!).NativeConnection;
        var state = NativeMethods.Query.DuckDBQuery(connection, $"SELECT * FROM {_quotedTargetTableName} LIMIT 0", out var result);
        try
        {
            if (state != DuckDBState.Success) throw new InvalidOperationException($"DuckDB cannot read the columns of {_quotedTargetTableName}.");
            for (var i = 0; i < names.Count; i++)
            {
                using var type = NativeMethods.Query.DuckDBColumnLogicalType(ref result, i);
                _held[names[i]] = (DuckDbCellForm.Of(type, names[i]), !DuckDbCellForm.IsUnwritable(type));
            }
        }
        finally
        {
            NativeMethods.Query.DuckDBDestroyResult(ref result);
        }
    }

    /// <summary>
    /// The columns of the table <c>--table</c> reaches, or null when there is none. DuckDB resolves the name, as it does in
    /// every statement of the run: a filter on the catalog views would be a second reading of it, which finds a homonym of
    /// another schema or catalog. Not <c>DESCRIBE</c>, which opens the file <c>people.csv</c> for a table of that name.
    /// </summary>
    private async Task<List<(string Name, string Type, bool Nullable, string? Key, bool HasDefault)>?> DescribeTargetAsync(CancellationToken ct)
    {
        using var cmd = ((DuckDBConnection)_connection!).CreateCommand();
        cmd.CommandText = $"SELECT column_name, column_type, \"null\", \"key\", COALESCE(\"default\", 'NULL') <> 'NULL' FROM pragma_show({Literal(_quotedTargetTableName)})";
        try
        {
            using var reader = await cmd.ExecuteReaderAsync(ct);
            var columns = new List<(string, string, bool, string?, bool)>();
            while (await reader.ReadAsync(ct))
                columns.Add((reader.GetString(0), reader.GetString(1), reader.GetString(2) != "NO", reader.IsDBNull(3) ? null : reader.GetString(3), reader.GetBoolean(4)));
            return columns;
        }
        // DuckDB's class of error for a table or a schema that is not there; the driver gives it in the text alone.
        catch (DuckDBException ex) when (ex.Message.StartsWith("Catalog Error:", StringComparison.Ordinal))
        {
            return null;
        }
        catch (DuckDBException ex) when (!ct.IsCancellationRequested)
        {
            throw new InvalidOperationException(
                $"DuckDB cannot tell which table --table '{_options.Table}' names: {ex.Message.Split('\n')[0].TrimEnd()} It reads a name as " +
                "catalog.schema.table, and a part that holds a dot goes in double quotes.", ex);
        }
    }

    /// <summary>
    /// The key and the unique columns as the other engines give them: the key in declaration order, and every column under a
    /// UNIQUE constraint, those of the key included. The constraints view does not tell which table a name reaches, so among
    /// the tables that bear it the one taken declares what DuckDB described.
    /// </summary>
    private async Task<(List<string> Key, List<string> Unique)> DeclaredKeysAsync(List<string> key, List<string> unique, CancellationToken ct)
    {
        if (key.Count == 0) return (key, unique);

        using var cmd = ((DuckDBConnection)_connection!).CreateCommand();
        cmd.CommandText =
            "SELECT database_name, schema_name, constraint_type = 'PRIMARY KEY', unnest(constraint_column_names) FROM duckdb_constraints() "
          + $"WHERE LOWER(table_name) = LOWER({Literal(_target.Table)}) AND constraint_type IN ('PRIMARY KEY', 'UNIQUE')";
        var rows = new List<(string Database, string Schema, bool IsKey, string Column)>();
        using (var reader = await cmd.ExecuteReaderAsync(ct))
            while (await reader.ReadAsync(ct))
                rows.Add((reader.GetString(0), reader.GetString(1), reader.GetBoolean(2), reader.GetString(3)));

        foreach (var table in rows.GroupBy(r => (r.Database, r.Schema)))
        {
            var declaredKey = table.Where(r => r.IsKey).Select(r => r.Column).ToList();
            var declaredUnique = table.Where(r => !r.IsKey).Select(r => r.Column).Distinct(StringComparer.OrdinalIgnoreCase).ToList();
            if (key.ToHashSet(StringComparer.OrdinalIgnoreCase).SetEquals(declaredKey)
                && unique.ToHashSet(StringComparer.OrdinalIgnoreCase).SetEquals(declaredUnique.Except(declaredKey, StringComparer.OrdinalIgnoreCase)))
                return (declaredKey, declaredUnique);
        }
        return (key, unique);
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
            var nativeType = _typeMapper.NativeTypeOf(col.Field);
            await ExecuteNonQueryAsync($"ALTER TABLE {_quotedTargetTableName} ADD COLUMN {safeName} {nativeType}", ct);
        }

        InvalidateSchemaCache();
    }
    #endregion
}
