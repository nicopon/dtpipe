using System.Data;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Models;
using DtPipe.Core.Helpers;
using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.Shared.Abstractions;

/// <summary>
/// Abstract base class for SQL-based DataWriters that share common lifecycle logic:
/// Connection management, Table resolution, Strategy handling (Recreate/Truncate/etc.), and Schema introspection.
/// </summary>
public abstract class BaseSqlDataWriter : IDataWriter, ISchemaInspector, IKeyValidator, ISchemaMigrator, ITargetGate, ITargetConversion
{
    protected readonly string _connectionString;
    protected IDbConnection? _connection;
    protected string _quotedTargetTableName = "";
    protected IReadOnlyList<PipeColumnInfo>? _columns;

    public abstract ISqlDialect Dialect { get; }

    protected BaseSqlDataWriter(string connectionString)
    {
        _connectionString = connectionString;
    }

    /// <summary>A strategy that makes the table again takes nothing from the one that is there.</summary>
    public virtual bool RequiresTargetInspection => GetWriteStrategy() != nameof(WriteStrategyDescriptions.Recreate);

    #region ISchemaInspector Implementation
    private TargetSchemaInfo? _cachedSchema;

    /// <summary>
    /// Implementation of ISchemaInspector. Returns a cached result if available.
    /// Derived classes should implement InspectTargetInternalAsync.
    /// </summary>
    public virtual async Task<TargetSchemaInfo?> InspectTargetAsync(CancellationToken ct = default)
    {
        if (_cachedSchema != null) return _cachedSchema;
        await PlaceRequestedTableAsync(ct);
        _cachedSchema = await InspectTargetInternalAsync(ct);
        return _cachedSchema;
    }

    public void InvalidateSchemaCache() => _cachedSchema = null;

    /// <summary>
    /// Actual implementation of schema inspection, to be implemented by derived classes.
    /// </summary>
    protected abstract Task<TargetSchemaInfo?> InspectTargetInternalAsync(CancellationToken ct);
    #endregion

    #region ITargetConversion Implementation
    private TargetConversion? _conversion;

    /// <inheritdoc/>
    public IBatchConversion Into(IReadOnlyList<PipeColumnInfo> columns, TargetSchemaInfo target)
        => new TargetConversion(Placed(NormalizeColumns(columns), target));

    /// <inheritdoc/>
    public ColumnConversion? Judge(PipeColumnInfo column, TargetColumnInfo target)
        => TargetConversion.Judge(column.Field, Holding(new TargetConversion.Column(0, SourceName(column), target), column));

    /// <summary>
    /// The batches of the run as the columns of its target, as the strategy left it: every cell a writer sends comes from there.
    /// A table the inspection does not see (one of the session itself) is the one the run's columns declare.
    /// </summary>
    protected async ValueTask<TargetConversion> ConversionAsync(CancellationToken ct)
    {
        if (_conversion is not null) return _conversion;
        var target = await InspectTargetAsync(ct);
        var placed = Placed(_columns!, target is { Exists: true, Columns.Count: > 0 } ? target : Declared(_columns!));
        TargetConversion.RequireAColumn(_quotedTargetTableName, placed, _columns!.Select(SourceName));
        return _conversion = new TargetConversion(placed);
    }

    /// <summary>
    /// What <paramref name="column"/> holds of a value of <paramref name="source"/>, where the type its catalog reports does not
    /// say it.
    /// </summary>
    protected virtual TargetConversion.Column Holding(TargetConversion.Column column, PipeColumnInfo source) => column;

    /// <summary>Whether a column of the run and one of the target are the same.</summary>
    protected virtual bool IsSameColumn(string source, string target) => string.Equals(source, target, StringComparison.OrdinalIgnoreCase);

    // The run's columns the target has a place for; the engine's report of the target names the others.
    private List<TargetConversion.Column> Placed(IReadOnlyList<PipeColumnInfo> columns, TargetSchemaInfo target)
    {
        var placed = new List<TargetConversion.Column>(columns.Count);
        for (var i = 0; i < columns.Count; i++)
        {
            if (target.Columns.FirstOrDefault(c => IsSameColumn(columns[i].Name, c.Name)) is { } column)
                placed.Add(Holding(new TargetConversion.Column(i, SourceName(columns[i]), column), columns[i]));
        }
        return placed;
    }

    private TargetSchemaInfo Declared(IReadOnlyList<PipeColumnInfo> columns)
        => new(columns.Select(c =>
        {
            var native = GetTypeMapper().NativeTypeOf(c.Field);
            var width = DecimalSpelling.WidthOf(native);
            return new TargetColumnInfo(c.Name, native, GetTypeMapper().FieldOf(c.Name, native, width?.Precision, width?.Scale, true), true, false, false);
        }).ToList(), true, null, null, null);
    #endregion

    #region IKeyValidator Implementation
    /// <summary>
    /// The strategy's name, a member of <see cref="WriteStrategyDescriptions"/>: what this class does to the target before the
    /// first row, and whether it needs a key, follow from it.
    /// </summary>
    public virtual string? GetWriteStrategy() => "Unknown";

    /// <summary>
    /// Returns the requested primary key column names, parsed from the writer options.
    /// Derived classes must override <see cref="GetRequestedKeySpec"/> to provide the raw --key value.
    /// </summary>
    public virtual IReadOnlyList<string>? GetRequestedPrimaryKeys()
        => KeyHelper.ParseKeySpec(GetRequestedKeySpec());

    /// <summary>
    /// Returns the raw --key option value from writer options. Derived classes must override.
    /// Returns null if no key was specified.
    /// </summary>
    protected virtual string? GetRequestedKeySpec() => null;

    /// <summary>
    /// Returns the raw --table option value, before any parsing trimmed its quotes. Derived
    /// classes must override for a caller's explicit quoting to survive to
    /// <see cref="BuildQuotedTableName"/>.
    /// </summary>
    protected virtual string? GetRequestedTableSpec() => null;

    public virtual bool RequiresPrimaryKey()
        => GetWriteStrategy() is nameof(WriteStrategyDescriptions.Upsert) or nameof(WriteStrategyDescriptions.Ignore);
    #endregion

    public async ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        _columns = NormalizeColumns(columns);

        await EnsureConnectionOpenAsync(ct);

        var (resolvedSchema, resolvedTable) = await ResolveTargetTableAsync(ct);
        _quotedTargetTableName = BuildQuotedTableName(resolvedSchema, resolvedTable);

        var postStrategySchema = await ApplyWriteStrategyAsync(resolvedSchema, resolvedTable, ct);
        if (postStrategySchema != null)
        {
            _cachedSchema = postStrategySchema;
        }

        await OnInitializedAsync(ct);
    }

    protected virtual List<PipeColumnInfo> NormalizeColumns(IReadOnlyList<PipeColumnInfo> columns)
    {
        var normalized = new List<PipeColumnInfo>(columns.Count);
        foreach (var col in columns)
        {
            if (col.IsCaseSensitive)
            {
                normalized.Add(col);
            }
            else
            {
                // Normalize to dialect default (e.g. lowercase for PG) to match target schema expectations
                normalized.Add(col.Renamed(Dialect.Normalize(col.Name)) with { OriginalName = SourceName(col) });
            }
        }
        return normalized;
    }

    /// <summary>
    /// The name of a column as its source spells it, which a refusal quotes: the person corrects the query, not the name
    /// the dialect folds. The SQL names the column by <see cref="PipeColumnInfo.Name"/>.
    /// </summary>
    protected static string SourceName(PipeColumnInfo column) => column.OriginalName ?? column.Name;

    /// <summary>
    /// Synchronizes source column metadata with the target schema information.
    /// Updates Name (to match exact casing in target DB), IsCaseSensitive flag,
    /// and ClrType (to enable correct type conversion, e.g. string → DateTime).
    /// Columns not found in the target schema are kept unchanged.
    /// </summary>
    protected void SyncColumnsFromIntrospection(TargetSchemaInfo targetSchema)
    {
        if (_columns == null) return;

        var synced = new List<PipeColumnInfo>(_columns.Count);
        foreach (var col in _columns)
        {
            var targetCol = targetSchema.Columns.FirstOrDefault(
                tc => tc.Name.Equals(col.Name, StringComparison.OrdinalIgnoreCase)
            );

            if (targetCol != null)
            {
                synced.Add(col.Renamed(targetCol.Name) with { IsCaseSensitive = targetCol.IsCaseSensitive });
            }
            else
            {
                synced.Add(col);
            }
        }
        _columns = synced;
    }

    protected virtual async Task EnsureConnectionOpenAsync(CancellationToken ct)
    {
        if (_connection != null && _connection.State != ConnectionState.Open)
        {
            _connection.Dispose();
            _connection = null;
        }

        if (_connection == null)
        {
            _connection = CreateConnection(_connectionString);
        }

        if (_connection.State != ConnectionState.Open)
        {
            if (_connection is System.Data.Common.DbConnection dbConn)
            {
                await dbConn.OpenAsync(ct);
            }
            else
            {
                _connection.Open();
            }
        }
    }

    /// <summary>
    /// Derived classes must implement connection creation.
    /// </summary>
    protected abstract IDbConnection CreateConnection(string connectionString);

    /// <summary>
    /// Resolves the effective Schema and Table name.
    /// If table doesn't exist, returns the parsed strategy intention.
    /// </summary>
    protected abstract Task<(string Schema, string Table)> ResolveTargetTableAsync(CancellationToken ct);

    /// <summary>Whether a table's name takes a schema ahead of it, or what the engine calls one.</summary>
    protected virtual bool HasSchemas => true;

    /// <summary>
    /// The name that stands for the connection's own database ahead of <c>schema.table</c>, or null when the engine has no
    /// such part.
    /// </summary>
    protected virtual Task<string?> OwnDatabaseAsync(CancellationToken ct) => Task.FromResult<string?>(null);

    /// <summary>
    /// The schema (empty: the connection's default) and the table <c>--table</c> names, bare, or a refusal of a name this
    /// connection does not hold. Asked before the engine is: an engine may find the table of another database and give an
    /// identifier that means another one in this database.
    /// </summary>
    /// <exception cref="InvalidOperationException">The name is outside the connection, or is no name.</exception>
    protected async Task<(string Schema, string Table)> PlaceRequestedTableAsync(CancellationToken ct)
    {
        var text = (GetRequestedTableSpec() ?? string.Empty).Trim();
        if (text.Length == 0) return (string.Empty, text);

        var quoted = Dialect.Quote("x");
        var parts = QualifiedTableName.Split(text, quoted[0], quoted[^1]);
        var most = HasSchemas ? 2 : 1;
        var own = parts.Length == most + 1 ? await OwnDatabaseAsync(ct) : null;
        if (own is not null && string.Equals(parts[0], own, StringComparison.OrdinalIgnoreCase)) parts = parts[1..];
        if (parts.Length > most)
            throw new InvalidOperationException(
                $"--table '{text}' names a table outside this connection, which holds {(HasSchemas ? "schema.table" : "table")}" +
                $"{(own is null ? "" : $" of its own database '{own}'")}: connect to the database that holds it. A part whose own name " +
                $"holds a dot goes in quotes, as in {Dialect.Quote("a.b")}.");
        return parts.Length == 2 ? (parts[0], parts[1]) : (string.Empty, parts[0]);
    }

    /// <summary>
    /// A name outside the connection, and several columns of the rows that go to one column of the table, are refused in a sample
    /// as in the run, before a strategy empties the table.
    /// </summary>
    public async Task<IReadOnlyList<TargetRefusal>> RefuseAgainstTargetAsync(Apache.Arrow.Schema schema, CancellationToken ct = default)
    {
        try
        {
            await PlaceRequestedTableAsync(ct);
        }
        catch (InvalidOperationException ex)
        {
            return [new TargetRefusal(null, ex.Message)];
        }
        return await SameNameColumns.InOneTableAsync(schema, IsSameColumn,
            async () => RequiresTargetInspection ? await InspectTargetAsync(ct) : null);
    }

    protected virtual string BuildQuotedTableName(string schema, string table)
    {
        var safeSchema = SafeTableIdentifier(schema);
        var safeTable = SafeTableIdentifier(table);
        return string.IsNullOrEmpty(safeSchema) ? safeTable : $"{safeSchema}.{safeTable}";
    }

    /// <summary>
    /// One segment of the target table name: folded to the engine's own casing, then quoted only
    /// if something other than case still requires it — a reserved word, a special character.
    /// </summary>
    /// <remarks>
    /// This is the rule <see cref="NormalizeColumns"/> already applies to every column, and the
    /// table name was the one identifier escaping it. Quoting to preserve the case as typed made
    /// Oracle store <c>"stock_moves"</c>, which <c>SELECT * FROM stock_moves</c> from SQL*Plus or
    /// any other tool cannot reach (ORA-00942) — a table addressable by dtpipe alone. Folding
    /// costs the ability to create a case-sensitive table name; the columns gave that up already,
    /// and being reachable is worth more than being spelled back.
    /// </remarks>
    private string SafeTableIdentifier(string identifier)
    {
        if (string.IsNullOrEmpty(identifier)) return identifier;

        // A caller who quoted the value in --table has spelled out the identifier they want, and
        // that is now the only way to ask for a case the engine would otherwise fold. The parsing
        // on the way here strips the quotes, so the intent is read off the raw option.
        if (GetRequestedTableSpec()?.Contains('"') == true) return Dialect.Quote(identifier);

        var normalized = Dialect.Normalize(identifier);
        return Dialect.NeedsQuoting(normalized) ? Dialect.Quote(normalized) : normalized;
    }

    /// <summary>
    /// Resolves the primary key columns for Upsert/Ignore strategies.
    /// 1. Reads PK from target schema introspection
    /// 2. Falls back to user-specified --key option
    /// 3. Throws if strategy requires PK and none found
    /// Derived classes call this once the strategy is applied, when it <see cref="RequiresPrimaryKey"/>.
    /// </summary>
    protected async Task<List<string>> ResolveKeysAsync(List<string> keyColumns, CancellationToken ct)
    {
        keyColumns.Clear();

        var targetInfo = await InspectTargetAsync(ct);
        if (targetInfo?.PrimaryKeyColumns != null)
        {
            keyColumns.AddRange(targetInfo.PrimaryKeyColumns);
        }

        if (keyColumns.Count == 0)
        {
            var keySpec = GetRequestedKeySpec();
            if (!string.IsNullOrEmpty(keySpec) && _columns != null)
            {
                keyColumns.AddRange(ColumnHelper.ResolveKeyColumns(keySpec, _columns));
            }
        }

        if (keyColumns.Count == 0 && RequiresPrimaryKey())
        {
            throw new InvalidOperationException(
                $"Strategy {GetWriteStrategy()} requires a Primary Key. None detected.");
        }

        return keyColumns;
    }

    /// <summary>
    /// Leaves the target as the strategy wants it before the first row. The strategies that empty or drop the table are named; the
    /// others, and none at all, keep its rows and create it when it does not exist.
    /// </summary>
    protected virtual Task<TargetSchemaInfo?> ApplyWriteStrategyAsync(string resolvedSchema, string resolvedTable, CancellationToken ct)
        => GetWriteStrategy() switch
        {
            nameof(WriteStrategyDescriptions.Recreate) => ApplyRecreateStrategyAsync(ct),
            nameof(WriteStrategyDescriptions.Truncate) => ApplyTruncateStrategyAsync(ct),
            nameof(WriteStrategyDescriptions.DeleteThenInsert) => ApplyDeleteThenInsertStrategyAsync(ct),
            _ => ApplyAppendStrategyAsync(ct),
        };

    /// <summary>
    /// Common Recreate strategy implementation: Introspect → Warn if the target differs → Drop →
    /// Create from the source schema. The key is the one <c>--key</c> names, never the old table's.
    /// </summary>
    protected async Task<TargetSchemaInfo?> ApplyRecreateStrategyAsync(CancellationToken ct)
    {
        TargetSchemaInfo? existingSchema = null;
        try { existingSchema = await InspectTargetAsync(ct); } catch { }

        if (existingSchema?.Exists == true && existingSchema.Columns.Count > 0)
        {
            var divergence = RecreateDivergence.Describe(
                _quotedTargetTableName,
                existingSchema.Columns.Select(c => c.Name),
                _columns!.Select(c => c.Name),
                existingSchema.PrimaryKeyColumns,
                sourceNamesAKey: GetRequestedPrimaryKeys() is { Count: > 0 });
            if (divergence is not null) RecreateDivergence.Warn(divergence);
        }

        await ExecuteDropTableSafeAsync(ct);
        await ExecuteNonQueryAsync(GetCreateTableSql(_quotedTargetTableName, _columns!), ct);
        InvalidateSchemaCache();
        return null;
    }

    /// <summary>
    /// Common Truncate strategy implementation: Truncate → return schema with RowCount=0.
    /// </summary>
    protected async Task<TargetSchemaInfo?> ApplyTruncateStrategyAsync(CancellationToken ct)
    {
        await EnsureTableExistsBaseAsync(ct);
        await ExecuteNonQueryAsync(GetTruncateTableSql(_quotedTargetTableName), ct);
        var previous = await InspectTargetAsync(ct);
        if (previous != null) return previous with { RowCount = 0 };
        InvalidateSchemaCache();
        return null;
    }

    /// <summary>
    /// Common DeleteThenInsert strategy: DELETE FROM target.
    /// </summary>
    protected async Task<TargetSchemaInfo?> ApplyDeleteThenInsertStrategyAsync(CancellationToken ct)
    {
        await EnsureTableExistsBaseAsync(ct);
        await ExecuteNonQueryAsync($"DELETE FROM {_quotedTargetTableName}", ct);
        return null;
    }

    /// <summary>
    /// Common Append strategy: ensure table exists.
    /// </summary>
    protected async Task<TargetSchemaInfo?> ApplyAppendStrategyAsync(CancellationToken ct)
    {
        await EnsureTableExistsBaseAsync(ct);
        var existing = await InspectTargetAsync(ct);
        if (existing?.Exists == false)
        {
            InvalidateSchemaCache();
        }
        return null;
    }

    /// <summary>
    /// Drops the target table, swallowing "table does not exist" errors.
    /// Uses DROP TABLE IF EXISTS by default. Oracle overrides to catch ORA-00942.
    /// </summary>
    protected virtual async Task ExecuteDropTableSafeAsync(CancellationToken ct)
    {
        await ExecuteNonQueryAsync($"DROP TABLE IF EXISTS {_quotedTargetTableName}", ct);
    }

    /// <summary>
    /// Ensures the target table exists, creating it if needed.
    /// </summary>
    protected virtual async Task EnsureTableExistsBaseAsync(CancellationToken ct)
    {
        var existing = await InspectTargetAsync(ct);
        if (existing?.Exists != true)
        {
            var createSql = GetCreateTableSql(_quotedTargetTableName, _columns!);
            await ExecuteNonQueryAsync(createSql, ct);
            InvalidateSchemaCache();
        }
    }

    /// <summary>
    /// Hook for post-initialization logic (e.g. creating specific commands, bulk copy instances).
    /// </summary>
    protected virtual ValueTask OnInitializedAsync(CancellationToken ct) => ValueTask.CompletedTask;

    public abstract ValueTask WriteRecordBatchAsync(Apache.Arrow.RecordBatch batch, CancellationToken ct = default);

    public virtual async ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
    {
        await EnsureConnectionOpenAsync(ct);
        await ExecuteNonQueryAsync(command, ct);
    }

    public virtual async ValueTask CompleteAsync(CancellationToken ct = default)
    {
        await ValueTask.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        await DisposeResourcesAsync();

        if (_connection != null)
        {
            if (_connection is IAsyncDisposable asyncDisposable)
            {
                await asyncDisposable.DisposeAsync();
            }
            else
            {
                _connection.Dispose();
            }
            _connection = null;
        }
    }

    /// <summary>Releases what the writer holds beside the connection.</summary>
    protected virtual ValueTask DisposeResourcesAsync() => ValueTask.CompletedTask;

    /// <summary>The statement that creates a table of <paramref name="columns"/>, its primary key the one <c>--key</c> names.</summary>
    protected virtual string GetCreateTableSql(string tableName, IEnumerable<PipeColumnInfo> columns)
    {
        var all = columns.ToList();
        var keys = ColumnHelper.ResolveKeyColumns(string.Join(",", GetRequestedPrimaryKeys() ?? []), all)
            .Select(key => all.First(c => c.Name == key)).ToList();

        var parts = all.Select(c => $"{SafeName(c)} {TypeOf(c)}").ToList();
        if (keys.Count > 0) parts.Add($"PRIMARY KEY ({string.Join(", ", keys.Select(SafeName))})");
        return $"CREATE TABLE {tableName} ({string.Join(", ", parts)})";

        string SafeName(PipeColumnInfo column) => SqlIdentifierHelper.GetSafeIdentifier(Dialect, column);
        string TypeOf(PipeColumnInfo column)
        {
            var native = GetTypeMapper().NativeTypeOf(column.Field);
            return keys.Contains(column) ? KeyTypeOf(native) : native;
        }
    }

    /// <summary>
    /// What a created table declares a key column of <paramref name="nativeType"/> as, where the engine cannot index that type.
    /// </summary>
    protected virtual string KeyTypeOf(string nativeType) => nativeType;

    protected virtual string GetTruncateTableSql(string tableName) => $"TRUNCATE TABLE {tableName}";
    protected virtual string GetDropTableSql(string tableName) => $"DROP TABLE {tableName}";

    /// <summary>
    /// The DDL keyword used for adding a column. Default: "ADD COLUMN".
    /// SQL Server and Oracle override this to "ADD" (no COLUMN keyword).
    /// </summary>
    protected virtual string AddColumnKeyword => "ADD COLUMN";

    protected virtual string GetAddColumnSql(string tableName, PipeColumnInfo column)
    {
        var safeName = SqlIdentifierHelper.GetSafeIdentifier(Dialect, column);
        var type = GetTypeMapper().NativeTypeOf(column.Field);
        var nullability = column.IsNullable ? "" : " NOT NULL";
        return $"ALTER TABLE {tableName} {AddColumnKeyword} {safeName} {type}{nullability}";
    }

    public virtual async ValueTask MigrateSchemaAsync(DtPipe.Core.Validation.SchemaCompatibilityReport report, CancellationToken ct)
    {
        var missingColumns = report.Columns
            .Where(c => c.Status == DtPipe.Core.Validation.CompatibilityStatus.MissingInTarget && c.SourceColumn != null)
            .Select(c => c.SourceColumn!)
            .ToList();

        if (missingColumns.Count == 0) return;

        // Ensure connection is open and table name is resolved before running DDL.
        // MigrateSchemaAsync may be called before InitializeAsync (schema validation phase).
        await EnsureConnectionOpenAsync(ct);
        if (string.IsNullOrEmpty(_quotedTargetTableName))
        {
            var (schema, table) = await ResolveTargetTableAsync(ct);
            _quotedTargetTableName = BuildQuotedTableName(schema, table);
        }

        foreach (var col in missingColumns)
        {
            var sql = GetAddColumnSql(_quotedTargetTableName, col);
            await ExecuteNonQueryAsync(sql, ct);
        }

        // Clear cached schema and re-sync columns from introspection to pick up new metadata
        _cachedSchema = null;
        var updatedSchema = await InspectTargetAsync(ct);
        if (updatedSchema != null)
        {
            SyncColumnsFromIntrospection(updatedSchema);
        }
    }

    // Helpers for Strategy Implementation

    /// <summary>
    /// Interrupts the statement the connection runs, from another thread than the one that waits for it
    /// (<see cref="InterruptibleCall"/>). Nothing by default: the driver of a server cancels its statement on the token.
    /// </summary>
    protected virtual void Interrupt() { }

    protected Task ExecuteNonQueryAsync(string sql, CancellationToken ct)
    {
        if (_connection == null) throw new InvalidOperationException("Connection not initialized");
        return InterruptibleCall.RunAsync(Interrupt, () => ExecuteStatementAsync(_connection, sql, ct), ct);
    }

    private static async Task ExecuteStatementAsync(IDbConnection connection, string sql, CancellationToken ct)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        if (cmd is System.Data.Common.DbCommand dbCmd)
        {
            await dbCmd.ExecuteNonQueryAsync(ct);
        }
        else
        {
            cmd.ExecuteNonQuery();
        }
    }

    /// <summary>
    /// Returns the ITypeMapper instance. Must be implemented by derived classes.
    /// </summary>
    protected abstract ITypeMapper GetTypeMapper();
}
