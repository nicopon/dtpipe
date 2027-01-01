using System.Data;
using Apache.Arrow;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Shared.Abstractions;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Helpers;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace DtPipe.Adapters.PostgreSQL;

public sealed partial class PostgreSqlDataWriter : BaseSqlDataWriter, IColumnTypeGate, IHoldsDeclaredColumns
{
    /// <summary>
    /// A column the type table has no row for is refused before the target exists: PostgreSQL has no 8-bit and no
    /// unsigned integer, so such a column is never widened.
    /// </summary>
    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Apache.Arrow.Schema schema)
        => ColumnTypeRefusals.Collect(schema, f => ColumnTypeRefusals.WideInteger(f) ?? PostgreSqlColumns.Refusal(f));

    private readonly PostgreSqlWriterOptions _options;
    private readonly ILogger<PostgreSqlDataWriter> _logger;
    private readonly ITypeMapper _typeMapper;
    private readonly ISqlDialect _dialect = new PostgreSqlDialect();
    private readonly List<string> _keyColumns = new();

    // The batches read as the target's columns: past it, every cell is of the type its column holds.
    private TargetConversion? _conversion;
    private string[]? _targetNames;
    private NpgsqlTypes.NpgsqlDbType[]? _columnTypes;
    // A writer per column (array, row, importer): the synchronous Write<T>() of Npgsql, which boxes nothing and allocates no Task.
    private Action<IArrowArray, int, NpgsqlBinaryImporter>[]? _arrowColumnWriters;

    public override ISqlDialect Dialect => _dialect;

    protected override ITypeMapper GetTypeMapper() => _typeMapper;

    public PostgreSqlDataWriter(string connectionString, PostgreSqlWriterOptions options, ILogger<PostgreSqlDataWriter> logger, ITypeMapper typeMapper)
        : base(connectionString)
    {
        _options = options;
        _logger = logger;
        _typeMapper = typeMapper;
    }

    protected override IDbConnection CreateConnection(string connectionString)
        => new NpgsqlConnection(StatementTimeLimit.ApplyTo(new NpgsqlConnectionStringBuilder(connectionString), "Command Timeout"));

    protected override async Task<string?> OwnDatabaseAsync(CancellationToken ct)
    {
        await EnsureConnectionOpenAsync(ct);
        return _connection!.Database;
    }

    protected override async Task<(string Schema, string Table)> ResolveTargetTableAsync(CancellationToken ct)
    {
        var placed = await PlaceRequestedTableAsync(ct);
        return await ResolveTableNativeAsync((NpgsqlConnection)_connection!, _options.Table, ct) ?? placed;
    }

    protected override async Task<TargetSchemaInfo?> ApplyWriteStrategyAsync(string resolvedSchema, string resolvedTable, CancellationToken ct)
    {
        if (_options.Strategy == PostgreSqlWriteStrategy.Recreate)
        {
            TargetSchemaInfo? existing = null;
            try { existing = await InspectTargetAsync(ct); } catch { }
            if (existing is { Exists: true }) ValidateRecreateCompatibility(_columns!, existing);
        }

        return await base.ApplyWriteStrategyAsync(resolvedSchema, resolvedTable, ct);
    }

    private async Task PrepareColumnsAsync(CancellationToken ct)
    {
        if (_arrowColumnWriters is not null) return;

        if (RequiresPrimaryKey()) await ResolveKeysAsync(_keyColumns, ct);

        _conversion = await ConversionAsync(ct);
        var columns = _conversion.Columns;
        _targetNames = columns.Select(c => c.Target.Name).ToArray();
        _columnTypes = columns.Select(c => c.Target.TakesValues
            ? PostgreSqlColumns.WriteTypeOf(ArrowTypeMapper.GetClrTypeFromField(c.Target.Field!), c.Target.NativeType)
            : NpgsqlTypes.NpgsqlDbType.Text).ToArray();
        _arrowColumnWriters = columns.Select((c, k) => BuildNpgsqlColumnWriter(_columnTypes[k], c.SourceName)).ToArray();
    }

    protected override bool IsSameColumn(string source, string target) => ColumnHelper.IsFuzzyMatch(source, target);

    /// <summary>
    /// Feeds a batch into NpgsqlBinaryImporter cell by cell, without an intermediate object?[] row buffer.
    /// </summary>
    public override async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        using (batch)
        {
            if (batch.Length == 0) return;

            await EnsureConnectionOpenAsync(ct);
            await PrepareColumnsAsync(ct);

            if (RequiresPrimaryKey())
                await WriteViaStagingAsync(batch, ct);
            else
                await CopyAsync(_quotedTargetTableName, batch, ct);
        }
    }

    /// <summary>
    /// Checks that every source column has a CLR type compatible with the existing target column.
    /// Throws <see cref="InvalidOperationException"/> with a descriptive message on the first
    /// mismatch found, preventing a cryptic <see cref="InvalidCastException"/> later in the
    /// Arrow write path.
    /// </summary>
    private static void ValidateRecreateCompatibility(
        IReadOnlyList<PipeColumnInfo> sourceColumns,
        TargetSchemaInfo existingTarget)
    {
        foreach (var sourceCol in sourceColumns)
        {
            var targetCol = existingTarget.Columns
                .FirstOrDefault(c => c.Name.Equals(sourceCol.Name, StringComparison.OrdinalIgnoreCase));
            if (targetCol?.Field is not { } held) continue;

            var srcBase = Nullable.GetUnderlyingType(sourceCol.ClrType) ?? sourceCol.ClrType;
            var tgtBase = ArrowTypeMapper.GetClrTypeFromField(held);

            if (srcBase != tgtBase)
            {
                throw new InvalidOperationException(
                    $"Recreate strategy: column '{sourceCol.Name}' has incompatible types — " +
                    $"source is '{srcBase.Name}' but existing table column is '{tgtBase.Name}' ({targetCol.NativeType}). " +
                    $"Drop the table manually before rerunning, or add --pre-exec \"DROP TABLE IF EXISTS <table> CASCADE\".");
            }
        }
    }

    private static async Task<(string Schema, string Table)?> ResolveTableNativeAsync(NpgsqlConnection connection, string inputName, CancellationToken ct)
    {
        await using var cmd = CatalogCommand(connection,
            "SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = to_regclass(@input)::oid",
            ("input", inputName));
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) ? (reader.GetString(0), reader.GetString(1)) : null;
    }

    private static NpgsqlCommand CatalogCommand(NpgsqlConnection connection, string sql, params (string Name, string Value)[] parameters)
    {
        var cmd = new NpgsqlCommand(sql, connection);
        foreach (var (name, value) in parameters) cmd.Parameters.AddWithValue(name, value);
        return cmd;
    }

    private static string BuildNativeType(string dataType, string udtName, int? maxLength, int? precision, int? scale)
    {
        return dataType.ToUpperInvariant() switch
        {
            "CHARACTER VARYING" when maxLength.HasValue => $"VARCHAR({maxLength})",
            "CHARACTER VARYING" => "VARCHAR",
            "CHARACTER" when maxLength.HasValue => $"CHAR({maxLength})",
            "CHARACTER" => "CHAR",
            "NUMERIC" when precision.HasValue && scale.HasValue => $"NUMERIC({precision},{scale})",
            "NUMERIC" when precision.HasValue => $"NUMERIC({precision})",
            "NUMERIC" => "NUMERIC",
            _ => udtName.ToUpperInvariant()
        };
    }

    protected override async Task<TargetSchemaInfo?> InspectTargetInternalAsync(CancellationToken ct = default)
    {
        await using var connection = (NpgsqlConnection)CreateConnection(_connectionString);
        await connection.OpenAsync(ct);

        var resolved = await ResolveTableNativeAsync(connection, _options.Table, ct);
        if (resolved == null) return new TargetSchemaInfo([], false, null, null, null);
        var (schemaName, tableName) = resolved.Value;

        NpgsqlCommand OfTable(string sql) => CatalogCommand(connection, sql, ("schema", schemaName), ("table", tableName));

        async Task<HashSet<string>> NamesAsync(string sql, StringComparer comparer)
        {
            var names = new HashSet<string>(comparer);
            await using var cmd = OfTable(sql);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct)) names.Add(reader.GetString(0));
            return names;
        }

        Task<HashSet<string>> ColumnsUnderAsync(char constraint) => NamesAsync(
            "SELECT a.attname FROM pg_constraint c JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey) " +
            $"WHERE c.contype = '{constraint}' AND c.conrelid = (SELECT oid FROM pg_class WHERE relname = @table AND relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = @schema))",
            StringComparer.OrdinalIgnoreCase);

        var pkColumns = await ColumnsUnderAsync('p');
        var uniqueColumns = await ColumnsUnderAsync('u');

        long? rowCount = null;
        long? sizeBytes = null;
        await using (var cmd = OfTable("SELECT (SELECT reltuples::bigint FROM pg_class WHERE relname = @table AND relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = @schema)), (SELECT pg_total_relation_size((quote_ident(@schema) || '.' || quote_ident(@table))::regclass))"))
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            if (await reader.ReadAsync(ct))
            {
                rowCount = reader.IsDBNull(0) ? null : reader.GetInt64(0);
                sizeBytes = reader.IsDBNull(1) ? null : reader.GetInt64(1);
            }
        }

        var columns = new List<TargetColumnInfo>();
        await using (var cmd = OfTable("SELECT column_name, data_type, udt_name, is_nullable, character_maximum_length, numeric_precision, numeric_scale, datetime_precision, column_default IS NOT NULL OR is_identity = 'YES' OR is_generated = 'ALWAYS' FROM information_schema.columns WHERE table_schema = @schema AND table_name = @table ORDER BY ordinal_position"))
        await using (var reader = await cmd.ExecuteReaderAsync(ct))
        {
            int? NumberAt(int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetInt32(ordinal);

            while (await reader.ReadAsync(ct))
            {
                var colName = reader.GetString(0);
                var udtName = reader.GetString(2);
                var isNullable = reader.GetString(3) == "YES";
                var maxLength = NumberAt(4);
                var numericPrecision = NumberAt(5);
                // information_schema gives a scale on eleven bits with no sign, and a NUMERIC's goes from -1000 to 1000.
                var scale = NumberAt(6) is > 1000 and var unsigned ? unsigned - 2048 : NumberAt(6);
                var nativeType = BuildNativeType(reader.GetString(1), udtName, maxLength, numericPrecision, scale);
                var field = _typeMapper.FieldOf(colName, udtName, numericPrecision, scale, isNullable);
                columns.Add(new TargetColumnInfo(colName, nativeType, field, isNullable, pkColumns.Contains(colName), uniqueColumns.Contains(colName), maxLength, IsCaseSensitive: colName != colName.ToLowerInvariant())
                {
                    Decimals = TargetField.DecimalsOf(field, scale),
                    FractionDigits = NumberAt(7),
                    IsFilledByDatabase = reader.GetBoolean(8),
                });
            }
        }

        // A type the table does not name is taken for text; a column whose type has a binary form a text is not
        // (PostgreSqlColumns.TakesText) takes no value. A domain answers as the type under it.
        if (columns.Any(c => !PostgreSqlColumns.Names(c.NativeType)))
        {
            var closed = await NamesAsync("SELECT a.attname FROM pg_attribute a JOIN pg_type c ON c.oid = a.atttypid " +
                "JOIN pg_type t ON t.oid = COALESCE(NULLIF(c.typbasetype, 0), c.oid) " +
                $"WHERE a.attrelid = format('%I.%I', @schema::text, @table::text)::regclass AND a.attnum > 0 AND NOT a.attisdropped AND NOT {PostgreSqlColumns.TakesText}",
                StringComparer.Ordinal);
            columns = columns.Select(c => PostgreSqlColumns.Names(c.NativeType) || !closed.Contains(c.Name) ? c : c with { TakesValues = false }).ToList();
        }

        return new TargetSchemaInfo(columns, true, rowCount >= 0 ? rowCount : null, sizeBytes, pkColumns.Count > 0 ? pkColumns.ToList() : null, uniqueColumns.Count > 0 ? uniqueColumns.ToList() : null, IsRowCountEstimate: true);
    }

    public override string? GetWriteStrategy() => _options.Strategy.ToString();
    protected override string? GetRequestedKeySpec() => _options.Key;
    protected override string? GetRequestedTableSpec() => _options.Table;
}
