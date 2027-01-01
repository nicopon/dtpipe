using System.Data;
using DtPipe.Core.Abstractions;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Models;
using Microsoft.Extensions.Logging;
using Oracle.ManagedDataAccess.Client;
using Oracle.ManagedDataAccess.Types;

namespace DtPipe.Adapters.Oracle;

public sealed class OracleSchemaInspector : ISchemaInspector
{
    private readonly string _connectionString;
    private readonly string _schema;
    private readonly string _table;
    private readonly ILogger _logger;

    /// <summary>The inspector of <paramref name="table"/>, in <paramref name="schema"/> or, when it is empty, the session's own; both bare.</summary>
    public OracleSchemaInspector(string connectionString, string schema, string table, ILogger logger)
    {
        _connectionString = connectionString;
        _schema = schema;
        _table = table;
        _logger = logger;
    }

    public bool RequiresTargetInspection => true;

    // The database's character set, which says whether a text column's length in bytes is its length in characters.
    private const string CharacterSet = "(SELECT value FROM nls_database_parameters WHERE parameter = 'NLS_CHARACTERSET')";

    public async Task<TargetSchemaInfo?> InspectTargetAsync(CancellationToken ct = default)
    {
        if (_logger.IsEnabled(LogLevel.Debug)) _logger.LogDebug("Starting target schema inspection for table {Table}", _table);
        await using var connection = new OracleConnection(_connectionString);
        await connection.OpenAsync(ct);

        // The catalog of a named schema is in the ALL_ views, each row with its owner; the session's own is in the USER_ ones.
        var hasOwner = _schema.Length > 0;
        var views = hasOwner ? "ALL" : "USER";

        OracleCommand CatalogCommand(string sql, string table)
        {
            var cmd = connection.CreateCommand();
            cmd.BindByName = true;
            cmd.CommandText = sql;
            if (hasOwner) cmd.Parameters.Add(new OracleParameter("p_owner", _schema));
            cmd.Parameters.Add(new OracleParameter("p_table", table));
            if (_logger.IsEnabled(LogLevel.Debug)) _logger.LogDebug("Inspecting {Table}: {Sql}", table, sql);
            return cmd;
        }

        // The name as the catalog spells it, and the table's size. Oracle has no ALL_SEGMENTS: the size of a table of a named schema
        // is in a view only an administrator reads.
        using var findCmd = CatalogCommand(hasOwner
            ? @"SELECT t.table_name, t.num_rows, NULL
                 FROM ALL_TABLES t
                 WHERE UPPER(t.owner) = UPPER(:p_owner) AND UPPER(t.table_name) = UPPER(:p_table)"
            : @"SELECT t.table_name, t.num_rows, s.bytes
                 FROM USER_TABLES t
                 LEFT JOIN USER_SEGMENTS s ON t.table_name = s.segment_name AND s.segment_type = 'TABLE'
                 WHERE UPPER(t.table_name) = UPPER(:p_table)", _table);

        var matches = new List<(string TableName, long? RowCount, long? SizeBytes)>();
        using (var findReader = await findCmd.ExecuteReaderAsync(ct))
        {
            while (await findReader.ReadAsync(ct))
            {
                var catName = findReader.GetString(0);
                var rows = findReader.IsDBNull(1) ? (long?)null : Convert.ToInt64(findReader.GetValue(1));
                var bytes = findReader.IsDBNull(2) ? (long?)null : Convert.ToInt64(findReader.GetValue(2));
                matches.Add((catName, rows, bytes));
            }
        }

        if (matches.Count == 0)
        {
            if (_logger.IsEnabled(LogLevel.Debug))
                _logger.LogDebug("Table {Table} not found in catalog", _table);
            return new TargetSchemaInfo([], false, null, null, null);
        }

        // Tables whose names differ by their case alone: the name as it was given, else in upper case, which is Oracle's own.
        var (tableName, rowCount, sizeBytes) = matches
            .OrderByDescending(m => m.TableName == _table).ThenByDescending(m => m.TableName == _table.ToUpperInvariant()).First();
        if (matches.Count > 1 && tableName != _table)
            _logger.LogWarning("Ambiguous table name '{Input}': found {Count} matches ({Names}). Using '{Resolved}'.",
                _table, matches.Count, string.Join(", ", matches.Select(m => m.TableName)), tableName);

        var keyed = new List<(string Column, string Constraint)>();
        using (var cmd = CatalogCommand($@"SELECT cols.column_name, cons.constraint_type
                 FROM {views}_CONSTRAINTS cons
                 JOIN {views}_CONS_COLUMNS cols ON cons.constraint_name = cols.constraint_name{(hasOwner ? " AND cons.owner = cols.owner" : "")}
                 WHERE {(hasOwner ? "UPPER(cons.owner) = UPPER(:p_owner) AND " : "")}cons.table_name = :p_table AND cons.constraint_type IN ('P', 'U')", tableName))
        using (var constraints = await cmd.ExecuteReaderAsync(ct))
        {
            while (await constraints.ReadAsync(ct)) keyed.Add((constraints.GetString(0), constraints.GetString(1)));
        }
        HashSet<string> ColumnsUnder(string constraint)
            => keyed.Where(c => c.Constraint == constraint).Select(c => c.Column).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var pkColumns = ColumnsUnder("P");
        var uniqueColumns = ColumnsUnder("U");

        using var columnsCmd = CatalogCommand($@"SELECT
                column_name, data_type, nullable, data_length, data_precision, data_scale, char_length, {CharacterSet}, data_default
            FROM {views}_TAB_COLUMNS
            WHERE {(hasOwner ? "UPPER(owner) = UPPER(:p_owner) AND " : "")}table_name = :p_table
            ORDER BY column_id", tableName);
        columnsCmd.InitialLONGFetchSize = -1; // data_default is a LONG, which the driver reads whole only when asked to

        var columns = new List<TargetColumnInfo>();
        using var reader = await columnsCmd.ExecuteReaderAsync(ct);
        int? NumberAt(int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetInt32(ordinal);
        while (await reader.ReadAsync(ct))
        {
            var colName = reader.GetString(0);
            var dataType = reader.GetString(1);
            var isNullable = reader.GetString(2) == "Y";
            var dataLength = NumberAt(3);
            var precision = NumberAt(4);
            var scale = NumberAt(5);
            var charLength = NumberAt(6);
            var characterSet = reader.IsDBNull(7) ? "" : reader.GetString(7);
            var filled = reader.IsDBNull(8) ? "" : reader.GetString(8).Trim(); // an identity is a default too

            var nativeType = OracleColumns.NativeTypeOf(dataType, dataLength, precision, scale, charLength);
            var maxLength = charLength ?? dataLength;

            var field = OracleTypeConverter.Instance.FieldOf(colName, nativeType, precision, scale, isNullable);
            columns.Add(new TargetColumnInfo(
                colName,
                nativeType,
                field,
                isNullable,
                pkColumns.Contains(colName),
                uniqueColumns.Contains(colName),
                maxLength,
                IsCaseSensitive: colName != colName.ToUpperInvariant())
            {
                Decimals = TargetField.DecimalsOf(field, scale),
                MaxBytes = OracleColumns.CountsBytes(dataType, characterSet) ? dataLength : null,
                // Oracle removes no default: one that was taken away reads NULL.
                IsFilledByDatabase = filled.Length > 0 && !filled.Equals("NULL", StringComparison.OrdinalIgnoreCase),
                // Oracle reports the digits of a second a TIMESTAMP keeps as its scale, and a DATE keeps whole seconds.
                FractionDigits = nativeType.StartsWith("DATE", StringComparison.OrdinalIgnoreCase) ? 0
                    : nativeType.StartsWith("TIMESTAMP", StringComparison.OrdinalIgnoreCase) ? scale : null
            });
        }

        return new TargetSchemaInfo(
            columns,
            true,
            rowCount,
            sizeBytes,
            pkColumns.Count > 0 ? pkColumns.ToList() : null,
            uniqueColumns.Count > 0 ? uniqueColumns.ToList() : null,
            IsRowCountEstimate: true
        );
    }

    /// <summary>
    /// Resolves a table name using DBMS_UTILITY.NAME_RESOLVE.
    /// This handles synonyms, public synonyms, and schema-qualified names, returning the actual owner and table name.
    /// </summary>
    public static async Task<(string Schema, string Table)> ResolveTargetTableAsync(OracleConnection connection, string inputName, CancellationToken ct)
    {
        using var cmd = connection.CreateCommand();
        cmd.BindByName = true;
        cmd.CommandText = @"
            DECLARE
              v_schema VARCHAR2(128);
              v_part1  VARCHAR2(128);
              v_part2  VARCHAR2(128);
              v_dblink VARCHAR2(128);
              v_part1_type NUMBER;
              v_object_number NUMBER;
            BEGIN
              DBMS_UTILITY.NAME_RESOLVE(
                name => :name,
                context => 2,
                schema => v_schema,
                part1 => v_part1,
                part2 => v_part2,
                dblink => v_dblink,
                part1_type => v_part1_type,
                object_number => v_object_number
              );
              :out_schema := v_schema;
              :out_table := v_part1;
            END;";

        cmd.Parameters.Add(new OracleParameter("name", inputName));

        var pSchema = new OracleParameter("out_schema", OracleDbType.Varchar2, 128) { Direction = ParameterDirection.Output };
        var pTable = new OracleParameter("out_table", OracleDbType.Varchar2, 128) { Direction = ParameterDirection.Output };

        cmd.Parameters.Add(pSchema);
        cmd.Parameters.Add(pTable);

        await cmd.ExecuteNonQueryAsync(ct);

        string schema = ReadOutputString(pSchema.Value);
        string table = ReadOutputString(pTable.Value);

        return (schema, table);
    }

    internal static string ReadOutputString(object? value) => value switch
    {
        null or DBNull => "",
        OracleString os => os.IsNull ? "" : os.Value,
        string s => s,
        _ => value.ToString() ?? "",
    };

    /// <summary>
    /// Quotes an identifier only if necessary (i.e. contains lowercase, spaces, or special characters).
    /// Oracle defaults to UPPERCASE for unquoted identifiers.
    /// </summary>
    public static string GetSmartQuotedIdentifier(string identifier)
    {
        if (string.IsNullOrEmpty(identifier)) return "";

        bool isAllUpper = true;
        bool isValidChars = true;

        if (!char.IsLetter(identifier[0])) isValidChars = false;

        foreach (var c in identifier)
        {
            if (char.IsLower(c)) isAllUpper = false;
            if (!char.IsLetterOrDigit(c) && c != '_' && c != '$' && c != '#') isValidChars = false;
        }

        if (isAllUpper && isValidChars) return identifier;

        return $"\"{identifier}\"";
    }
}
