using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.Oracle;

public class OracleDialect : BaseSqlDialect
{
    /// <summary>Oracle enforces this for the whole transaction.</summary>
    public override string? ReadOnlySessionSql => "SET TRANSACTION READ ONLY";

    public static readonly OracleDialect Instance = new();
    private static readonly HashSet<string> ReservedKeywords = new(StringComparer.OrdinalIgnoreCase)
    {
        "ACCESS", "ADD", "ALL", "ALTER", "AND", "ANY", "AS", "ASC", "AUDIT", "BETWEEN", "BY", "CHAR", "CHECK", "CLUSTER", "COLUMN", "COMMENT", "COMPRESS", "CONNECT", "CREATE", "CURRENT", "DATE", "DECIMAL", "DEFAULT", "DELETE", "DESC", "DISTINCT", "DROP", "ELSE", "EXCLUSIVE", "EXISTS", "FILE", "FLOAT", "FOR", "FROM", "GRANT", "GROUP", "HAVING", "IDENTIFIED", "IMMEDIATE", "IN", "INCREMENT", "INDEX", "INITIAL", "INSERT", "INTEGER", "INTERSECT", "INTO", "IS", "LEVEL", "LIKE", "LOCK", "LONG", "MAXEXTENTS", "MINUS", "MODE", "MODIFY", "NOAUDIT", "NOCOMPRESS", "NOT", "NOWAIT", "NULL", "NUMBER", "OF", "OFFLINE", "ON", "ONLINE", "OPTION", "OR", "ORDER", "PCTFREE", "PRIOR", "PRIVILEGES", "PUBLIC", "RAW", "RENAME", "RESOURCE", "REVOKE", "ROW", "ROWID", "ROWNUM", "ROWS", "SELECT", "SESSION", "SET", "SHARE", "SIZE", "SMALLINT", "START", "SUCCESSFUL", "SYNONYM", "SYSDATE", "TABLE", "THEN", "TO", "TRIGGER", "UID", "UNION", "UNIQUE", "UPDATE", "USER", "VALIDATE", "VALUES", "VARCHAR", "VARCHAR2", "VIEW", "WHENEVER", "WHERE", "WITH"
    };

    public override string Normalize(string identifier)
    {
        return identifier.ToUpperInvariant();
    }

    public override string Quote(string identifier)
    {
        return $"\"{identifier}\"";
    }

    protected override bool IsReservedKeyword(string identifier)
    {
        return ReservedKeywords.Contains(identifier);
    }

    protected override bool IsCaseMismatch(string identifier)
    {
        // Oracle normalizes unquoted identifiers to UPPERCASE
        // Quote if contains lowercase to preserve case
        return identifier != identifier.ToUpperInvariant();
    }

    public override string? TableDiscoveryQuery => "SELECT table_name, 'TABLE' AS table_type FROM user_tables ORDER BY table_name";

    public override string? TryApplyPushdown(SourceQuerySpec source, ScanPushdown pushdown)
    {
        if (pushdown.Limit is not (> 0)) return null;
        if (!string.IsNullOrWhiteSpace(source.QuotedTable))
            return $"SELECT * FROM {source.QuotedTable} FETCH FIRST {pushdown.Limit.Value} ROWS ONLY";
        if (!TryPrepareSubquery(source.Query, allowWith: true, forbidTopLevelOrderBy: false, out var inner))
            return null;
        return $"SELECT * FROM ({inner}\n) {DerivedTableAlias} FETCH FIRST {pushdown.Limit.Value} ROWS ONLY";
    }
}
