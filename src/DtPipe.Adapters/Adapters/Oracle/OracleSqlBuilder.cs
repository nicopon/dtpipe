using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Helpers;

namespace DtPipe.Adapters.Oracle;

internal static class OracleSqlBuilder
{
    /// <summary>The MERGE of one record into the target: each value is bound once, under the name of its column.</summary>
    public static string BuildMergeSql(string targetTable, IReadOnlyList<PipeColumnInfo> columns, IReadOnlyList<string> keyColumns,
        ISqlDialect dialect, bool isUpsert)
    {
        var bound = columns.Select((c, i) => $":v{i} AS \"{c.Name}\"");
        var keys = keyColumns.Select(key => columns.First(c => c.Name.Equals(key, StringComparison.OrdinalIgnoreCase)));
        var update = MergeSpec.ModeFor(isUpsert ? MergeMode.Upsert : MergeMode.Ignore, keyColumns, columns) == MergeMode.Upsert
            ? $"WHEN MATCHED THEN UPDATE SET {string.Join(", ", columns.Where(c => !keyColumns.Contains(c.Name, StringComparer.OrdinalIgnoreCase)).Select(Equal))}"
            : "";

        return $"MERGE INTO {targetTable} T USING (SELECT {string.Join(", ", bound)} FROM DUAL) S " +
            $"ON ({string.Join(" AND ", keys.Select(Equal))}) {update} " +
            $"WHEN NOT MATCHED THEN INSERT ({Names(columns, dialect)}) VALUES ({string.Join(", ", columns.Select(c => $"S.\"{c.Name}\""))})";

        string Equal(PipeColumnInfo column) => $"T.{SqlIdentifierHelper.GetSafeIdentifier(dialect, column)} = S.\"{column.Name}\"";
    }

    public static string BuildInsertSql(string targetTable, IReadOnlyList<PipeColumnInfo> columns, ISqlDialect dialect, bool useAppendHint)
        => $"INSERT {(useAppendHint ? "/*+ APPEND */ " : "")}INTO {targetTable} ({Names(columns, dialect)}) " +
           $"VALUES ({string.Join(", ", Enumerable.Range(0, columns.Count).Select(i => $":v{i}"))})";

    private static string Names(IReadOnlyList<PipeColumnInfo> columns, ISqlDialect dialect)
        => string.Join(", ", columns.Select(c => SqlIdentifierHelper.GetSafeIdentifier(dialect, c)));
}
