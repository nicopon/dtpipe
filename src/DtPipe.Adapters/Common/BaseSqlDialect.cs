using System.Text.RegularExpressions;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Common;

/// <summary>
/// Base class for SQL dialects implementing common behavior.
/// </summary>
public abstract partial class BaseSqlDialect : ISqlDialect
{
    [GeneratedRegex(@"^[a-zA-Z_][a-zA-Z0-9_]*$")]
    private static partial Regex SimpleIdentifierRegex();

    public abstract string Normalize(string identifier);

    public abstract string Quote(string identifier);

    public virtual bool NeedsQuoting(string identifier)
    {
        if (string.IsNullOrWhiteSpace(identifier)) return false;

        // If it contains non-alphanumeric chars (except underscore), it needs quoting
        if (!SimpleIdentifierRegex().IsMatch(identifier)) return true;

        // Check against reserved keywords (can be overridden by derived classes)
        if (IsReservedKeyword(identifier)) return true;

        // Check case sensitivity requirements of the specific dialect
        if (IsCaseMismatch(identifier)) return true;

        return false;
    }

    protected abstract bool IsReservedKeyword(string identifier);

    /// <summary>
    /// Checks if the identifier's case conflicts with the dialect's default unquoted casing.
    /// </summary>
    protected abstract bool IsCaseMismatch(string identifier);

    /// <inheritdoc />
    public virtual string? TableDiscoveryQuery => null;

    /// <summary>No statement by default: a dialect must opt in to what it can actually enforce.</summary>
    public virtual string? ReadOnlySessionSql => null;

    // ── F9 staged-merge generation ──────────────────────────────────────────

    /// <inheritdoc />
    public virtual string BuildStagingMerge(MergeSpec spec)
    {
        var cols = spec.Columns.Select(c => Quote(c.Name)).ToList();
        var keys = spec.KeyColumns.Select(Quote).ToList();
        var conflictTarget = string.Join(", ", keys);

        var updateSet = string.Join(", ", spec.Columns
            .Where(c => !spec.KeyColumns.Contains(c.Name, StringComparer.OrdinalIgnoreCase))
            .Select(c => $"{Quote(c.Name)} = EXCLUDED.{Quote(c.Name)}"));

        var sb = new System.Text.StringBuilder();
        sb.Append($"INSERT INTO {spec.QuotedTargetTable} ({string.Join(", ", cols)}) ");
        sb.Append($"SELECT {string.Join(", ", cols)} FROM {spec.SourceTable} ");

        sb.Append(spec.Mode switch
        {
            MergeMode.Upsert => $"ON CONFLICT ({conflictTarget}) DO UPDATE SET {updateSet}",
            MergeMode.Ignore => $"ON CONFLICT ({conflictTarget}) DO NOTHING",
            _ => "",
        });
        return sb.ToString();
    }

    /// <inheritdoc />
    public virtual string BuildParameterizedConflictClause(IReadOnlyList<string> rawKeys, IReadOnlyList<PipeColumnInfo> columns) => "";

    /// <summary>
    /// SQLite-flavored parameterized conflict clause of an Upsert: ON CONFLICT (keys) DO UPDATE SET
    /// col = excluded.col, or DO NOTHING when there is nothing to update (<see cref="MergeSpec.ModeFor"/>).
    /// Exposed here so the writer keeps only parameter plumbing.
    /// </summary>
    protected static string SqliteConflictClause(IReadOnlyList<string> rawKeys, IReadOnlyList<PipeColumnInfo> columns, Func<string, string> quote)
    {
        var conflictTarget = string.Join(", ", rawKeys.Select(quote));
        if (MergeSpec.ModeFor(MergeMode.Upsert, rawKeys, columns) == MergeMode.Ignore)
            return $"ON CONFLICT ({conflictTarget}) DO NOTHING";
        var updateSet = string.Join(", ", columns
            .Where(c => !rawKeys.Contains(c.Name, StringComparer.OrdinalIgnoreCase))
            .Select(c =>
            {
                var safe = quote(c.Name);
                return $"{safe} = excluded.{safe}";
            }));
        return $"ON CONFLICT ({conflictTarget}) DO UPDATE SET {updateSet}";
    }

    // ── Scan pushdown ────────────────────────────────────────────────────────

    /// <summary>
    /// Top-level words after which a bound written at the end of a statement would clash with a clause the
    /// statement already has: its own row limit, a locking clause, an <c>INTO</c>.
    /// </summary>
    protected static readonly string[] TrailingBoundConflicts = ["LIMIT", "OFFSET", "FETCH", "TOP", "FOR", "INTO"];

    /// <summary>The clause that keeps the first <paramref name="limit"/> rows, written after a statement's last clause.</summary>
    protected virtual string TrailingLimitClause(int limit) => $"LIMIT {limit}";

    /// <inheritdoc />
    /// <remarks>
    /// The bound goes after the query's last clause, at the query's own level, so the source keeps the
    /// query's ORDER BY and its column names. Never wrap the query in a derived table to bound it: a derived
    /// table may rename a duplicate column (SQLite, DuckDB) and need not keep the inner order. The bound
    /// takes a line of its own, so a comment the query ends with (MySQL's <c>#</c>) cannot swallow it.
    /// </remarks>
    public virtual string? TryApplyPushdown(SourceQuerySpec source, ScanPushdown pushdown)
    {
        if (pushdown.Limit is not { } limit || limit <= 0) return null;
        if (!string.IsNullOrWhiteSpace(source.QuotedTable))
            return $"SELECT * FROM {source.QuotedTable} {TrailingLimitClause(limit)}";

        var shape = SqlStatementShape.Read(source.Query);
        if (shape is null || shape.HasTopLevelWord(TrailingBoundConflicts)) return null;
        return $"{shape.Body}\n{TrailingLimitClause(limit)}";
    }
}
