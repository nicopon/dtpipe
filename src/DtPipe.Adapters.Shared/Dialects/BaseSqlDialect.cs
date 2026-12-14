using System.Text.RegularExpressions;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Shared.Dialects;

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
    /// SQLite-flavored parameterized conflict clause: ON CONFLICT (keys) DO UPDATE SET
    /// col = excluded.col. Exposed here so the writer keeps only parameter plumbing.
    /// </summary>
    protected static string SqliteConflictClause(IReadOnlyList<string> rawKeys, IReadOnlyList<PipeColumnInfo> columns, Func<string, string> quote)
    {
        var conflictTarget = string.Join(", ", rawKeys.Select(quote));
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
    /// Derived-table alias for wrapped source queries. Starts with a letter so dialects that
    /// forbid leading underscores on unquoted identifiers (Oracle) accept it.
    /// </summary>
    protected const string DerivedTableAlias = "dtp_q";

    /// <summary>
    /// Whether single-quoted string literals treat backslash (<c>\</c>) as an escape character.
    /// </summary>
    protected virtual bool BackslashEscapesInStringLiterals => false;

    /// <summary>
    /// Whether square brackets (<c>[...]</c>) delimit identifiers rather than array/subscript syntax.
    /// </summary>
    protected virtual bool BracketQuotedIdentifiers => false;

    /// <inheritdoc />
    public virtual string? TryApplyPushdown(SourceQuerySpec source, ScanPushdown pushdown)
    {
        if (pushdown.Limit is not (> 0)) return null;
        if (!string.IsNullOrWhiteSpace(source.QuotedTable))
            return $"SELECT * FROM {source.QuotedTable} LIMIT {pushdown.Limit.Value}";
        if (!TryPrepareSubquery(source.Query, allowWith: true, forbidTopLevelOrderBy: false, out var inner))
            return null;
        return $"SELECT * FROM ({inner}\n) AS {DerivedTableAlias} LIMIT {pushdown.Limit.Value}";
    }

    /// <summary>
    /// Validates that <paramref name="query"/> is a single read-only <c>SELECT</c> (or <c>WITH</c>)
    /// statement safe to wrap as a derived table, stripping at most one trailing semicolon.
    /// </summary>
    protected bool TryPrepareSubquery(string query, bool allowWith, bool forbidTopLevelOrderBy, out string innerQuery)
    {
        innerQuery = string.Empty;
        if (string.IsNullOrWhiteSpace(query)) return false;

        int depth = 0;
        int? trailingSemicolonAt = null;
        string? firstKeyword = null;
        string? previousTopLevelKeyword = null;
        bool hasTopLevelOrderBy = false;

        int i = 0;
        while (i < query.Length)
        {
            var c = query[i];
            if (char.IsWhiteSpace(c)) { i++; continue; }

            if (c == '-' && i + 1 < query.Length && query[i + 1] == '-'
                && (!BackslashEscapesInStringLiterals || i + 2 >= query.Length || char.IsWhiteSpace(query[i + 2])))
            {
                while (i < query.Length && query[i] != '\n' && query[i] != '\r') i++;
                continue;
            }

            if (c == '/' && i + 1 < query.Length && query[i + 1] == '*')
            {
                if (i + 2 < query.Length && query[i + 2] == '!') return false;
                var closeIdx = query.IndexOf("*/", i + 2, StringComparison.Ordinal);
                if (closeIdx < 0) return false;
                if (query.IndexOf("/*", i + 2, closeIdx - (i + 2), StringComparison.Ordinal) >= 0) return false;
                i = closeIdx + 2;
                continue;
            }

            // Any non-whitespace, non-comment token after a top-level semicolon means multiple statements.
            if (trailingSemicolonAt is not null) return false;

            if (c == '\'')
            {
                // Oracle q'...' alternate quoting uses arbitrary delimiters; refuse fail-closed.
                if (i > 0 && query[i - 1] is 'q' or 'Q'
                    && (i == 1 || !(char.IsLetterOrDigit(query[i - 2]) || query[i - 2] == '_')))
                    return false;

                i++;
                bool closed = false;
                while (i < query.Length)
                {
                    if (BackslashEscapesInStringLiterals && query[i] == '\\')
                    {
                        i += 2;
                        continue;
                    }
                    if (query[i] == '\'')
                    {
                        if (i + 1 < query.Length && query[i + 1] == '\'') { i += 2; continue; }
                        i++;
                        closed = true;
                        break;
                    }
                    i++;
                }
                if (!closed || firstKeyword is null) return false;
                if (depth == 0) previousTopLevelKeyword = null;
                continue;
            }

            if (c is '"' or '`' || (c == '[' && BracketQuotedIdentifiers))
            {
                var close = c == '[' ? ']' : c;
                i++;
                bool closed = false;
                while (i < query.Length)
                {
                    if (query[i] == close)
                    {
                        if ((close == '"' || close == '`') && i + 1 < query.Length && query[i + 1] == close)
                        {
                            i += 2;
                            continue;
                        }
                        i++;
                        closed = true;
                        break;
                    }
                    i++;
                }
                if (!closed || firstKeyword is null) return false;
                if (depth == 0) previousTopLevelKeyword = null;
                continue;
            }

            if (c == '$')
            {
                int j = i + 1;
                while (j < query.Length && (char.IsLetterOrDigit(query[j]) || query[j] == '_')) j++;
                if (j < query.Length && query[j] == '$')
                {
                    var tag = query[i..(j + 1)];
                    var closeIdx = query.IndexOf(tag, j + 1, StringComparison.Ordinal);
                    if (closeIdx < 0 || firstKeyword is null) return false;
                    i = closeIdx + tag.Length;
                    if (depth == 0) previousTopLevelKeyword = null;
                    continue;
                }
            }

            if (c == '(')
            {
                if (firstKeyword is null) return false;
                depth++;
                if (depth == 1) previousTopLevelKeyword = null;
                i++;
                continue;
            }

            if (c == ')')
            {
                depth--;
                if (depth < 0) return false;
                i++;
                continue;
            }

            if (c == ';')
            {
                if (depth != 0) return false;
                trailingSemicolonAt = i;
                i++;
                continue;
            }

            if (char.IsLetter(c) || c == '_')
            {
                var start = i;
                while (i < query.Length && (char.IsLetterOrDigit(query[i]) || query[i] == '_')) i++;
                var word = query[start..i];
                if (firstKeyword is null)
                {
                    firstKeyword = word;
                    var validStart = word.Equals("SELECT", StringComparison.OrdinalIgnoreCase)
                        || (allowWith && word.Equals("WITH", StringComparison.OrdinalIgnoreCase));
                    if (!validStart) return false;
                }
                else if (depth == 0)
                {
                    if (forbidTopLevelOrderBy
                        && string.Equals(previousTopLevelKeyword, "ORDER", StringComparison.OrdinalIgnoreCase)
                        && word.Equals("BY", StringComparison.OrdinalIgnoreCase))
                    {
                        hasTopLevelOrderBy = true;
                    }
                    previousTopLevelKeyword = word;
                }
                continue;
            }

            if (firstKeyword is null) return false;
            if (depth == 0) previousTopLevelKeyword = null;
            i++;
        }

        if (depth != 0 || firstKeyword is null || hasTopLevelOrderBy) return false;

        var slice = trailingSemicolonAt is int semi ? query[..semi] : query;
        innerQuery = slice.Trim();
        return innerQuery.Length > 0;
    }
}
