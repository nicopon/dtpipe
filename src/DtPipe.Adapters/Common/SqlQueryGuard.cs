namespace DtPipe.Adapters.Common;

/// <summary>
/// The one classifier of a reader's query: it names the statement's first keyword and refuses a
/// query whose keyword is not on the reader's read-only list. Every database reader asks it, with
/// its own extra keywords, so a comment-aware rule exists once.
/// </summary>
/// <remarks>
/// The text is read through <see cref="SqlScanner"/>, which the dialects' scan pushdown reads through
/// too, so a comment ends at the same place for both. Leading whitespace and comments are skipped,
/// because the server ignores them too; a comment the engines would end at different places is refused,
/// since the keyword read here could differ from the one run. This is a guard against a mistaken
/// statement, not the defence: sessions are opened read-only where the engine allows it.
/// <para><see cref="StripComments"/> applies the same reading to a whole text, for a classifier that
/// scans for verbs rather than for the first keyword.</para>
/// </remarks>
public static class SqlQueryGuard
{
    private static readonly string[] BaseKeywords = { "SELECT", "WITH" };

    public static void RequireReadOnlyStatement(string query, params string[] additionalAllowedKeywords)
    {
        if (string.IsNullOrWhiteSpace(query))
            throw new ArgumentException("Query cannot be empty.", nameof(query));

        var keyword = LeadingKeyword(query, out var reason)
            ?? throw new ArgumentException($"Invalid query format: {reason}", nameof(query));

        var upper = keyword.ToUpperInvariant();
        if (BaseKeywords.Contains(upper) || additionalAllowedKeywords.Contains(upper, StringComparer.OrdinalIgnoreCase))
            return;

        throw new InvalidOperationException(
            $"Only SELECT/WITH queries are allowed. Detected: {upper}. DDL/DML statements are blocked for safety.");
    }

    /// <summary>The first keyword after whitespace and comments, or null with the reason there is none.</summary>
    public static string? LeadingKeyword(string query, out string reason)
    {
        var i = 0;
        while (i < query.Length)
        {
            if (!SqlScanner.TryRead(query, i, everyDoubleDashIsComment: true, out var token, out var refusal))
            {
                if (token.Kind == SqlTokenKind.Comment)
                {
                    reason = refusal;
                    return null;
                }
                break;
            }

            if (token.Kind is SqlTokenKind.Space or SqlTokenKind.Comment)
            {
                i = token.End;
                continue;
            }

            if (token.Kind == SqlTokenKind.Word)
            {
                reason = "";
                return query.Substring(token.Start, token.Length);
            }
            break;
        }

        reason = "the query must start with a keyword (SELECT, WITH…), after any whitespace or -- and /* */ comments.";
        return null;
    }

    /// <summary>
    /// The text with every comment replaced by one space, or the text unchanged when it holds anything
    /// the engines would read differently. Unchanged is the safe answer: a classifier that scans for
    /// verbs then sees more text, never less. Quoted spans are copied through, so a <c>--</c> inside one
    /// is not a comment.
    /// </summary>
    public static string StripComments(string query)
    {
        var result = new System.Text.StringBuilder(query.Length);
        var i = 0;
        while (i < query.Length)
        {
            if (!SqlScanner.TryRead(query, i, everyDoubleDashIsComment: false, out var token, out _))
                return query;

            if (token.Kind == SqlTokenKind.Comment)
                result.Append(' ');
            else
                result.Append(query, token.Start, token.Length);
            i = token.End;
        }

        return result.ToString();
    }
}
