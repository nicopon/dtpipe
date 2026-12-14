namespace DtPipe.Adapters.Common;

/// <summary>What a span of SQL text is, read the way every engine reads it.</summary>
internal enum SqlTokenKind { Space, Comment, Quoted, Word, Symbol }

/// <summary>A span of SQL text: its kind, where it starts and how many characters it holds.</summary>
internal readonly record struct SqlToken(SqlTokenKind Kind, int Start, int Length)
{
    public int End => Start + Length;
}

/// <summary>
/// Reads SQL text one span at a time, the way every engine reads it, and refuses a span the engines
/// delimit differently. <see cref="SqlQueryGuard"/> and the dialects' scan pushdown both read through it,
/// so a comment, a literal or a quoted name ends at the same place for every reader of a query.
/// </summary>
/// <remarks>
/// <para>A comment is <c>/* … */</c>, refused when it opens with <c>/*!</c> (MySQL executes it), is never
/// closed, or holds another <c>/*</c> (PostgreSQL nests comments, MySQL does not); and <c>--</c> followed by
/// whitespace or the end of the text, since MySQL reads <c>1--1</c> as arithmetic. A <c>#</c> comment is
/// text.</para>
/// <para>A quoted span — <c>'…'</c>, <c>"…"</c>, <c>`…`</c>, <c>[…]</c> — ends at its closing character, a
/// doubled one being part of it. It is refused when it holds a backslash (MySQL and PostgreSQL's
/// <c>E'…'</c> escape with it), opens right after a <c>q</c> (Oracle's <c>q'…'</c> picks its own
/// delimiter) or is never closed. A <c>$</c> before a letter, an underscore or another <c>$</c> is refused:
/// PostgreSQL and DuckDB open a dollar quote there.</para>
/// </remarks>
internal static class SqlScanner
{
    /// <summary>
    /// Reads the span at <paramref name="position"/>. False, with the reason, when the engines would delimit
    /// it differently; <paramref name="token"/> then still names the kind of span refused.
    /// <paramref name="everyDoubleDashIsComment"/> takes every <c>--</c> for a comment, as all engines but
    /// MySQL do: only a reader of what precedes a statement's first keyword may ask it, since no statement
    /// starts with a minus.
    /// </summary>
    public static bool TryRead(string text, int position, bool everyDoubleDashIsComment, out SqlToken token, out string reason)
    {
        reason = "";
        var c = text[position];

        if (char.IsWhiteSpace(c))
        {
            var end = position + 1;
            while (end < text.Length && char.IsWhiteSpace(text[end])) end++;
            token = new(SqlTokenKind.Space, position, end - position);
            return true;
        }

        if (c == '-' && position + 1 < text.Length && text[position + 1] == '-'
            && (everyDoubleDashIsComment || position + 2 >= text.Length || char.IsWhiteSpace(text[position + 2])))
        {
            var end = position;
            while (end < text.Length && text[end] != '\n' && text[end] != '\r') end++;
            token = new(SqlTokenKind.Comment, position, end - position);
            return true;
        }

        if (c == '/' && position + 1 < text.Length && text[position + 1] == '*')
            return TryReadBlockComment(text, position, out token, out reason);

        if (c is '\'' or '"' or '`' or '[')
            return TryReadQuoted(text, position, out token, out reason);

        if (c == '$' && position + 1 < text.Length
            && (text[position + 1] == '$' || char.IsLetter(text[position + 1]) || text[position + 1] == '_'))
        {
            token = new(SqlTokenKind.Quoted, position, 1);
            reason = "a $ before a name or another $ opens a dollar quote in PostgreSQL and DuckDB only.";
            return false;
        }

        if (char.IsLetterOrDigit(c) || c == '_')
        {
            var end = position + 1;
            while (end < text.Length && (char.IsLetterOrDigit(text[end]) || text[end] == '_')) end++;
            token = new(SqlTokenKind.Word, position, end - position);
            return true;
        }

        token = new(SqlTokenKind.Symbol, position, 1);
        return true;
    }

    private static bool TryReadBlockComment(string text, int start, out SqlToken token, out string reason)
    {
        token = new(SqlTokenKind.Comment, start, 2);
        if (start + 2 < text.Length && text[start + 2] == '!')
        {
            reason = "a leading /*! … */ comment is executed by MySQL, so it is not skipped.";
            return false;
        }

        var end = text.IndexOf("*/", start + 2, StringComparison.Ordinal);
        if (end < 0)
        {
            reason = "a leading /* comment is never closed.";
            return false;
        }
        if (text.IndexOf("/*", start + 2, end - (start + 2), StringComparison.Ordinal) >= 0)
        {
            reason = "a leading comment contains another /*; engines disagree on where it ends.";
            return false;
        }

        token = new(SqlTokenKind.Comment, start, end + 2 - start);
        reason = "";
        return true;
    }

    private static bool TryReadQuoted(string text, int start, out SqlToken token, out string reason)
    {
        var open = text[start];
        token = new(SqlTokenKind.Quoted, start, 1);
        if (open == '\'' && start > 0 && text[start - 1] is 'q' or 'Q')
        {
            reason = "an Oracle q'…' literal ends at a delimiter of its own.";
            return false;
        }

        var close = open == '[' ? ']' : open;
        var end = start + 1;
        while (true)
        {
            if (end >= text.Length)
            {
                reason = "a quoted span is never closed.";
                return false;
            }
            if (text[end] == '\\')
            {
                reason = "a backslash inside a quoted span escapes in MySQL and PostgreSQL's E'…' only.";
                return false;
            }
            if (text[end] == close)
            {
                if (end + 1 < text.Length && text[end + 1] == close) { end += 2; continue; }
                break;
            }
            end++;
        }

        token = new(SqlTokenKind.Quoted, start, end + 1 - start);
        reason = "";
        return true;
    }
}
