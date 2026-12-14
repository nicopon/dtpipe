namespace DtPipe.Adapters.Common;

/// <summary>
/// A query read as one statement that returns rows: the text a dialect may bound, and the words at its
/// top level, outside every parenthesis, in the order they come.
/// </summary>
internal sealed class SqlStatementShape
{
    private readonly List<string> _topLevelWords;

    private SqlStatementShape(string body, List<string> topLevelWords)
    {
        Body = body;
        _topLevelWords = topLevelWords;
    }

    /// <summary>The statement without its trailing semicolon and what follows it.</summary>
    public string Body { get; }

    /// <summary><c>SELECT</c> or <c>WITH</c>, upper case.</summary>
    public string LeadingKeyword => _topLevelWords[0];

    public bool HasTopLevelOrderBy
    {
        get
        {
            for (var i = 1; i < _topLevelWords.Count; i++)
                if (_topLevelWords[i - 1] == "ORDER" && _topLevelWords[i] == "BY")
                    return true;
            return false;
        }
    }

    /// <summary>Whether any of <paramref name="words"/> (upper case) stands at the top level.</summary>
    public bool HasTopLevelWord(IReadOnlyCollection<string> words) => _topLevelWords.Any(words.Contains);

    /// <summary>
    /// The shape of <paramref name="query"/>, or null unless <see cref="SqlScanner"/> reads it whole as a
    /// single <c>SELECT</c> or <c>WITH</c> statement: parentheses balanced, at most one semicolon, and
    /// nothing after it but whitespace and comments.
    /// </summary>
    public static SqlStatementShape? Read(string query)
    {
        var words = new List<string>();
        int depth = 0, bodyEnd = 0, i = 0;
        var ended = false;
        while (i < query.Length)
        {
            if (!SqlScanner.TryRead(query, i, everyDoubleDashIsComment: false, out var token, out _))
                return null;
            i = token.End;
            if (token.Kind is SqlTokenKind.Space or SqlTokenKind.Comment) continue;
            if (ended) return null;

            if (words.Count == 0)
            {
                if (token.Kind != SqlTokenKind.Word) return null;
                var first = query.Substring(token.Start, token.Length).ToUpperInvariant();
                if (first is not ("SELECT" or "WITH")) return null;
                words.Add(first);
                bodyEnd = token.End;
                continue;
            }

            if (token.Kind == SqlTokenKind.Symbol)
            {
                var c = query[token.Start];
                if (c == ';')
                {
                    if (depth != 0) return null;
                    ended = true;
                    continue;
                }
                if (c == '(') depth++;
                else if (c == ')' && --depth < 0) return null;
            }
            else if (token.Kind == SqlTokenKind.Word && depth == 0)
            {
                words.Add(query.Substring(token.Start, token.Length).ToUpperInvariant());
            }
            bodyEnd = token.End;
        }

        if (words.Count == 0 || depth != 0) return null;
        return new SqlStatementShape(query[..bodyEnd].TrimStart(), words);
    }
}
