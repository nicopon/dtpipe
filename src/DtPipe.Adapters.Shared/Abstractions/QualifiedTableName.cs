using System.Text;

namespace DtPipe.Adapters.Shared.Abstractions;

/// <summary>
/// The one splitting of a <c>--table</c> into its parts. It says nothing of what a part is: a database, a schema or a catalog is
/// the engine's, and a writer that cannot place a name refuses it rather than take it for the literal name of a table.
/// </summary>
public static class QualifiedTableName
{
    /// <summary>
    /// The parts of <paramref name="text"/>, bare, split at the dots outside its quotes: the dialect's own, from
    /// <paramref name="open"/> to <paramref name="close"/>, and the double quotes of standard SQL. A quote doubled inside a
    /// quoted part stands for itself. A part between two dots may be empty (<c>database..table</c>), never the first nor the last.
    /// </summary>
    /// <exception cref="InvalidOperationException">The text is no table name.</exception>
    public static string[] Split(string text, char open, char close)
    {
        var parts = new List<string>();
        var at = 0;
        while (true)
        {
            var part = new StringBuilder();
            char? end = at >= text.Length ? null : text[at] == open ? close : text[at] == '"' ? '"' : null;
            if (end is { } quote)
            {
                for (at++; ; at++)
                {
                    if (at >= text.Length) throw NoName(text);
                    if (text[at] == quote)
                    {
                        if (at + 1 >= text.Length || text[at + 1] != quote) break;
                        at++;
                    }
                    part.Append(text[at]);
                }
                at++;
                if (part.Length == 0) throw NoName(text);
            }
            else
            {
                for (; at < text.Length && text[at] != '.'; at++)
                {
                    if (text[at] == open || text[at] == '"') throw NoName(text);
                    part.Append(text[at]);
                }
            }

            parts.Add(part.ToString());
            if (at >= text.Length) break;
            if (text[at] != '.') throw NoName(text);
            at++;
        }

        if (parts[0].Length == 0 || parts[^1].Length == 0) throw NoName(text);
        return [.. parts];
    }

    private static InvalidOperationException NoName(string text) => new(
        $"--table '{text}' is no table name: its parts are separated by dots, and a part that holds a dot or a quote goes in quotes, as in \"a.b\".");
}
