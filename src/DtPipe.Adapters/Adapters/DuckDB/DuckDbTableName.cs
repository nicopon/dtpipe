using System.Text.RegularExpressions;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// The parts of a table's name as DuckDB splits it: <c>table</c>, <c>x.table</c> or <c>catalog.schema.table</c>, where a part
/// that holds a dot is between double quotes. What <c>x</c> is, a catalog or a schema, and which table a name reaches, is
/// DuckDB's to say: nothing here guesses it.
/// </summary>
internal sealed partial class DuckDbTableName
{
    [GeneratedRegex("""^(?:"(?<part>[^"]+)"|(?<part>[^".]+))(?:\.(?:"(?<part>[^"]+)"|(?<part>[^".]+))){0,2}$""")]
    private static partial Regex Grammar();

    private readonly string[] _parts;

    private DuckDbTableName(string[] parts) => _parts = parts;

    /// <summary>The table's own name, bare.</summary>
    public string Table => _parts[^1];

    /// <summary>The parts before the table's name, bare: none, a catalog or a schema, or both in that order.</summary>
    public IReadOnlyList<string> Qualifiers => _parts[..^1];

    /// <summary>The name for a statement: every part quoted.</summary>
    public string Quoted => string.Join(".", _parts.Select(part => $"\"{part}\""));

    /// <exception cref="InvalidOperationException">The text is no name of one to three parts.</exception>
    public static DuckDbTableName Parse(string text)
    {
        // An absent name is refused where a table is asked for, not here.
        if (string.IsNullOrEmpty(text)) return new([text ?? string.Empty]);

        var match = Grammar().Match(text);
        if (!match.Success)
            throw new InvalidOperationException(
                $"--table '{text}' is no table name: DuckDB reads up to catalog.schema.table, and a part that holds a dot goes in " +
                "double quotes, as in main.\"a.b\".");
        return new([.. match.Groups["part"].Captures.Select(c => c.Value)]);
    }
}
