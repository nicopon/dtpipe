using DtPipe.Adapters.Shared.Abstractions;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// The parts of a table's name as DuckDB splits it: <c>table</c>, <c>x.table</c> or <c>catalog.schema.table</c>. What <c>x</c>
/// is, a catalog or a schema, and which table a name reaches, is DuckDB's to say: nothing here guesses it.
/// </summary>
internal sealed class DuckDbTableName
{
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

        string[] parts;
        try
        {
            parts = QualifiedTableName.Split(text, '"', '"');
        }
        catch (InvalidOperationException)
        {
            throw NoName(text);
        }

        // The function that describes a table drops a quote doubled in its name, and would describe another one.
        if (parts.Length > 3 || parts.Any(part => part.Length == 0 || part.Contains('"'))) throw NoName(text);
        return new(parts);
    }

    private static InvalidOperationException NoName(string text) => new(
        $"--table '{text}' is no table name of DuckDB, which reads up to catalog.schema.table: a part that holds a dot goes in " +
        "double quotes, as in main.\"a.b\", and none holds a double quote.");
}
