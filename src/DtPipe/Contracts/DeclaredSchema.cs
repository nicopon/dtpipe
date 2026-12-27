using System.Text.Json;
using Apache.Arrow;
using DtPipe.Cli.Pipeline;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Models;

namespace DtPipe.Contracts;

/// <summary>
/// The schema a branch declares for its source (<c>schema-load</c>), before any step, and the rule the source is held to
/// (<c>schema-load-mode</c>). One comparison for every source: the engine makes it once the source is open and before its
/// first row. A difference is refused, naming the column, never converted.
/// </summary>
public sealed class DeclaredSchema
{
    public const string Key = "schema-load";
    public const string ModeKey = "schema-load-mode";

    /// <summary>The default rule: the source may add a column, widen one or keep it from being null, as <see cref="ContractDiff"/> judges.</summary>
    public const string Compatible = "compatible";

    /// <summary>The strict rule: no difference at all, the order of the columns aside.</summary>
    public const string Same = "same";

    // A .dtschema is found by its name here, with or without its extension: a file dtpipe reads and never writes.
    private const string NamedDirectory = ".dtpipe/schemas";
    private const string NamedExtension = ".dtschema";

    private readonly string _name;
    private readonly bool _same;

    private DeclaredSchema(string name, Schema schema, bool same)
    {
        _name = name;
        Schema = schema;
        _same = same;
    }

    /// <summary>The declared columns, each in the form a source publishes its type in (<see cref="CanonicalForm"/>).</summary>
    public Schema Schema { get; }

    /// <summary>Reads the schema <paramref name="name"/> names, a contract by its path or a <c>.dtschema</c> by its name.</summary>
    /// <exception cref="FileNotFoundException">Neither exists.</exception>
    /// <exception cref="InvalidOperationException">The file is not one of the two, or <paramref name="mode"/> is no rule.</exception>
    public static DeclaredSchema Load(string name, string? mode)
    {
        if (ModeRefusal(mode) is { } refusal) throw new InvalidOperationException(refusal);
        var path = PathOf(name) ?? throw new FileNotFoundException(
            $"Schema file '{name}' could not be found, as a path nor in '{NamedDirectory}'. '--{Key}' reads a contract: "
            + $"capture the schema of a source with {CaptureCommand("<file>")}.");

        return new DeclaredSchema(name, CanonicalForm.Of(Read(path)), mode == Same);
    }

    /// <summary>The file <paramref name="name"/> names, or null when there is none.</summary>
    public static string? PathOf(string name)
    {
        var named = Path.Combine(NamedDirectory, IsNamedForm(name) ? name : name + NamedExtension);
        return File.Exists(named) ? named : File.Exists(name) ? name : null;
    }

    /// <summary>
    /// What <paramref name="job"/> declares for its source: the branch's own key, or the one a text reader's provider-options
    /// block holds.
    /// </summary>
    public static string? NameIn(JobDefinition job)
        => !string.IsNullOrEmpty(job.SchemaLoad)
            ? job.SchemaLoad
            : job.ProviderOptions?.Values.SelectMany(block => block)
                .FirstOrDefault(option => OptionBinder.SameKey(option.Key, Key)).Value?.ToString();

    /// <summary>Why <paramref name="mode"/> is no rule, or null when it is one or is left to the default.</summary>
    public static string? ModeRefusal(string? mode)
        => mode is null or Compatible or Same
            ? null
            : $"'{mode}' is not a value of {ModeKey}: '{Compatible}', the default, lets a source add or widen a column; "
              + $"'{Same}' accepts no difference.";

    /// <summary>The command that writes the schema of a source, before any step, to <paramref name="file"/>.</summary>
    public static string CaptureCommand(string file) => $"'dtpipe -i <source> -o null: --dry-run 100 --contract-save {file}'";

    /// <summary>What the rule does not accept of a source that publishes <paramref name="published"/>, column by column: none when it is accepted.</summary>
    public IReadOnlyList<ContractChange> Differences(Schema published)
        => ContractDiff.Compare(Schema, CanonicalForm.Of(published)).Where(c => _same || c.Breaking).ToList();

    /// <summary>Why a source is refused for <paramref name="changes"/>, each column named.</summary>
    /// <param name="branch">The branch that declares the schema.</param>
    /// <param name="provider">The provider that reads the source; never its connection string.</param>
    /// <param name="changes">Its <see cref="Differences"/>.</param>
    public string Refusal(string branch, string provider, IReadOnlyList<ContractChange> changes)
        => $"'{branch}' declares the schema of its source with {Key} '{_name}', and the source ({provider}) gives another "
             + $"({ModeKey} {(_same ? Same : Compatible)}): "
             + string.Join("; ", changes.Select(c => $"'{c.Column}' {c.Detail}"))
             + ". No row was read. Correct the source or the query, or, when the change is meant, capture the schema again: "
             + CaptureCommand("<file>") + ".";

    private static bool IsNamedForm(string path) => path.EndsWith(NamedExtension, StringComparison.OrdinalIgnoreCase);

    private static Schema Read(string path)
    {
        try
        {
            if (!IsNamedForm(path)) return DataContract.Read(path).ToArrowSchema();

            using var file = JsonDocument.Parse(File.ReadAllText(path));
            return file.RootElement.TryGetProperty("schema", out var schema)
                ? ArrowSchemaSerializer.Deserialize(schema.GetRawText())
                : throw new InvalidOperationException("it has no 'schema'.");
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            throw new InvalidOperationException($"Schema file '{path}' could not be read: {ex.Message}", ex);
        }
    }
}
