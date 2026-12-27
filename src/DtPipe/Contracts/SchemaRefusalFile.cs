using System.Text.Json;

namespace DtPipe.Contracts;

/// <summary>
/// What <c>--schema-refusal</c> writes when a run is refused because a source is not the one its branch declares: the branch and each
/// column, for the program that started the run. Names and types, never a value.
/// </summary>
/// <remarks>Read by <c>FragmentContracts</c> on a pipeline node, which takes the reason from here and never from the text of the error.</remarks>
internal static class SchemaRefusalFile
{
    public static void Write(string path, string branch, IReadOnlyList<ContractChange> changes)
        => File.WriteAllText(path, JsonSerializer.Serialize(
            new { branch, differences = changes.Select(c => new { column = c.Column, detail = c.Detail }) }));
}
