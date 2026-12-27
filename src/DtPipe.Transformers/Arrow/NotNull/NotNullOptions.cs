using System.ComponentModel;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Transformers.Arrow.NotNull;

[Description("Declares columns that never hold a null, and stops the run on the first one that does.")]
[ComponentHelp(
    usageNotes: "In YAML, use the 'mappings' section where each key is a column name; the value is ignored. The column is declared 'nullable: false' in the contract and in the files the run creates, until a later step may write a null into it.",
    examples: new[] {
        "transformers:\n  - type: not-null\n    mappings:\n      id: ~\n      email: ~"
    })]
public class NotNullOptions : ITransformerOptions
{
    private IReadOnlyList<string> _columns = [];

    public static string Prefix => "not-null";
    public static string DisplayName => "Not Null Transformer";

    [ComponentOption("--not-null", Description = "Column(s) that never hold a null, comma-separated: the run stops on the first null (repeatable)")]
    public IEnumerable<string> Columns
    {
        get => _columns;
        set => _columns = [.. value.SelectMany(v => v.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))];
    }
}
