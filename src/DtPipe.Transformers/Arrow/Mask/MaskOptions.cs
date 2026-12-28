using System.ComponentModel;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Transformers.Arrow.Mask;

[Description("Masks sensitive columns using custom character patterns.")]
[ComponentHelp(
    usageNotes: "In YAML, use the 'mappings' section where the key is the column name and the value is the mask pattern ('#' keeps the character, other characters are replaced). An empty value covers the whole text. A pattern shorter than the text leaves the rest of it in clear. A column the input does not have stops the run, naming it.",
    examples: new[] {
        "transformers:\n  - type: mask\n    mappings:\n      phone: \"###-###-####\"\n      SSN: \"\""
    })]
public class MaskOptions : ITransformerOptions
{
    public static string Prefix => "mask";
    public static string DisplayName => "Mask Transformer";

    [ComponentOption(Description = "Mask column. Format: COLUMN:pattern (# = keep, other = replace) or simply COLUMN to cover the whole value. What is past the pattern's end stays in clear.")]
    public IEnumerable<string> Mask { get; set; } = [];

    [ComponentOption(Description = "Skip mask when source value is null")]
    public bool SkipNull { get; set; } = false;
}
