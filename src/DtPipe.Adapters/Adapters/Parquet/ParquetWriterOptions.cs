using System.ComponentModel;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Parquet;

[Description("Writes data to a Parquet file.")]
[ComponentHelp(
    usageNotes: "Connection string is a file path ending in '.parquet' (or the 'parquet:' prefix), or '-' for stdout when redirected. If the path is a directory or has no extension, the writer appends 'export.parquet' or a '.parquet' suffix automatically. A list, a struct and a map are written as such, a timestamp as a 64-bit integer (never INT96) in the unit of its column. A duration, a column of nulls, a 128-bit integer and two columns of one name are refused before the file exists.",
    examples: new[] {
        "main:\n  input: \"<adapter-prefix>:<source>\"\n  output: \"data.parquet\""
    })]
public record ParquetWriterOptions : IWriterOptions
{
    public static string Prefix => ParquetConstants.ProviderName;
    public static string DisplayName => "Parquet Writer";

}
