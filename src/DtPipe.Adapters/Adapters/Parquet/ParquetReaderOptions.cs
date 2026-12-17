using System.ComponentModel;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Parquet;

[Description("Reads data from a Parquet file.")]
[ComponentHelp(
    usageNotes: "Connection string is a file path ending in '.parquet' (or the 'parquet:' prefix). Parquet's footer requires a seekable stream, so — unlike the other file adapters — reading from stdin is not supported; always point to a real file. It reads struct, map and list columns, and refuses when it opens, naming the column, an interval, a union, a variant and a half-precision float. A file of flat columns is read in small batches whatever the size of its row groups; a file with a nested column is decoded one row group at a time.",
    examples: new[] {
        "main:\n  input: \"data.parquet\"\n  output: \"<adapter-prefix>:<target>\""
    })]
public record ParquetReaderOptions : IProviderOptions
{
    public static string Prefix => ParquetConstants.ProviderName;
    public static string DisplayName => "Parquet Reader";
}
