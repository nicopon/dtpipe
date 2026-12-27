using System.ComponentModel;
using DtPipe.Adapters.Common;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Csv;

[Description("Reads data from a CSV file.")]
[ComponentHelp(
    usageNotes: "Connection string is a file path ending in '.csv' or '.tsv' (or the 'csv:' prefix; '-'/bare 'csv' for stdin). A '.tsv' path is read tab-separated unless '--csv-separator' names another separator. In YAML, use 'provider-options' -> 'csv' to set the separator, header presence, encoding, or explicit column types. When '--auto-column-types' is set, column types are inferred from the first 100 rows ('--max-sample'); '--max-sample 0' disables inference and leaves columns as strings. '--schema-load' (the branch key 'schema-load' in YAML) reads the columns under a contract instead, each in its declared type.",
    examples: new[] {
        "main:\n  input: \"data.csv\"\n  provider-options:\n    csv:\n      separator: \";\"\n      has-header: true\n  output: \"<adapter-prefix>:<target>\""
    })]
public class CsvReaderOptions : TextSourceOptions, IOptionSet
{
    public static string Prefix => "csv";
    public static string DisplayName => "CSV Reader";

    /// <summary>Rows sampled to infer column types when '--max-sample' is not given.</summary>
    public const int DefaultMaxSample = 100;

    public CsvReaderOptions()
    {
        MaxSample = DefaultMaxSample;
    }

    [Description("CSV field separator")]
    public string Separator { get; set; } = ",";

    [Description("Whether the CSV file has a header row")]
    public bool HasHeader { get; set; } = true;

    /// <summary>A copy of these options with another separator; the instance itself is never changed.</summary>
    public CsvReaderOptions WithSeparator(string separator)
    {
        var copy = (CsvReaderOptions)MemberwiseClone();
        copy.Separator = separator;
        return copy;
    }
}
