namespace DtPipe.Adapters.Csv;

/// <summary>
/// The separator rule shared by every CSV location, local or in object storage: a location ending
/// in <c>.tsv</c> is tab-separated unless the options already name another separator.
/// </summary>
internal static class CsvSeparator
{
    private const string Default = ",";
    private const string Tab = "\t";

    public static CsvReaderOptions Apply(string location, CsvReaderOptions options)
        => IsTabDefault(location, options.Separator) ? options.WithSeparator(Tab) : options;

    public static CsvWriterOptions Apply(string location, CsvWriterOptions options)
        => IsTabDefault(location, options.Separator) ? options with { Separator = Tab } : options;

    private static bool IsTabDefault(string location, string separator)
        => separator == Default && location.EndsWith(".tsv", StringComparison.OrdinalIgnoreCase);
}
