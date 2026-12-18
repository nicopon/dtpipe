using System.ComponentModel;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Parquet;

[Description("Writes data to a Parquet file.")]
[ComponentHelp(
    usageNotes: "Connection string is a file path ending in '.parquet' (or the 'parquet:' prefix), or '-' for stdout when redirected. If the path is a directory or has no extension, the writer appends 'export.parquet' or a '.parquet' suffix automatically. A list, a struct and a map are written as such, a timestamp as a 64-bit integer (never INT96) in the unit of its column. A duration, a column of nulls, a 128-bit integer and two columns of one name are refused before the file exists. " +
                "The pages are version 1 with plain integers and booleans by default (--parquet-pages V1Plain), which every reader takes. --parquet-pages V2 writes version 2 pages with delta-binary-packed integers and run-length booleans, files 25 to 30 % smaller on the set measured: choose it when every reader of the fleet is up to date, a dtpipe up to 1.26 refusing a boolean, a timestamp, a date, a decimal of 18 digits or fewer, an 8-bit integer or a list of a V2 file. A timestamp in nanoseconds is read at the microsecond by a dtpipe up to 1.26 under both. In YAML, use 'provider-options' -> 'parquet-writer' to set 'pages'.",
    examples: new[] {
        "main:\n  input: \"<adapter-prefix>:<source>\"\n  output: \"data.parquet\""
    })]
public record ParquetWriterOptions : IWriterOptions
{
    public static string Prefix => ParquetConstants.ProviderName;
    public static string DisplayName => "Parquet Writer";

    /// <summary>The profile a file is written in when no option names one.</summary>
    public const ParquetPageProfile DefaultPages = ParquetPageProfile.V1Plain;

    [ComponentOption("--parquet-pages", Description = "How the pages of a Parquet file are encoded: V1Plain (default), which every reader takes, or V2, smaller files that a dtpipe up to 1.26 cannot read for a boolean, a timestamp, a date, a decimal of 18 digits or fewer, an 8-bit integer or a list")]
    public ParquetPageProfile? Pages { get; init; }
}

/// <summary>The data pages and the encodings of integers and booleans in a Parquet file, which decide the readers that can read it.</summary>
public enum ParquetPageProfile
{
    [Description("Version 2 data pages, delta-binary-packed integers and run-length booleans: files 25 to 30 % smaller on the set measured, read by DuckDB, pyarrow, Spark and delta-rs; for a fleet whose readers are all up to date. A dtpipe up to 1.26 refuses a boolean, a timestamp, a date, a decimal of 18 digits or fewer, an 8-bit integer or a list written so.")]
    V2,
    [Description("Version 1 data pages, plain integers and booleans: the pages every reader takes, a dtpipe up to 1.26 included. The default; larger files.")]
    V1Plain,
}
