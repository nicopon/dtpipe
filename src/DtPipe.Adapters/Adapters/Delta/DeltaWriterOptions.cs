using System.ComponentModel;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Delta;

[Description("Writes a Delta Lake table in a local directory or in Azure Blob Storage: Parquet data files, then one commit per run.")]
[ComponentHelp(
    usageNotes: "Location: 'delta:<directory>', the table's root; a directory that already holds a '_delta_log' is also recognised without the prefix. " +
                "Azure Blob Storage is addressed as 'delta:az://<container>/<directory>', 'delta:azure://…' or 'delta:abfss://<filesystem>@<host>/<directory>', always with the prefix, and takes the --azure-* credential options of the 'azure' provider (YAML 'provider-options' -> 'azure' or 'azure-writer', or inside 'delta-writer', which wins a key both carry); s3:// is not supported yet and is refused. " +
                "A run creates at most one version of the table, at its end: a failed or cancelled run creates none, and a reader never sees its files. " +
                "A run with no row still creates one version, except an Append, an Upsert or an Ignore into an existing table, which creates none: the first run creates version 0 with no file, and a Truncate empties the table; an Upsert or an Ignore with no row creates no table either. " +
                "Every strategy but Recreate, on an existing table, needs the table's columns, every one, under the same names and types: there is no schema evolution, and a column that differs is refused, named. " +
                "DeleteThenInsert is a Truncate: the same version, which removes every file and adds the rows. " +
                "Upsert replaces the rows of the table whose key matches a row of the source, every one of them when the table holds a key twice, and adds the others; Ignore adds only the rows whose key the table lacks and changes no row. " +
                "Both need --key (YAML 'key'), the comma-separated columns of the key: a Delta table has no primary key to find. A key that is null in the source, a key the source gives twice, and a source whose keys take more memory than the writer holds them in (512 MB) stop the run, which commits nothing. " +
                "Both read the table's files that may hold a key of the source: a file is skipped when the bounds its statistics give a key column of numbers, dates or timestamps hold none of the source's values of it, while a key of text alone is looked for in every file. An Upsert rewrites each file that holds a replaced row without it, in the same version as the new rows. " +
                "Another writer that commits first makes an Upsert or an Ignore fail, naming the version, rather than retry. " +
                "A timestamp without a time zone (a wall clock) needs --delta-wall-clock (YAML 'wall-clock') to create a column: 'ntz' keeps the wall clock in a timestamp_ntz column, which some readers do not read; 'utc' stores the same digits as a UTC instant, a reinterpretation. " +
                "Into an existing column it needs no option for timestamp_ntz and 'utc' for timestamp; an option the column contradicts is refused. " +
                "Refused: unsigned integers, UUIDs, times of day, timestamps in nanoseconds, decimals of more than 38 digits, durations, structs, maps, lists of anything but a number, a boolean, a text or a binary, a null in a binary column, a list as a key column, a partitioned table (Recreate makes it unpartitioned), " +
                "an Upsert or an Ignore into a table whose files carry deletion vectors, an Upsert into a table with appendOnly or a change data feed, " +
                "and a table that uses a feature dtpipe does not honor (column mapping, CHECK constraints, generated or identity columns, row tracking, among others), named in the message. " +
                "The refusals of the table, of its columns and of the key's columns come before anything is written, and --dry-run gives them in the same words; a null key, a key given twice and the memory bound are found by the run alone. " +
                "Two runs that commit to one table at once: an Append retries on the next version when the other changed neither the schema nor the protocol; any other strategy fails, naming the version that won. " +
                "Hooks (--pre-exec and the others) are not supported. In YAML, use 'provider-options' -> 'delta' to set 'strategy', 'key', 'wall-clock' and 'pages'. " +
                "The data files are Parquet version 1 pages with plain integers and booleans by default, which every reader takes; --parquet-pages V2 writes version 2 pages, files 25 to 30 % smaller on the set measured, for a fleet whose readers are all up to date: a dtpipe up to 1.26 refuses a boolean, a timestamp, a date, a decimal of 18 digits or fewer, an 8-bit integer or a list of a V2 file. The checkpoints are always version 1 with plain encodings. " +
                "To read a Delta table, use the 'delta' reader: -i delta:<directory>.",
    examples: new[] {
        "main:\n  input: \"<adapter-prefix>:<source>\"\n  output: \"delta:lake/sales\"\n  provider-options:\n    delta:\n      strategy: \"Append\"\n      wall-clock: \"Ntz\"",
        "main:\n  input: \"<adapter-prefix>:<source>\"\n  output: \"delta:lake/customers\"\n  provider-options:\n    delta:\n      strategy: \"Upsert\"\n      key: \"customer_id\""
    })]
public sealed class DeltaWriterOptions : IWriterOptions, IKeyAwareOptions
{
    public static string Prefix => DeltaWriterDescriptor.Name;
    public static string DisplayName => "Delta Writer";

    [ComponentOption("--strategy", Aliases = new[] { "-s" }, Description = "What the run does to the table: Append (default), Truncate, DeleteThenInsert, Recreate, Upsert or Ignore")]
    public DeltaWriteStrategy? Strategy { get; set; }

    [ComponentOption("--key", Aliases = new[] { "-k" }, Description = "The columns of the key an Upsert or an Ignore matches rows by, comma-separated. Required by both")]
    public string? Key { get; set; }

    [ComponentOption("--delta-wall-clock", Description = "How a timestamp without a time zone is stored: Ntz keeps it as a wall clock (timestamp_ntz), Utc stores its digits as a UTC instant (timestamp). Required to create such a column")]
    public DeltaWallClock? WallClock { get; set; }

    [ComponentOption("--parquet-pages", Description = "How the pages of the data files are encoded: V1Plain (default), which every reader takes, or V2, smaller files that a dtpipe up to 1.26 cannot read for a boolean, a timestamp, a date, a decimal of 18 digits or fewer, an 8-bit integer or a list. The checkpoints are always V1Plain")]
    public ParquetPageProfile? Pages { get; set; }
}

/// <summary>What a run does to a Delta table. Each creates the table when it does not exist, an Upsert and an Ignore only when the run has rows.</summary>
public enum DeltaWriteStrategy
{
    [Description("Add the rows to the table, keeping its files. The table is created from the source's columns when it does not exist.")]
    Append,
    [Description("Remove every file of the table, keeping its schema, then add the rows: one version holds both. The table is created when it does not exist.")]
    Truncate,
    [Description("The same version as a Truncate: remove every file of the table, keeping its schema, then add the rows.")]
    DeleteThenInsert,
    [Description("Remove every file of the table and give it the source's columns, then add the rows: one version holds all three. The table keeps its identity, its properties and its history.")]
    Recreate,
    [Description("Replace the rows whose --key matches a row of the source, all of them when the table holds the key twice, and add the others: the files holding replaced rows are rewritten without them, in one version with the new rows.")]
    Upsert,
    [Description("Add only the rows whose --key the table lacks; a row whose key the table holds is left out, and no row of the table changes.")]
    Ignore,
}

/// <summary>How a timestamp without a time zone (a wall clock) is stored in a Delta table.</summary>
public enum DeltaWallClock
{
    [Description("As a wall clock: a timestamp_ntz column, which needs reader version 3 and writer version 7 with the timestampNtz feature. Some readers do not read it.")]
    Ntz,
    [Description("As a UTC instant: a timestamp column holding the same digits. A reinterpretation: 09:00 is stored as 09:00 UTC, whatever zone it was read in.")]
    Utc,
}
