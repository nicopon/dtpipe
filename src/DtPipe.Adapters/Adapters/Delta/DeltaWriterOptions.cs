using System.ComponentModel;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Delta;

[Description("Writes a Delta Lake table in a local directory or in Azure Blob Storage: Parquet data files, then one commit per run.")]
[ComponentHelp(
    usageNotes: "Location: 'delta:<directory>', the table's root; a directory that already holds a '_delta_log' is also recognised without the prefix. " +
                "Azure Blob Storage is addressed as 'delta:az://<container>/<directory>', 'delta:azure://…' or 'delta:abfss://<filesystem>@<host>/<directory>', always with the prefix, and takes the --azure-* credential options of the 'azure' provider (YAML 'provider-options' -> 'azure'); s3:// is not supported yet and is refused. " +
                "A run creates at most one version of the table, at its end: a failed or cancelled run creates none, and a reader never sees its files. " +
                "A run with no row still creates one version, except an Append into an existing table, which creates none: the first run creates version 0 with no file, and a Truncate empties the table. " +
                "An Append or a Truncate on an existing table needs the table's columns, every one, under the same names and types: there is no schema evolution, and a column that differs is refused, named. " +
                "A timestamp without a time zone (a wall clock) needs --delta-wall-clock (YAML 'wall-clock') to create a column: 'ntz' keeps the wall clock in a timestamp_ntz column, which some readers do not read; 'utc' stores the same digits as a UTC instant, a reinterpretation. " +
                "Into an existing column it needs no option for timestamp_ntz and 'utc' for timestamp; an option the column contradicts is refused. " +
                "Refused: unsigned integers, UUIDs, times of day, timestamps in nanoseconds, decimals of more than 38 digits, durations, structs, maps, lists of anything but a number or a boolean, a null in a binary column, a partitioned table (Recreate makes it unpartitioned), " +
                "and a table that uses a feature dtpipe does not honor (column mapping, CHECK constraints, generated or identity columns, row tracking, among others), named in the message. " +
                "Every refusal but a null comes before anything is written, and --dry-run gives it in the same words. " +
                "Two runs that commit to one table at once: an Append retries on the next version when the other changed neither the schema nor the protocol; a Truncate or a Recreate fails, naming the version that won. " +
                "Hooks (--pre-exec and the others) are not supported. In YAML, use 'provider-options' -> 'delta' to set 'strategy' and 'wall-clock'. " +
                "To read a Delta table, use the 'duck' reader with DuckDB's delta extension: --duck-init \"INSTALL delta; LOAD delta\" --query \"SELECT * FROM delta_scan('<directory>')\".",
    examples: new[] {
        "main:\n  input: \"<adapter-prefix>:<source>\"\n  output: \"delta:lake/sales\"\n  provider-options:\n    delta:\n      strategy: \"Append\"\n      wall-clock: \"Ntz\""
    })]
public sealed class DeltaWriterOptions : IWriterOptions
{
    public static string Prefix => DeltaWriterDescriptor.Name;
    public static string DisplayName => "Delta Writer";

    [ComponentOption("--strategy", Aliases = new[] { "-s" }, Description = "What the run does to the table: Append (default), Truncate or Recreate")]
    public DeltaWriteStrategy? Strategy { get; set; }

    [ComponentOption("--delta-wall-clock", Description = "How a timestamp without a time zone is stored: Ntz keeps it as a wall clock (timestamp_ntz), Utc stores its digits as a UTC instant (timestamp). Required to create such a column")]
    public DeltaWallClock? WallClock { get; set; }
}

/// <summary>What a run does to a Delta table. Each creates the table when it does not exist.</summary>
public enum DeltaWriteStrategy
{
    [Description("Add the rows to the table, keeping its files. The table is created from the source's columns when it does not exist.")]
    Append,
    [Description("Remove every file of the table, keeping its schema, then add the rows: one version holds both. The table is created when it does not exist.")]
    Truncate,
    [Description("Remove every file of the table and give it the source's columns, then add the rows: one version holds all three. The table keeps its identity, its properties and its history.")]
    Recreate,
}

/// <summary>How a timestamp without a time zone (a wall clock) is stored in a Delta table.</summary>
public enum DeltaWallClock
{
    [Description("As a wall clock: a timestamp_ntz column, which needs reader version 3 and writer version 7 with the timestampNtz feature. Some readers do not read it.")]
    Ntz,
    [Description("As a UTC instant: a timestamp column holding the same digits. A reinterpretation: 09:00 is stored as 09:00 UTC, whatever zone it was read in.")]
    Utc,
}
