using System.ComponentModel;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Delta;

[Description("Reads a Delta Lake table from a local directory or from Azure Blob Storage: its latest version, or the one --delta-version names.")]
[ComponentHelp(
    usageNotes: "Location: 'delta:<directory>', the table's root; a directory that already holds a '_delta_log' is also recognised without the prefix. " +
                "Azure Blob Storage is addressed as 'delta:az://<container>/<directory>', 'delta:azure://…' or 'delta:abfss://<filesystem>@<host>/<directory>', always with the prefix, and takes the --azure-* credential options of the 'azure' provider (YAML 'provider-options' -> 'azure' or 'azure-reader', or inside 'delta-reader', which wins a key both carry); s3:// is not supported yet and is refused. " +
                "The reader replays the table's log, checkpoints included, and reads its active Parquet files itself, one after the other in the order they were written: rows come in no other order. " +
                "A row a deletion vector deletes is not read; under column mapping by name, a column comes out under its name in the table; a partition column takes its value in every row, null included. " +
                "The table's schema decides each column's type, never a file's: a 'timestamp' is an instant in UTC, a 'timestamp_ntz' a wall clock with no zone, and a decimal keeps its declared width. A column a file lacks (written before the column was added) reads as null. " +
                "--delta-version (YAML 'version') reads the table as that version left it; a version the table never reached, or whose log the table's retention has deleted, is refused, naming it. A version whose data files a VACUUM deleted fails at the first missing file. There is no travel by timestamp. " +
                "A table that uses a feature a reader must honor and dtpipe does not (type widening, variant columns, a catalog-managed table, column mapping by id, among others) is refused, naming the feature, before a row is read, --dry-run included. " +
                "So is a column of a type dtpipe has no column type for (a struct, a map) or a list of text or binary. Each refusal gives the way out through DuckDB's delta extension: --duck-init \"INSTALL delta; LOAD delta\" --query \"SELECT * FROM delta_scan('<directory>')\". " +
                "A partition value of a timestamp written without a time zone stops the run when its file is read: the zone of the engine that wrote it is not recorded. " +
                "Reading writes nothing under the table.",
    examples: new[] {
        "main:\n  input: \"delta:lake/sales\"\n  output: \"<adapter-prefix>:<target>\"",
        "main:\n  input: \"delta:lake/sales\"\n  provider-options:\n    delta:\n      version: 12\n  output: \"<adapter-prefix>:<target>\""
    })]
public sealed class DeltaReaderOptions : IProviderOptions
{
    public static string Prefix => DeltaWriterDescriptor.Name;
    public static string DisplayName => "Delta Reader";

    [ComponentOption("--delta-version", Description = "Read the table as this version left it, instead of its latest. A version the table does not have is refused")]
    public long? Version { get; set; }
}
