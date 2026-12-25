using System.ComponentModel;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Shared.Abstractions;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.DuckDB;

[Description("Writes data to a DuckDB database file.")]
[ComponentHelp(
    usageNotes: "Connection string (minimum keys, not exhaustive): 'duck:path/to/file.duckdb'. Driver: DuckDB.NET — its option set defines the full key vocabulary. In YAML, use 'provider-options' -> 'duck' (or 'duck-writer' when the same job also reads from DuckDB) to set table, strategy, and 'init-sql' — SQL run once after connection open, before schema initialization (e.g. to load extensions or set cloud storage credentials). The YAML keys are the ones listed above, which are not always the CLI flag: the init SQL is '--duck-init' on the command line and 'init-sql' in YAML. A run is one transaction: a failed or cancelled run leaves the target as it was, the TRUNCATE, DELETE or DROP of its strategy included. A lake catalog attached through the init SQL records the run as one snapshot; such a catalog may hold no constraints, so its tables are created without a key. The table reads as DuckDB reads a name, up to catalog.schema.table: 'lake.main.sales' is in the database attached AS lake, and a part that holds a dot goes in double quotes.",
    examples: new[] {
        "main:\n  input: \"<adapter-prefix>:<source>\"\n  output: \"duck:warehouse.duckdb\"\n  provider-options:\n    duck-writer:\n      table: \"sales\"\n      strategy: \"Append\"\n      init-sql: \"LOAD azure; SET azure_storage_connection_string='${{keyring://azure-init}}';\""
    })]
public class DuckDbWriterOptions : DbWriterOptions, IProviderOptions, ITableAwareOptions, IVariantAwareOptions
{
    public static string Prefix => DuckDbConstants.ProviderName;
    public static string DisplayName => "DuckDB Writer Options";

    [ComponentOption("--table", Aliases = new[] { "-t" }, Description = "Target table name", Required = true)]
    public string Table { get; set; } = string.Empty;

    [ComponentOption("--strategy", Aliases = new[] { "-s" }, Description = "Data write strategy")]
    public DuckDbWriteStrategy? Strategy { get; set; }

    [ComponentOption("--duck-init", Description = "SQL executed after connection open (e.g. LOAD azure; SET azure_storage_connection_string='...'). Prefix with @ to load from a file.")]
    public string? InitSql { get; set; }

    /// <summary>
    /// Selector variant ("mysql" for "duck+mysql:"), set by the router. Not a CLI flag: it is
    /// routing data the adapter must not re-derive from the connection string.
    /// </summary>
    public string? Variant { get; set; }
}

public enum DuckDbWriteStrategy
{
    [Description(WriteStrategyDescriptions.Append)]
    Append,
    [Description(WriteStrategyDescriptions.Truncate)]
    Truncate,
    [Description(WriteStrategyDescriptions.DeleteThenInsert)]
    DeleteThenInsert,
    [Description(WriteStrategyDescriptions.Recreate)]
    Recreate,
    [Description(WriteStrategyDescriptions.Upsert)]
    Upsert,
    [Description(WriteStrategyDescriptions.Ignore)]
    Ignore
}
