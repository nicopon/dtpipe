using System.ComponentModel;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// The catalog a table is found in, shared by the Iceberg reader and writer: a REST catalog and its credentials, or a
/// local directory. The credentials of the object store that holds the table's files are the <c>s3</c> or <c>azure</c>
/// provider's.
/// </summary>
public abstract class IcebergCatalogOptions
{
    [ComponentOption("--iceberg-catalog", Description = "The catalog that holds the table: the http(s) URI of an Iceberg REST catalog, or a local directory whose tables stand at <namespace>/<table>. Required")]
    public string? Catalog { get; set; }

    [ComponentOption("--iceberg-warehouse", Description = "The warehouse the REST catalog opens, by the name or the location the server knows it under. Omit it when the server serves one")]
    public string? Warehouse { get; set; }

    [ComponentOption("--iceberg-credential", Description = "OAuth2 client credentials of the REST catalog, '<client-id>:<client-secret>'. Use ${{keyring://alias}} rather than a literal")]
    public string? Credential { get; set; }

    [ComponentOption("--iceberg-token", Description = "Bearer token of the REST catalog, instead of --iceberg-credential. Use ${{keyring://alias}} rather than a literal")]
    public string? Token { get; set; }

    [ComponentOption("--iceberg-oauth-uri", Description = "Where --iceberg-credential is exchanged for a token, when the REST catalog does not issue it itself")]
    public string? OAuthUri { get; set; }

    [ComponentOption("--iceberg-oauth-scope", Description = "The scope --iceberg-credential asks for, 'catalog' when omitted")]
    public string? OAuthScope { get; set; }
}

[Description("Reads an Apache Iceberg table from a REST catalog or from a local directory: its current snapshot, or the one --iceberg-snapshot names.")]
[ComponentHelp(
    usageNotes: "Address: 'iceberg:<namespace>.<table>', the last part being the table; a namespace of several levels is written with dots. --iceberg-catalog says which catalog: an http(s) URI for a REST catalog, or a local directory whose tables stand at <namespace>/<table> (the layout of a Hadoop catalog). " +
                "The files of a table of a REST catalog are read from S3 or a compatible store (s3://), with the --s3-* options of the 's3' provider, or Azure Data Lake Storage (abfss://), with the --azure-* options of the 'azure' one (YAML 'provider-options' -> 's3', 'azure', 's3-reader' or 'azure-reader', or inside 'iceberg-reader', which wins a key both carry); a table whose location is another store is refused. Without --s3-access-key, the temporary keys the catalog hands out for S3 are used, and renewed for as long as the run lasts; when it hands out none, the AWS credential chain is. Without --azure-* credentials, the default Azure credential chain signs for the account the location names, and the keys the catalog hands out for Azure are not used. " +
                "The table's schema decides each column's type, never a file's: a column renamed, reordered or added since a file was written reads as the schema says. Rows that a delete file or a deletion vector deletes are not read. " +
                "A 'timestamptz' is an instant in UTC, a 'timestamp' a wall clock with no zone, an 'int' is 32 bits and a 'long' 64. " +
                "--iceberg-snapshot (YAML 'snapshot') reads the table as that snapshot left it, under the schema it was written with; a snapshot the table does not have is refused. " +
                "A column of type variant, geometry, geography or unknown is refused, naming it, before a row is read, --dry-run included. " +
                "Reading writes nothing, in the catalog or in the store.",
    examples: new[] {
        "main:\n  input: \"iceberg:sales.orders\"\n  provider-options:\n    iceberg:\n      catalog: \"lake/warehouse\"\n  output: \"<adapter-prefix>:<target>\"",
        "main:\n  input: \"iceberg:sales.orders\"\n  provider-options:\n    iceberg:\n      catalog: \"https://catalog.example.com/iceberg\"\n      warehouse: \"lakehouse\"\n      credential: \"${{keyring://iceberg-client}}\"\n    s3:\n      region: \"eu-west-1\"\n  output: \"<adapter-prefix>:<target>\""
    })]
public sealed class IcebergReaderOptions : IcebergCatalogOptions, IProviderOptions
{
    public static string Prefix => IcebergWriterDescriptor.Name;
    public static string DisplayName => "Iceberg Reader";

    [ComponentOption("--iceberg-snapshot", Description = "Read the table as this snapshot id left it, instead of its current one. A snapshot the table does not have is refused")]
    public long? Snapshot { get; set; }
}

[Description("Writes an Apache Iceberg table through a REST catalog or in a local directory: Parquet data files, then one commit per run.")]
[ComponentHelp(
    usageNotes: "Address: 'iceberg:<namespace>.<table>', the last part being the table; a namespace of several levels is written with dots. --iceberg-catalog says which catalog: an http(s) URI for a REST catalog, or a local directory whose tables stand at <namespace>/<table> (the layout of a Hadoop catalog). " +
                "The files of a table of a REST catalog are written to S3 or a compatible store (s3://), with the --s3-* options of the 's3' provider, or Azure Data Lake Storage (abfss://), with the --azure-* options of the 'azure' one (YAML 'provider-options' -> 's3', 'azure', 's3-writer' or 'azure-writer', or inside 'iceberg-writer', which wins a key both carry); a table whose location is another store is refused. Without --s3-access-key, the temporary keys the catalog hands out for S3 are used, and renewed for as long as the run lasts; when it hands out none, the AWS credential chain is. Without --azure-* credentials, the default Azure credential chain signs for the account the location names, and the keys the catalog hands out for Azure are not used. Writing to Azure is not validated: it is tested on an emulator only. " +
                "A run commits at most one snapshot, at its end: a failed or cancelled run commits none, and a reader never sees its files. " +
                "A missing namespace and a missing table are created from the source's columns, unpartitioned and every column optional, when the first row arrives, or at the end of a run with none; a run that fails after that leaves the table, empty. An Upsert or an Ignore with no row creates nothing. " +
                "Every strategy but Recreate, on an existing table, needs the table's columns, every one, under the same names and types, in any order: there is no schema evolution, and a column that differs is refused, named. " +
                "An existing table's partitioning, properties and format version are honored; Recreate makes the table unpartitioned and unsorted, and keeps its identity, its properties and its history. " +
                "DeleteThenInsert is a Truncate: the same snapshot, which removes every row and adds the source's. " +
                "Upsert replaces the rows of the table whose key matches a row of the source, every one of a key the table holds twice, and adds the others; Ignore adds only the rows whose key the table lacks, changes no row, and commits nothing when it has none to add. " +
                "Both need --key (YAML 'key'), the comma-separated columns of the key, and hold the source in memory, 512 MB at most: a larger source, a null in a key column and a key the source gives twice stop the run, which commits nothing. " +
                "Two runs that commit to one table at once: an Append tries again on the other's snapshot; any other strategy fails, and is run again. " +
                "When the answer to a commit is lost, the run fails and says so: look at the table's snapshots before running it again, since the commit may have been made. " +
                "Integers of 8 and 16 bits, signed or not, are stored as 'int' and an unsigned one of 32 bits as 'long'; a timestamp without a time zone is a 'timestamp', one with a zone a 'timestamptz'. " +
                "Spark reads the text and binary columns of these files only without vectorized reads: a table a run creates has the property 'read.parquet.vectorization.enabled' set to 'false', and a run into another table that lacks it warns. Spark reads no table that has a time column. " +
                "Refused: unsigned integers of 64 bits, timestamps in nanoseconds, decimals of more than 38 digits, durations, lists of a fixed size, extension types other than a UUID. " +
                "The refusals of the table, of its columns and of the key's columns come before anything is written, and --dry-run gives them in the same words. " +
                "Hooks (--pre-exec and the others) are not supported. In YAML, use 'provider-options' -> 'iceberg' to set 'catalog', 'strategy' and 'key'.",
    examples: new[] {
        "main:\n  input: \"<adapter-prefix>:<source>\"\n  output: \"iceberg:sales.orders\"\n  provider-options:\n    iceberg:\n      catalog: \"lake/warehouse\"\n      strategy: \"Append\"",
        "main:\n  input: \"<adapter-prefix>:<source>\"\n  output: \"iceberg:sales.customers\"\n  provider-options:\n    iceberg:\n      catalog: \"http://127.0.0.1:8181\"\n      warehouse: \"s3://lakehouse\"\n      credential: \"${{keyring://iceberg-client}}\"\n      strategy: \"Upsert\"\n      key: \"customer_id\"\n    s3:\n      endpoint: \"http://127.0.0.1:8333\"\n      access-key: \"${{keyring://store-key}}\"\n      secret-key: \"${{keyring://store-secret}}\""
    })]
public sealed class IcebergWriterOptions : IcebergCatalogOptions, IWriterOptions, IKeyAwareOptions
{
    public static string Prefix => IcebergWriterDescriptor.Name;
    public static string DisplayName => "Iceberg Writer";

    [ComponentOption("--strategy", Aliases = new[] { "-s" }, Description = "What the run does to the table: Append (default), Truncate, DeleteThenInsert, Recreate, Upsert or Ignore")]
    public IcebergWriteStrategy? Strategy { get; set; }

    [ComponentOption("--key", Aliases = new[] { "-k" }, Description = "The columns of the key an Upsert or an Ignore matches rows by, comma-separated. Required by both")]
    public string? Key { get; set; }
}

/// <summary>What a run does to an Iceberg table. Each creates the table when it does not exist, an Upsert and an Ignore only when the run has rows.</summary>
public enum IcebergWriteStrategy
{
    [Description("Add the rows to the table. The table is created from the source's columns when it does not exist.")]
    Append,
    [Description("Remove every row of the table, keeping its schema, then add the source's: one snapshot holds both. The table is created when it does not exist.")]
    Truncate,
    [Description("The same snapshot as a Truncate: remove every row of the table, keeping its schema, then add the source's.")]
    DeleteThenInsert,
    [Description("Remove every row of the table and give it the source's columns, unpartitioned, then add the rows: one commit holds all of it. The table keeps its identity, its properties and its history.")]
    Recreate,
    [Description("Replace the rows whose --key matches a row of the source and add the others, in one snapshot. The source is held in memory.")]
    Upsert,
    [Description("Add only the rows whose --key the table lacks; a row whose key the table holds is left out, and no row of the table changes. The source is held in memory.")]
    Ignore,
}
