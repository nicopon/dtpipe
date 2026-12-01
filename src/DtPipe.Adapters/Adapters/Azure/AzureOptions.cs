using System.ComponentModel;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Azure;

/// <summary>
/// Credential settings shared by the Azure Blob reader and writer. Precedence: connection string,
/// then SAS token, then account name and key, then <c>DefaultAzureCredential</c>.
/// </summary>
public abstract class AzureConnectionOptions
{
    [ComponentOption("--azure-connection-string", Description = "Full storage connection string. Carries its own endpoints and overrides --azure-endpoint. Use ${{keyring://alias}} rather than a literal.")]
    public string? ConnectionString { get; set; }

    [ComponentOption("--azure-account-name", Description = "Storage account name.")]
    public string? AccountName { get; set; }

    [ComponentOption("--azure-account-key", Description = "Storage account key. Use ${{keyring://alias}} rather than a literal.")]
    public string? AccountKey { get; set; }

    [ComponentOption("--azure-sas", Description = "Shared access signature token, with or without the leading '?'.")]
    public string? SasToken { get; set; }

    [ComponentOption("--azure-endpoint", Description = "Blob service URI (e.g. 'http://127.0.0.1:10000/devstoreaccount1' for Azurite, a sovereign cloud, or 'https://onelake.blob.fabric.microsoft.com'). Applies in all non-connection-string modes on both read and write.")]
    public string? Endpoint { get; set; }
}

[Description("Reads a file from Azure Blob Storage (azure://, az://, abfss://).")]
[ComponentHelp(
    usageNotes: "Connection string is an object URI such as 'azure://container/prefix/data.parquet', 'az://container/prefix/data.parquet', or 'abfss://filesystem@account.dfs.core.windows.net/prefix/data.parquet' (translates the 'dfs' host label to 'blob' and cannot be combined with --azure-endpoint). Globs such as 'az://container/dt=*/part-*.parquet' are expanded natively in ordinal key order. The format is resolved from the extension (.parquet, .csv, .tsv, .json, .jsonl, .ndjson), decoded natively by dtpipe exactly as a local file of that extension (a CSV column is text unless --auto-column-types or --column-types says otherwise; a glob's locations must share column names and types), and accepts that format's reader options (CLI flags and YAML 'provider-options' -> 'azure' / 'azure-reader'). Credentials resolve in order: connection string, SAS token, account name + key, or DefaultAzureCredential (configured via AZURE_* environment variables). In YAML, use 'provider-options' -> 'azure'.",
    examples: new[] {
        "main:\n  input: \"azure://reports/daily/2026-08-26.parquet\"\n  provider-options:\n    azure:\n      connection-string: \"${{keyring://azure-conn}}\"\n  output: \"<adapter-prefix>:<target>\""
    })]
public class AzureReaderOptions : AzureConnectionOptions, IProviderOptions
{
    public static string Prefix => "azure";
    public static string DisplayName => "Azure Blob Reader";
}

[Description("Writes a file to Azure Blob Storage (azure://, az://, abfss://).")]
[ComponentHelp(
    usageNotes: "Connection string is an object URI such as 'azure://container/prefix/data.parquet', 'az://container/prefix/data.parquet', or 'abfss://filesystem@account.dfs.core.windows.net/prefix/data.parquet' (translates the 'dfs' host label to 'blob' and cannot be combined with --azure-endpoint). The format is resolved from the extension (.parquet, .csv, .tsv, .json, .jsonl, .ndjson), encoded natively by dtpipe exactly as a local file of that extension, and accepts that format's writer options (CLI flags and YAML 'provider-options' -> 'azure' / 'azure-writer'); type refusals follow the native format writers. Credentials resolve in order: connection string, SAS token, account name + key, or DefaultAzureCredential (configured via AZURE_* environment variables). Writing replaces the target blob atomically at completion (no --strategy): failed or cancelled runs leave the existing blob intact.",
    examples: new[] {
        "main:\n  input: \"<adapter-prefix>:<source>\"\n  output: \"azure://reports/daily/2026-08-26.parquet\"\n  provider-options:\n    azure:\n      connection-string: \"${{keyring://azure-conn}}\""
    })]
public class AzureWriterOptions : AzureConnectionOptions, IProviderOptions
{
    public static string Prefix => "azure";
    public static string DisplayName => "Azure Blob Writer";
}
