using System.ComponentModel;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.S3;

/// <summary>
/// Credential and endpoint settings shared by the S3 reader and writer. An access key and its secret, with an
/// optional session token, are used as given; without them the AWS SDK's default credential chain applies.
/// </summary>
public abstract class S3ConnectionOptions
{
    [ComponentOption("--s3-endpoint", Description = "S3-compatible endpoint, e.g. 'http://127.0.0.1:9000' for MinIO. Omit for AWS. A host without a scheme is reached over https. Selects path-style addressing unless --s3-url-style says otherwise.")]
    public string? Endpoint { get; set; }

    [ComponentOption("--s3-region", Description = "Bucket region, e.g. 'eu-west-1'. Without it: AWS_REGION or the shared config (when --s3-endpoint is not set), else us-east-1.")]
    public string? Region { get; set; }

    [ComponentOption("--s3-access-key", Description = "Access key id, given with --s3-secret-key. Omit both to use the AWS credential chain (environment, shared config, web identity, SSO, instance profile).")]
    public string? AccessKey { get; set; }

    [ComponentOption("--s3-secret-key", Description = "Secret access key. Use ${{keyring://alias}} rather than a literal.")]
    public string? SecretKey { get; set; }

    [ComponentOption("--s3-session-token", Description = "Session token for temporary credentials.")]
    public string? SessionToken { get; set; }

    [ComponentOption("--s3-url-style", Description = "Addressing style: 'vhost' or 'path'. Defaults to 'path' when --s3-endpoint is set, else 'vhost'.")]
    public string? UrlStyle { get; set; }
}

[Description("Reads a file from S3-compatible object storage (s3://, s3a://).")]
[ComponentHelp(
    usageNotes: "Connection string is an object URI such as 's3://bucket/prefix/data.parquet' (or s3a://). Globs such as 's3://bucket/dt=*/part-*.parquet' are expanded natively in ordinal key order. The format is resolved from the extension (.parquet, .csv, .tsv, .json, .jsonl, .ndjson), decoded natively by dtpipe exactly as a local file of that extension (a CSV column is text unless --auto-column-types or --column-types says otherwise; a glob's locations must share column names and types), and accepts that format's reader options (CLI flags and YAML 'provider-options' -> 's3' / 's3-reader'). Credentials are --s3-access-key with --s3-secret-key, else the AWS credential chain. In YAML, use 'provider-options' -> 's3'.",
    examples: new[] {
        "main:\n  input: \"s3://analytics/events/2026-08-*.parquet\"\n  provider-options:\n    s3:\n      region: \"eu-west-1\"\n      access-key: \"${{keyring://aws-key}}\"\n      secret-key: \"${{keyring://aws-secret}}\"\n  output: \"<adapter-prefix>:<target>\""
    })]
public class S3ReaderOptions : S3ConnectionOptions, IProviderOptions
{
    public static string Prefix => "s3";
    public static string DisplayName => "S3 Reader";
}

[Description("Writes a file to S3-compatible object storage (s3://, s3a://).")]
[ComponentHelp(
    usageNotes: "Connection string is an object URI such as 's3://bucket/prefix/data.parquet' (or s3a://). The format is resolved from the extension (.parquet, .csv, .tsv, .json, .jsonl, .ndjson), encoded natively by dtpipe exactly as a local file of that extension, and accepts that format's writer options (CLI flags and YAML 'provider-options' -> 's3' / 's3-writer'); type refusals follow the native format writers. Writing replaces the target object at completion (no --strategy): a run that fails or is cancelled before that leaves the existing object as it was and aborts its multipart upload. One object holds at most 10,000 parts of 8 MiB (about 78 GiB). Credentials are --s3-access-key with --s3-secret-key, else the AWS credential chain.",
    examples: new[] {
        "main:\n  input: \"<adapter-prefix>:<source>\"\n  output: \"s3://warehouse/sales/2026-08.parquet\"\n  provider-options:\n    s3:\n      endpoint: \"http://127.0.0.1:9000\"\n      access-key: \"${{keyring://minio-key}}\"\n      secret-key: \"${{keyring://minio-secret}}\""
    })]
public class S3WriterOptions : S3ConnectionOptions, IProviderOptions
{
    public static string Prefix => "s3";
    public static string DisplayName => "S3 Writer";
}
