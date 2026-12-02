using System;
using System.Collections.Generic;
using System.Linq;
using DtPipe.Adapters.Common;
using DtPipe.Core.Security;

namespace DtPipe.Adapters.S3;

/// <summary>A parsed S3 object-storage location (<c>s3://</c> or <c>s3a://</c>).</summary>
internal sealed class S3ObjectUri
{
    public static readonly IReadOnlySet<string> SupportedSchemes =
        new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "s3", "s3a" };

    /// <summary>Scheme as typed by the caller.</summary>
    public required string Scheme { get; init; }

    /// <summary>Bucket name.</summary>
    public required string Bucket { get; init; }

    /// <summary>Object key or glob pattern after the bucket, without a leading slash.</summary>
    public required string Key { get; init; }

    /// <summary>Lower-case extension of the last key segment, including the leading dot (empty when absent).</summary>
    public required string Extension { get; init; }

    /// <summary>Whether <see cref="Key"/> contains <c>*</c> or <c>?</c> glob wildcards.</summary>
    public bool HasGlob => ObjectKeyGlob.HasWildcard(Key);

    /// <summary>The location as a person reads it.</summary>
    public string DisplayUri => $"{Scheme.ToLowerInvariant()}://{Bucket}/{Key}";

    /// <summary>The same location with another object key; the extension follows the new key.</summary>
    public S3ObjectUri WithKey(string key) => new()
    {
        Scheme = Scheme,
        Bucket = Bucket,
        Key = key,
        Extension = ObjectFormats.ExtensionOf(key),
    };

    public static bool TryParse(string connectionString, out S3ObjectUri? uri)
    {
        uri = null;
        if (string.IsNullOrWhiteSpace(connectionString)) return false;

        var schemeEnd = connectionString.IndexOf("://", StringComparison.Ordinal);
        if (schemeEnd <= 0) return false;

        var scheme = connectionString[..schemeEnd];
        if (!SupportedSchemes.Contains(scheme)) return false;

        var remainder = connectionString[(schemeEnd + 3)..];
        var slash = remainder.IndexOf('/');
        // A bucket on its own is not a location: there are no bytes to read or write.
        if (slash <= 0 || slash == remainder.Length - 1) return false;

        var bucket = remainder[..slash];
        if (bucket.Any(char.IsWhiteSpace)) return false;

        var key = remainder[(slash + 1)..];
        uri = new S3ObjectUri
        {
            Scheme = scheme,
            Bucket = bucket,
            Key = key,
            Extension = ObjectFormats.ExtensionOf(key),
        };
        return true;
    }

    /// <summary>
    /// The location, or a refusal. A bucket holding anything else than a bucket name does, such as
    /// <c>key:secret@name</c>, is refused here rather than claimed by no one, and never printed.
    /// </summary>
    public static S3ObjectUri Parse(string connectionString)
    {
        if (!TryParse(connectionString, out var uri) || uri is null || !uri.Bucket.All(IsBucketCharacter))
        {
            // A location holding '@' may carry credentials in a shape no pattern masks.
            var shown = connectionString.Contains('@')
                ? "The location"
                : $"'{ConnectionStringSanitizer.Redact(connectionString)}'";
            throw new InvalidOperationException(
                $"{shown} is not a valid S3 location. Expected s3://<bucket>/<key> or s3a://<bucket>/<key>, " +
                "with a bucket name of letters, digits, '.', '-' and '_'. Credentials go in --s3-access-key and " +
                "--s3-secret-key, never in the location.");
        }
        return uri;
    }

    // Legacy bucket names of us-east-1 hold capitals and underscores, so this is no stricter.
    private static bool IsBucketCharacter(char c) => char.IsAsciiLetterOrDigit(c) || c is '.' or '-' or '_';
}
