using System;
using Amazon;
using Amazon.Runtime;
using Amazon.S3;
using DtPipe.Adapters.Common;
using DtPipe.Core.Expressions;
using DtPipe.Core.Security;

namespace DtPipe.Adapters.S3;

internal sealed record S3ClientResolution(IAmazonS3 Client, Func<string?, string> Redact);

/// <summary>
/// Resolves an <see cref="IAmazonS3"/> client and a credential-redacting formatter for S3 reads and writes.
/// An access key and its secret (with an optional session token) are used as given; without them the SDK's
/// default credential chain applies. <c>--s3-endpoint</c> points the client at an S3-compatible store.
/// </summary>
internal static class S3ClientFactory
{
    /// <summary>How long a request waits for its response, which a part upload gets once its body is sent.</summary>
    internal static readonly TimeSpan RequestTimeout = TimeSpan.FromMinutes(5);

    private static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(30);

    public static S3ClientResolution Resolve(S3ConnectionOptions options, IStringContentResolver? resolver = null)
    {
        options = ResolveReferences(options, resolver);
        var redact = SecretRedactor.For([options.SecretKey, options.SessionToken, options.AccessKey]);
        var credentials = BuildCredentials(options);

        try
        {
            return new S3ClientResolution(Create(options, credentials), redact);
        }
        catch (Exception ex) when (ex is not InvalidOperationException)
        {
            throw new InvalidOperationException($"Failed to configure the S3 client: {redact(ex.Message)}");
        }
    }

    /// <summary>A client of the store the options reach.</summary>
    /// <param name="options">The options, their references resolved.</param>
    /// <param name="credentials">What signs its requests, or null for the SDK's default chain.</param>
    internal static IAmazonS3 Create(S3ConnectionOptions options, AWSCredentials? credentials)
    {
        var config = BuildConfig(options);
        return credentials is null ? new AmazonS3Client(config) : new AmazonS3Client(credentials, config);
    }

    /// <summary>The options with every reference in a value (<c>${{NAME}}</c>, <c>${{keyring://alias}}</c>) resolved.</summary>
    internal static S3ConnectionOptions ResolveReferences(S3ConnectionOptions options, IStringContentResolver? resolver)
        => new ResolvedS3Options
        {
            Endpoint = OptionValues.Resolve(resolver, options.Endpoint),
            Region = OptionValues.Resolve(resolver, options.Region),
            AccessKey = OptionValues.Resolve(resolver, options.AccessKey),
            SecretKey = OptionValues.Resolve(resolver, options.SecretKey),
            SessionToken = OptionValues.Resolve(resolver, options.SessionToken),
            UrlStyle = OptionValues.Resolve(resolver, options.UrlStyle),
        };

    private sealed class ResolvedS3Options : S3ConnectionOptions;

    internal static AmazonS3Config BuildConfig(S3ConnectionOptions options)
    {
        var endpoint = ResolveEndpoint(options.Endpoint);
        var region = string.IsNullOrWhiteSpace(options.Region) ? null : options.Region.Trim();

        var config = new AmazonS3Config
        {
            ForcePathStyle = ForcePathStyle(options.UrlStyle, hasEndpoint: endpoint is not null),
            Timeout = RequestTimeout,
            ConnectTimeout = ConnectTimeout,
            // The SDK's default adds flexible checksums to every upload, which S3-compatible stores reject
            // and which a multipart upload must then declare part by part. The payload hash the request is
            // signed with already covers the bytes.
            RequestChecksumCalculation = RequestChecksumCalculation.WHEN_REQUIRED,
            ResponseChecksumValidation = ResponseChecksumValidation.WHEN_REQUIRED,
        };

        if (endpoint is not null)
        {
            config.ServiceURL = endpoint;
            config.AuthenticationRegion = region ?? RegionEndpoint.USEast1.SystemName;
        }
        else
        {
            // Environment and shared config only: asking the instance metadata service for a region stalls a
            // host that has none for many seconds.
            config.RegionEndpoint = region is not null
                ? RegionEndpoint.GetBySystemName(region)
                : FallbackRegionFactory.GetRegionEndpoint(includeInstanceMetadata: false) ?? RegionEndpoint.USEast1;
        }

        return config;
    }

    /// <summary>The explicit credentials, or null to leave them to the SDK's default chain.</summary>
    internal static AWSCredentials? BuildCredentials(S3ConnectionOptions options)
    {
        var hasAccess = !string.IsNullOrWhiteSpace(options.AccessKey);
        var hasSecret = !string.IsNullOrWhiteSpace(options.SecretKey);
        var hasToken = !string.IsNullOrWhiteSpace(options.SessionToken);

        if (hasAccess != hasSecret)
        {
            throw new InvalidOperationException(
                "'--s3-access-key' and '--s3-secret-key' go together: give both, or neither to use the AWS credential chain.");
        }
        if (!hasAccess)
        {
            if (hasToken)
            {
                throw new InvalidOperationException(
                    "'--s3-session-token' needs '--s3-access-key' and '--s3-secret-key'.");
            }
            return null;
        }

        return hasToken
            ? new SessionAWSCredentials(options.AccessKey, options.SecretKey, options.SessionToken)
            : new BasicAWSCredentials(options.AccessKey, options.SecretKey);
    }

    // A bare "host:port" is reached over TLS; only an explicit "http://" turns it off.
    private static string? ResolveEndpoint(string? endpoint)
    {
        if (string.IsNullOrWhiteSpace(endpoint)) return null;

        var raw = endpoint.Trim();
        var absolute = raw.Contains("://", StringComparison.Ordinal) ? raw : $"https://{raw}";
        if (!Uri.TryCreate(absolute, UriKind.Absolute, out var parsed)
            || (parsed.Scheme != Uri.UriSchemeHttps && parsed.Scheme != Uri.UriSchemeHttp)
            || parsed.UserInfo.Length > 0)
        {
            // A value holding '@' may carry credentials in a shape no pattern masks.
            var shown = raw.Contains('@') ? "***" : ConnectionStringSanitizer.Redact(raw);
            throw new InvalidOperationException(
                $"Invalid '--s3-endpoint' '{shown}': expected host[:port] or an http:// or https:// URI without credentials.");
        }
        return absolute;
    }

    private static bool ForcePathStyle(string? urlStyle, bool hasEndpoint)
    {
        // S3-compatible stores are almost always addressed by path; a virtual host fails against them in DNS.
        if (string.IsNullOrWhiteSpace(urlStyle)) return hasEndpoint;

        return urlStyle.Trim().ToLowerInvariant() switch
        {
            "path" => true,
            "vhost" => false,
            _ => throw new InvalidOperationException($"Invalid '--s3-url-style' '{urlStyle}': expected 'path' or 'vhost'."),
        };
    }
}
