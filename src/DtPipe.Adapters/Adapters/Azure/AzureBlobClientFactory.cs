using System;
using System.Collections.Generic;
using System.Linq;
using Azure;
using Azure.Identity;
using Azure.Storage;
using Azure.Storage.Blobs;
using DtPipe.Core.Security;

namespace DtPipe.Adapters.Azure;

internal enum AzureAuthMode
{
    ConnectionString,
    Sas,
    SharedKey,
    DefaultCredential
}

internal sealed record AzureBlobClientResolution(
    BlobServiceClient ServiceClient,
    AzureAuthMode AuthMode,
    Func<string?, string> Redact);

/// <summary>
/// Resolves a <see cref="BlobServiceClient"/> and a credential-redacting formatter for Azure Blob writes.
/// Credential order matches <see cref="Common.DuckSecretBuilder.BuildAzure"/>, with
/// <see cref="DefaultAzureCredential"/> replacing DuckDB's ambient chain and <c>--azure-endpoint</c>
/// applied across all non-connection-string modes.
/// </summary>
internal static class AzureBlobClientFactory
{
    public static Uri TranslateDfsHostToBlobServiceUri(string host)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            throw new InvalidOperationException("Cannot translate an empty abfss:// host to a Blob endpoint.");
        }

        var labels = host.Trim().Split('.');
        var dfsIndex = Array.FindIndex(labels, l => l.Equals("dfs", StringComparison.OrdinalIgnoreCase));
        if (dfsIndex < 0)
        {
            throw new InvalidOperationException(
                $"Cannot translate abfss:// host '{host}' to a Blob endpoint: the host must contain a 'dfs' label (for example '<account>.dfs.core.windows.net').");
        }

        labels[dfsIndex] = "blob";
        return new Uri($"https://{string.Join('.', labels)}");
    }

    public static AzureBlobClientResolution Resolve(
        AzureConnectionOptions options,
        Uri? uriDerivedServiceEndpoint = null)
    {
        if (uriDerivedServiceEndpoint is not null && !string.IsNullOrWhiteSpace(options.Endpoint))
        {
            throw new InvalidOperationException(
                "Cannot combine '--azure-endpoint' with an 'abfss://' URI because the host already defines the Blob service endpoint.");
        }

        var redact = CreateRedactor(options);

        try
        {
            if (!string.IsNullOrWhiteSpace(options.ConnectionString))
            {
                return new AzureBlobClientResolution(
                    new BlobServiceClient(options.ConnectionString),
                    AzureAuthMode.ConnectionString,
                    redact);
            }

            var serviceUri = ResolveServiceUri(options, uriDerivedServiceEndpoint);

            if (!string.IsNullOrWhiteSpace(options.SasToken))
            {
                return new AzureBlobClientResolution(
                    new BlobServiceClient(serviceUri, new AzureSasCredential(options.SasToken.TrimStart('?'))),
                    AzureAuthMode.Sas,
                    redact);
            }

            if (!string.IsNullOrWhiteSpace(options.AccountName) && !string.IsNullOrWhiteSpace(options.AccountKey))
            {
                return new AzureBlobClientResolution(
                    new BlobServiceClient(serviceUri, new StorageSharedKeyCredential(options.AccountName.Trim(), options.AccountKey)),
                    AzureAuthMode.SharedKey,
                    redact);
            }

            return new AzureBlobClientResolution(
                new BlobServiceClient(serviceUri, new DefaultAzureCredential()),
                AzureAuthMode.DefaultCredential,
                redact);
        }
        catch (Exception ex) when (ex is not InvalidOperationException)
        {
            throw new InvalidOperationException($"Failed to configure Azure Blob client: {redact(ex.Message)}");
        }
    }

    private static Uri ResolveServiceUri(AzureConnectionOptions options, Uri? uriDerivedServiceEndpoint)
    {
        if (uriDerivedServiceEndpoint is not null)
        {
            return uriDerivedServiceEndpoint;
        }

        if (!string.IsNullOrWhiteSpace(options.Endpoint))
        {
            var rawEndpoint = options.Endpoint.Trim();
            if (!Uri.TryCreate(rawEndpoint, UriKind.Absolute, out var parsed)
                || (parsed.Scheme != Uri.UriSchemeHttps && parsed.Scheme != Uri.UriSchemeHttp))
            {
                throw new InvalidOperationException(
                    $"Invalid '--azure-endpoint' URI '{ConnectionStringSanitizer.Redact(rawEndpoint)}': expected an absolute http:// or https:// URI.");
            }
            return parsed;
        }

        if (!string.IsNullOrWhiteSpace(options.AccountName))
        {
            return new Uri($"https://{options.AccountName.Trim()}.blob.core.windows.net");
        }

        throw new InvalidOperationException(
            "Azure Blob write requires '--azure-connection-string', '--azure-endpoint', or '--azure-account-name'.");
    }

    private static Func<string?, string> CreateRedactor(AzureConnectionOptions options)
    {
        var sensitive = new List<string>();

        if (!string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            sensitive.Add(options.ConnectionString);
            foreach (var segment in options.ConnectionString.Split(';', StringSplitOptions.RemoveEmptyEntries))
            {
                var eq = segment.IndexOf('=');
                if (eq <= 0 || eq == segment.Length - 1) continue;
                var key = segment[..eq].Trim();
                var val = segment[(eq + 1)..];
                if (key.Equals("AccountKey", StringComparison.OrdinalIgnoreCase)
                    || key.Equals("SharedAccessSignature", StringComparison.OrdinalIgnoreCase))
                {
                    sensitive.Add(val);
                    CollectSasSignatures(val, sensitive);
                }
            }
        }

        if (!string.IsNullOrWhiteSpace(options.AccountKey))
        {
            sensitive.Add(options.AccountKey);
        }

        if (!string.IsNullOrWhiteSpace(options.SasToken))
        {
            sensitive.Add(options.SasToken);
            sensitive.Add(options.SasToken.TrimStart('?'));
            CollectSasSignatures(options.SasToken, sensitive);
        }

        var ordered = sensitive
            .Where(v => !string.IsNullOrWhiteSpace(v))
            .Distinct(StringComparer.Ordinal)
            .OrderByDescending(v => v.Length)
            .ToArray();

        return text =>
        {
            if (string.IsNullOrEmpty(text)) return string.Empty;
            var sanitized = ConnectionStringSanitizer.Sanitize(text);
            foreach (var value in ordered)
            {
                sanitized = sanitized.Replace(value, "***", StringComparison.Ordinal);
            }
            return sanitized;
        };
    }

    private static void CollectSasSignatures(string sas, List<string> target)
    {
        var trimmed = sas.TrimStart('?');
        foreach (var part in trimmed.Split('&', StringSplitOptions.RemoveEmptyEntries))
        {
            var eq = part.IndexOf('=');
            if (eq <= 0 || eq == part.Length - 1) continue;
            var key = part[..eq];
            if (!key.Equals("sig", StringComparison.OrdinalIgnoreCase)) continue;
            var rawSig = part[(eq + 1)..];
            target.Add(rawSig);
            var unescaped = Uri.UnescapeDataString(rawSig);
            if (!string.Equals(unescaped, rawSig, StringComparison.Ordinal))
            {
                target.Add(unescaped);
            }
        }
    }
}
