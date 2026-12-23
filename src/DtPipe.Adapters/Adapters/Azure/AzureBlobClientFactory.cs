using System;
using System.Collections.Generic;
using Azure;
using Azure.Identity;
using Azure.Storage;
using Azure.Storage.Blobs;
using DtPipe.Adapters.Common;
using DtPipe.Core.Expressions;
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
/// Resolves a <see cref="BlobServiceClient"/> and a credential-redacting formatter for Azure Blob
/// reads and writes. Precedence: connection string, SAS token, account name and key, then
/// <see cref="DefaultAzureCredential"/>, with <c>--azure-endpoint</c> applied across all
/// non-connection-string modes.
/// </summary>
internal static class AzureBlobClientFactory
{
    public static AzureBlobClientResolution Resolve(
        AzureConnectionOptions options,
        Uri? uriDerivedServiceEndpoint = null,
        IStringContentResolver? resolver = null)
    {
        options = ResolveReferences(options, resolver);
        if (uriDerivedServiceEndpoint is not null) RefuseEndpoint(options);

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

    /// <summary>Refuses <c>--azure-endpoint</c> beside an <c>abfss://</c> location, whose host is one.</summary>
    internal static void RefuseEndpoint(AzureConnectionOptions options)
    {
        if (!string.IsNullOrWhiteSpace(options.Endpoint))
        {
            throw new InvalidOperationException(
                "Cannot combine '--azure-endpoint' with an 'abfss://' URI because the host already defines the Blob service endpoint.");
        }
    }

    /// <summary>The options with every reference in a value (<c>${{NAME}}</c>, <c>${{keyring://alias}}</c>) resolved.</summary>
    internal static AzureConnectionOptions ResolveReferences(AzureConnectionOptions options, IStringContentResolver? resolver)
        => new ResolvedAzureOptions
        {
            ConnectionString = OptionValues.Resolve(resolver, options.ConnectionString),
            AccountName = OptionValues.Resolve(resolver, options.AccountName),
            AccountKey = OptionValues.Resolve(resolver, options.AccountKey),
            SasToken = OptionValues.Resolve(resolver, options.SasToken),
            Endpoint = OptionValues.Resolve(resolver, options.Endpoint),
        };

    private sealed class ResolvedAzureOptions : AzureConnectionOptions;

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
                || (parsed.Scheme != Uri.UriSchemeHttps && parsed.Scheme != Uri.UriSchemeHttp)
                || parsed.UserInfo.Length > 0)
            {
                // A value holding '@' may carry credentials in a shape no pattern masks.
                var shown = rawEndpoint.Contains('@') ? "***" : ConnectionStringSanitizer.Redact(rawEndpoint);
                throw new InvalidOperationException(
                    $"Invalid '--azure-endpoint' URI '{shown}': expected an absolute http:// or https:// URI without credentials.");
            }
            return parsed;
        }

        if (!string.IsNullOrWhiteSpace(options.AccountName))
        {
            return new Uri($"https://{options.AccountName.Trim()}.blob.core.windows.net");
        }

        throw new InvalidOperationException(
            "Azure Blob access requires '--azure-connection-string', '--azure-endpoint', or '--azure-account-name'.");
    }

    private static Func<string?, string> CreateRedactor(AzureConnectionOptions options)
        => SecretRedactor.For(Secrets(options.ConnectionString, options.AccountKey, options.SasToken));

    /// <summary>Every text a message must not show of these credentials: each whole, and the secrets inside it.</summary>
    internal static IReadOnlyList<string> Secrets(string? connectionString, string? accountKey, string? sasToken)
    {
        var sensitive = new List<string>();

        if (!string.IsNullOrWhiteSpace(connectionString))
        {
            sensitive.Add(connectionString);
            foreach (var segment in connectionString.Split(';', StringSplitOptions.RemoveEmptyEntries))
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

        if (!string.IsNullOrWhiteSpace(accountKey))
        {
            sensitive.Add(accountKey);
        }

        if (!string.IsNullOrWhiteSpace(sasToken))
        {
            sensitive.Add(sasToken);
            sensitive.Add(sasToken.TrimStart('?'));
            CollectSasSignatures(sasToken, sensitive);
        }

        return sensitive;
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
