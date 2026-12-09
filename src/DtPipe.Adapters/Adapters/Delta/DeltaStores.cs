using DeltaLake;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Common;
using DtPipe.Core.Expressions;
using Microsoft.Extensions.DependencyInjection;

namespace DtPipe.Adapters.Delta;

/// <summary>Where a Delta table is: the location a reader or a writer is given, and the store that serves it.</summary>
internal static class DeltaStores
{
    /// <summary>
    /// True for a local directory that holds a <c>_delta_log</c> directory. A location with a scheme is never claimed.
    /// No file reader can read a directory, so the claim takes nothing from another provider.
    /// </summary>
    public static bool IsLocalTable(string location)
    {
        if (string.IsNullOrWhiteSpace(location) || ConnectionUri.HasRemoteScheme(location)) return false;
        try
        {
            return Directory.Exists(Path.Combine(location, "_delta_log"));
        }
        catch (Exception ex) when (ex is ArgumentException or IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }

    /// <param name="location">The table's directory or Azure location, the <c>delta:</c> prefix already stripped.</param>
    /// <param name="verb">What the caller does to the table, for a message: "reads from", "writes to".</param>
    /// <param name="example">A location of the caller's syntax, for a message.</param>
    /// <param name="azure">The credential options an Azure location resolves.</param>
    /// <param name="serviceProvider">Resolves the option references of the credentials.</param>
    /// <exception cref="NotSupportedException">The location is neither a local directory nor an Azure one.</exception>
    public static IDeltaStore Open(
        string location, string verb, string example, AzureConnectionOptions azure, IServiceProvider? serviceProvider)
    {
        if (AzureBlobUri.TryParse(location, out _)) return OpenAzure(location, azure, serviceProvider);

        // A remote location is never printed: its user information may hold a credential.
        if (ConnectionUri.HasRemoteScheme(location))
            throw new NotSupportedException(
                $"The delta provider {verb} a local directory or Azure Blob Storage (az://, azure://, abfss://) only: a location of scheme '{location[..location.IndexOf(':')]}://' " +
                $"is not supported yet. Give the path of a local directory, as in {example}.");
        if (string.IsNullOrWhiteSpace(location) || location == "-")
            throw new NotSupportedException($"The delta provider needs the directory of the table, as in {example}.");
        return new LocalDeltaStore(location);
    }

    private static AzureDeltaStore OpenAzure(string location, AzureConnectionOptions azure, IServiceProvider? serviceProvider)
    {
        var uri = AzureBlobUri.Parse(location);
        if (uri.HasGlob)
            throw new NotSupportedException($"The location of a Delta table is a directory, never a pattern: '{uri.DisplayUri}' holds '*' or '?'.");

        var resolved = AzureBlobClientFactory.Resolve(azure, uri.ResolveServiceEndpoint(), serviceProvider?.GetService<IStringContentResolver>());
        return new AzureDeltaStore(resolved.ServiceClient.GetBlobContainerClient(uri.Container), uri.Key, uri.DisplayUri, resolved.Redact);
    }
}
