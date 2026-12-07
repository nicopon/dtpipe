using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Expressions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.Delta;

public sealed class DeltaWriterDescriptor : IProviderDescriptor<IDataWriter>
{
    public const string Name = "delta";

    public string ComponentName => Name;
    public string Category => "Writer Options";
    public Type OptionsType => typeof(DeltaWriterOptions);
    public bool SupportsStdio => false;
    public bool RequiresQuery => false;

    /// <summary>
    /// A local directory that holds a <c>_delta_log</c> directory is a Delta table, whatever its name; any other
    /// location reaches this writer through its prefix only. A location with a scheme is never claimed: an object
    /// store's provider owns it.
    /// </summary>
    public bool CanHandle(string connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString) || ConnectionUri.HasRemoteScheme(connectionString)) return false;
        try
        {
            return Directory.Exists(Path.Combine(connectionString, "_delta_log"));
        }
        catch (Exception ex) when (ex is ArgumentException or IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }

    /// <summary>The Azure connection options stand beside the writer's when the location is an Azure one.</summary>
    public IReadOnlyList<Type> AllOptionTypes { get; } = [typeof(DeltaWriterOptions), typeof(AzureWriterOptions)];

    /// <summary>The connection may still carry the <c>delta:</c> prefix, which the router strips only at creation.</summary>
    public IReadOnlyList<Type> OptionTypesFor(string? connectionString)
    {
        var selection = ComponentSelector.Select(connectionString, Name);
        var location = selection.Matched ? selection.Cleaned : connectionString;
        return AzureBlobUri.TryParse(location ?? string.Empty, out _) ? AllOptionTypes : [OptionsType];
    }

    public IDataWriter Create(string connectionString, object options, IServiceProvider serviceProvider)
        => Create(connectionString, options, new OptionsRegistry(), serviceProvider);

    public IDataWriter Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
        => new DeltaDataWriter(OpenStore(connectionString, registry, serviceProvider), (DeltaWriterOptions)options,
            serviceProvider?.GetService<ILogger<DeltaDataWriter>>());

    /// <exception cref="NotSupportedException">The location is neither a local directory nor an Azure one.</exception>
    private static IDeltaStore OpenStore(string location, OptionsRegistry registry, IServiceProvider serviceProvider)
    {
        if (AzureBlobUri.TryParse(location, out _)) return OpenAzureStore(location, registry, serviceProvider);

        // A remote location is never printed: its user information may hold a credential.
        if (ConnectionUri.HasRemoteScheme(location))
            throw new NotSupportedException(
                $"The delta writer writes to a local directory or to Azure Blob Storage (az://, azure://, abfss://) only: a location of scheme '{location[..location.IndexOf(':')]}://' " +
                "is not supported yet. Give the path of a local directory, as in delta:./lake/sales.");
        if (string.IsNullOrWhiteSpace(location) || location == "-")
            throw new NotSupportedException("The delta writer needs the directory of the table, as in delta:./lake/sales.");
        return new LocalDeltaStore(location);
    }

    private static AzureDeltaStore OpenAzureStore(string location, OptionsRegistry registry, IServiceProvider serviceProvider)
    {
        var uri = AzureBlobUri.Parse(location);
        if (uri.HasGlob)
            throw new NotSupportedException($"The location of a Delta table is a directory, never a pattern: '{uri.DisplayUri}' holds '*' or '?'.");

        var resolved = AzureBlobClientFactory.Resolve(
            registry.Get<AzureWriterOptions>(), uri.ResolveServiceEndpoint(), serviceProvider?.GetService<IStringContentResolver>());
        return new AzureDeltaStore(resolved.ServiceClient.GetBlobContainerClient(uri.Container), uri.Key, uri.DisplayUri, resolved.Redact);
    }
}
