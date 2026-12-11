using DtPipe.Adapters.Azure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.Delta;

public sealed class DeltaReaderDescriptor : IProviderDescriptor<IStreamReader>
{
    public string ComponentName => DeltaWriterDescriptor.Name;
    public string Category => "Reader Options";
    public Type OptionsType => typeof(DeltaReaderOptions);
    public bool SupportsStdio => false;
    public bool RequiresQuery => false;
    public bool YieldsColumnarOutput => true;

    /// <summary>
    /// A local directory that holds a <c>_delta_log</c> directory is a Delta table, whatever its name; any other
    /// location reaches this reader through its prefix only. A location with a scheme is never claimed: an object
    /// store's provider owns it.
    /// </summary>
    public bool CanHandle(string connectionString) => DeltaStores.IsLocalTable(connectionString);

    /// <summary>The Azure connection options stand beside the reader's when the location is an Azure one.</summary>
    public IReadOnlyList<Type> AllOptionTypes { get; } = [typeof(DeltaReaderOptions), typeof(AzureReaderOptions)];

    /// <summary>The connection may still carry the <c>delta:</c> prefix, which the router strips only at creation.</summary>
    public IReadOnlyList<Type> OptionTypesFor(string? connectionString)
    {
        var selection = ComponentSelector.Select(connectionString, ComponentName);
        var location = selection.Matched ? selection.Cleaned : connectionString;
        return AzureBlobUri.TryParse(location ?? string.Empty, out _) ? AllOptionTypes : [OptionsType];
    }

    /// <summary>An Azure location's credentials may also stand in the YAML's <c>azure:</c> or <c>azure-reader:</c> block.</summary>
    public IReadOnlyList<Type> BorrowedOptionTypesFor(string? connectionString) => OptionTypesFor(connectionString).Skip(1).ToList();

    public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
        => Create(connectionString, options, new OptionsRegistry(), serviceProvider);

    public IStreamReader Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
        => new DeltaStreamReader(
            DeltaStores.Open(connectionString, "reads from", "delta:./lake/sales", registry.Get<AzureReaderOptions>(), serviceProvider),
            ((DeltaReaderOptions)options).Version,
            serviceProvider?.GetService<ILogger<DeltaStreamReader>>());
}
