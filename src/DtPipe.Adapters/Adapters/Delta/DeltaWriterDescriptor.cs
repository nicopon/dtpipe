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
    public bool CanHandle(string connectionString) => DeltaStores.IsLocalTable(connectionString);

    /// <summary>The Azure connection options stand beside the writer's when the location is an Azure one.</summary>
    public IReadOnlyList<Type> AllOptionTypes { get; } = [typeof(DeltaWriterOptions), typeof(AzureWriterOptions)];

    /// <summary>The connection may still carry the <c>delta:</c> prefix, which the router strips only at creation.</summary>
    public IReadOnlyList<Type> OptionTypesFor(string? connectionString)
    {
        var selection = ComponentSelector.Select(connectionString, Name);
        var location = selection.Matched ? selection.Cleaned : connectionString;
        return AzureBlobUri.TryParse(location ?? string.Empty, out _) ? AllOptionTypes : [OptionsType];
    }

    /// <summary>An Azure location's credentials may also stand in the YAML's <c>azure:</c> or <c>azure-writer:</c> block.</summary>
    public IReadOnlyList<Type> BorrowedOptionTypesFor(string? connectionString) => OptionTypesFor(connectionString).Skip(1).ToList();

    public IDataWriter Create(string connectionString, object options, IServiceProvider serviceProvider)
        => Create(connectionString, options, new OptionsRegistry(), serviceProvider);

    public IDataWriter Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
        => new DeltaDataWriter(
            DeltaStores.Open(connectionString, "writes to", "delta:./lake/sales", registry.Get<AzureWriterOptions>(), serviceProvider), (DeltaWriterOptions)options,
            serviceProvider?.GetService<ILogger<DeltaDataWriter>>());
}
