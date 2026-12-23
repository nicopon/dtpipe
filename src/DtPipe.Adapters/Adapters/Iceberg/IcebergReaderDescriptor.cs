using DtPipe.Adapters.Azure;
using DtPipe.Adapters.S3;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.Iceberg;

public sealed class IcebergReaderDescriptor : IProviderDescriptor<IStreamReader>
{
    public string ComponentName => IcebergWriterDescriptor.Name;
    public string Category => "Reader Options";
    public Type OptionsType => typeof(IcebergReaderOptions);
    public bool SupportsStdio => false;
    public bool RequiresQuery => false;

    /// <summary>A table is a name in a catalog, which no connection string but one with the prefix tells from another.</summary>
    public bool CanHandle(string connectionString) => false;

    /// <summary>
    /// The S3 and Azure connection options always stand beside the reader's: only the catalog knows where a table is stored.
    /// S3's come first, so that a key both carry, as an <c>endpoint</c>, is S3's in an <c>iceberg</c> block.
    /// </summary>
    public IReadOnlyList<Type> AllOptionTypes { get; } = [typeof(IcebergReaderOptions), typeof(S3ReaderOptions), typeof(AzureReaderOptions)];

    public IReadOnlyList<Type> OptionTypesFor(string? connectionString) => AllOptionTypes;

    /// <summary>The store's credentials may also stand in the YAML's <c>s3:</c>, <c>azure:</c>, <c>s3-reader:</c> or <c>azure-reader:</c> block.</summary>
    public IReadOnlyList<Type> BorrowedOptionTypesFor(string? connectionString) => [typeof(S3ReaderOptions), typeof(AzureReaderOptions)];

    public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
        => Create(connectionString, options, new OptionsRegistry(), serviceProvider);

    public IStreamReader Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
        => new IcebergStreamReader(
            IcebergTables.Of(connectionString, (IcebergReaderOptions)options, registry.Get<S3ReaderOptions>(), registry.Get<AzureReaderOptions>(), serviceProvider),
            ((IcebergReaderOptions)options).Snapshot,
            serviceProvider?.GetService<ILogger<IcebergStreamReader>>());
}
