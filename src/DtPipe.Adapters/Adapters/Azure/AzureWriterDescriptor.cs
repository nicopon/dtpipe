using System;
using System.Collections.Generic;
using Azure.Storage.Blobs.Specialized;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.ObjectStorage;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Azure;

public class AzureWriterDescriptor : IProviderDescriptor<IDataWriter>, IComposedOptionsProvider
{
    public string ComponentName => ObjectStorageMetadata.AzureComponentName;
    public string Category => "Writer Options";
    public Type OptionsType => typeof(AzureWriterOptions);
    public bool CanHandle(string connectionString) => ObjectStorageMetadata.CanHandleAzure(connectionString);
    public bool SupportsStdio => false;
    public bool RequiresQuery => false;

    public IReadOnlyList<Type> PossibleAdditionalOptionTypes => ObjectFormats.AllWriterOptionTypes;

    public IReadOnlyList<Type> GetAdditionalOptionTypes(string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString) || !AzureBlobUri.TryParse(connectionString, out var uri) || uri is null)
            return [];

        return ObjectFormats.TryGet(uri.Extension, out var format) ? [format.WriterOptionsType] : [];
    }

    public IDataWriter Create(string connectionString, object options, IServiceProvider serviceProvider)
        => Create(connectionString, options, new OptionsRegistry(), serviceProvider);

    public IDataWriter Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
    {
        var opt = (AzureWriterOptions)options;
        var uri = AzureBlobUri.Parse(connectionString);
        var format = ObjectFormats.Get(uri.Extension, uri.DisplayUri);

        var resolved = AzureBlobClientFactory.Resolve(opt, uri.ResolveServiceEndpoint());
        var blobClient = resolved.ServiceClient
            .GetBlobContainerClient(uri.Container)
            .GetBlockBlobClient(uri.Key);
        var output = new AzureBlobWriterOutput(blobClient, uri.DisplayUri, resolved.Redact);

        return format.OpenWriter(output, uri.Key, registry);
    }
}
