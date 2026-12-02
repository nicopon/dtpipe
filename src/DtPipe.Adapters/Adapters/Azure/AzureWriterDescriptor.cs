using System;
using System.Collections.Generic;
using Azure.Storage.Blobs.Specialized;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.ObjectStorage;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Expressions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;

namespace DtPipe.Adapters.Azure;

public class AzureWriterDescriptor : IProviderDescriptor<IDataWriter>
{
    public string ComponentName => ObjectStorageMetadata.AzureComponentName;
    public string Category => "Writer Options";
    public Type OptionsType => typeof(AzureWriterOptions);
    public bool CanHandle(string connectionString) => ObjectStorageMetadata.CanHandleAzure(connectionString);
    public bool SupportsStdio => false;
    public bool RequiresQuery => false;

    public IReadOnlyList<Type> AllOptionTypes { get; } = [typeof(AzureWriterOptions), .. ObjectFormats.AllWriterOptionTypes];

    public IReadOnlyList<Type> OptionTypesFor(string? connectionString)
        => ObjectStorageDescriptors.WriterOptionTypes(
            OptionsType, AzureBlobUri.TryParse(connectionString ?? string.Empty, out var uri) ? uri?.Extension : null);

    public IDataWriter Create(string connectionString, object options, IServiceProvider serviceProvider)
        => throw new NotSupportedException(
            "The Azure provider composes the options of its file format: create it with the run's OptionsRegistry.");

    public IDataWriter Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
    {
        var opt = (AzureWriterOptions)options;
        var uri = AzureBlobUri.Parse(connectionString);
        var format = ObjectFormats.Get(uri.Extension, uri.DisplayUri);

        var resolved = AzureBlobClientFactory.Resolve(
            opt, uri.ResolveServiceEndpoint(), serviceProvider.GetService<IStringContentResolver>());
        var blobClient = resolved.ServiceClient
            .GetBlobContainerClient(uri.Container)
            .GetBlockBlobClient(uri.Key);
        var output = new ObjectWriterOutput(() => new BlockBlobWriteStream(blobClient, uri.DisplayUri, resolved.Redact));

        return format.OpenWriter(output, uri.Key, registry);
    }
}
