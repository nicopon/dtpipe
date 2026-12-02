using System;
using System.Collections.Generic;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.ObjectStorage;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Expressions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;

namespace DtPipe.Adapters.Azure;

public class AzureReaderDescriptor : IProviderDescriptor<IStreamReader>
{
    public string ComponentName => ObjectStorageMetadata.AzureComponentName;
    public string Category => "Reader Options";
    public Type OptionsType => typeof(AzureReaderOptions);
    public bool CanHandle(string connectionString) => ObjectStorageMetadata.CanHandleAzure(connectionString);
    public bool SupportsStdio => false;
    public bool RequiresQuery => false;
    public bool YieldsColumnarOutput => true;

    public IReadOnlyList<Type> AllOptionTypes { get; } = [typeof(AzureReaderOptions), .. ObjectFormats.AllReaderOptionTypes];

    public IReadOnlyList<Type> OptionTypesFor(string? connectionString)
        => ObjectStorageDescriptors.ReaderOptionTypes(
            OptionsType, AzureBlobUri.TryParse(connectionString ?? string.Empty, out var uri) ? uri?.Extension : null);

    public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
        => throw new NotSupportedException(
            "The Azure provider composes the options of its file format: create it with the run's OptionsRegistry.");

    public IStreamReader Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
    {
        var opt = (AzureReaderOptions)options;
        var uri = AzureBlobUri.Parse(connectionString);
        var format = ObjectFormats.Get(uri.Extension, uri.DisplayUri);

        var resolved = AzureBlobClientFactory.Resolve(
            opt, uri.ResolveServiceEndpoint(), serviceProvider.GetService<IStringContentResolver>());
        var containerClient = resolved.ServiceClient.GetBlobContainerClient(uri.Container);

        return ObjectStorageDescriptors.OpenReader(
            format,
            uri.Key,
            uri.HasGlob,
            blobKey => new AzureBlobReaderInput(
                containerClient.GetBlobClient(blobKey), uri.WithKey(blobKey).DisplayUri, resolved.Redact),
            ct => AzureBlobKeys.ListAsync(containerClient, uri, resolved.Redact, ct),
            registry,
            serviceProvider);
    }
}
