using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.ObjectStorage;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Options;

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
    {
        if (string.IsNullOrWhiteSpace(connectionString) || !AzureBlobUri.TryParse(connectionString, out var uri) || uri is null)
            return [OptionsType];

        return ObjectFormats.TryGet(uri.Extension, out var format) ? [OptionsType, format.ReaderOptionsType] : [OptionsType];
    }

    public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
        => throw new NotSupportedException(
            "The Azure provider composes the options of its file format: create it with the run's OptionsRegistry.");

    public IStreamReader Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
    {
        var opt = (AzureReaderOptions)options;
        var uri = AzureBlobUri.Parse(connectionString);
        var format = ObjectFormats.Get(uri.Extension, uri.DisplayUri);

        var resolved = AzureBlobClientFactory.Resolve(opt, uri.ResolveServiceEndpoint());
        var containerClient = resolved.ServiceClient.GetBlobContainerClient(uri.Container);

        IStreamReader OpenSingle(string blobKey)
        {
            var input = new AzureBlobReaderInput(
                containerClient.GetBlobClient(blobKey), uri.WithKey(blobKey).DisplayUri, resolved.Redact);
            return format.OpenReader(input, blobKey, registry, serviceProvider);
        }

        if (!uri.HasGlob)
        {
            return OpenSingle(uri.Key);
        }

        Task<IReadOnlyList<string>> List(CancellationToken ct)
            => AzureBlobKeys.ListAsync(containerClient, uri, resolved.Redact, ct);

        return format.IsColumnar
            ? new ConcatenatedColumnarStreamReader(List, OpenSingle)
            : new ConcatenatedStreamReader(List, OpenSingle);
    }
}
