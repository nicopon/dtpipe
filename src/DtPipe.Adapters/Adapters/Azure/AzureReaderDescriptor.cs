using System;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.ObjectStorage;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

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

    public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
    {
        var opt = (AzureReaderOptions)options;
        var uri = AzureBlobUri.Parse(connectionString);
        ObjectFormatMap.Resolve(uri.Extension, uri.DisplayUri);

        var resolved = AzureBlobClientFactory.Resolve(opt, uri.ResolveServiceEndpoint());
        var containerClient = resolved.ServiceClient.GetBlobContainerClient(uri.Container);

        IStreamReader OpenSingle(string blobKey)
        {
            var blobUri = uri.Host is null
                ? $"{uri.Scheme.ToLowerInvariant()}://{uri.Container}/{blobKey}"
                : $"{uri.Scheme.ToLowerInvariant()}://{uri.Container}@{uri.Host}/{blobKey}";
            var input = new AzureBlobReaderInput(containerClient.GetBlobClient(blobKey), blobUri, resolved.Redact);

            return uri.Extension.ToLowerInvariant() switch
            {
                ".parquet" => new ParquetStreamReader(input, serviceProvider.GetService<ILogger<ParquetStreamReader>>()),
                ".csv" => new CsvStreamReader(input, new CsvReaderOptions(), serviceProvider.GetService<ILogger<CsvStreamReader>>()),
                ".tsv" => new CsvStreamReader(input, new CsvReaderOptions { Separator = "\t" }, serviceProvider.GetService<ILogger<CsvStreamReader>>()),
                ".json" or ".jsonl" or ".ndjson" => new JsonLStreamReader(input, new JsonLReaderOptions(), serviceProvider.GetService<ILogger<JsonLStreamReader>>()),
                _ => throw new InvalidOperationException($"Unsupported object-storage extension '{uri.Extension}'.")
            };
        }

        if (!uri.HasGlob)
        {
            return OpenSingle(uri.Key);
        }

        return uri.Extension.Equals(".csv", StringComparison.OrdinalIgnoreCase)
            || uri.Extension.Equals(".tsv", StringComparison.OrdinalIgnoreCase)
            ? new AzureBlobGlobStreamReader(containerClient, uri, OpenSingle, resolved.Redact)
            : new AzureBlobGlobColumnarStreamReader(containerClient, uri, OpenSingle, resolved.Redact);
    }
}
