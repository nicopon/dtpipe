using System;
using Azure.Storage.Blobs.Specialized;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.ObjectStorage;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Azure;

public class AzureWriterDescriptor : IProviderDescriptor<IDataWriter>
{
    public string ComponentName => ObjectStorageMetadata.AzureComponentName;
    public string Category => "Writer Options";
    public Type OptionsType => typeof(AzureWriterOptions);
    public bool CanHandle(string connectionString) => ObjectStorageMetadata.CanHandleAzureWriter(connectionString);
    public bool SupportsStdio => false;
    public bool RequiresQuery => false;

    public IDataWriter Create(string connectionString, object options, IServiceProvider serviceProvider)
    {
        var opt = (AzureWriterOptions)options;
        var uri = ObjectUri.Parse(connectionString, ObjectStorageMetadata.AzureWriterSchemes);
        ObjectFormatMap.Resolve(uri);

        Uri? uriEndpoint = uri.Host is not null
            ? AzureBlobClientFactory.TranslateDfsHostToBlobServiceUri(uri.Host)
            : null;
        var resolved = AzureBlobClientFactory.Resolve(opt, uriEndpoint);
        var blobClient = resolved.ServiceClient
            .GetBlobContainerClient(uri.Container)
            .GetBlockBlobClient(uri.Key);
        var output = new AzureBlobWriterOutput(blobClient, uri.DisplayUri, resolved.Redact);

        return uri.Extension.ToLowerInvariant() switch
        {
            ".parquet" => new ParquetDataWriter(output),
            ".csv" => new CsvDataWriter(output, new CsvWriterOptions()),
            ".tsv" => new CsvDataWriter(output, new CsvWriterOptions { Separator = "\t" }),
            ".json" or ".jsonl" or ".ndjson" => new JsonLDataWriter(output, new JsonLWriterOptions()),
            _ => throw new InvalidOperationException($"Unsupported object-storage extension '{uri.Extension}'.")
        };
    }
}
