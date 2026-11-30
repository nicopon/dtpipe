using System;
using System.Collections.Generic;
using Azure.Storage.Blobs.Specialized;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.ObjectStorage;
using DtPipe.Adapters.Parquet;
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

    public IReadOnlyList<Type> PossibleAdditionalOptionTypes =>
    [
        typeof(CsvWriterOptions),
        typeof(JsonLWriterOptions),
        typeof(ParquetWriterOptions)
    ];

    public IReadOnlyList<Type> GetAdditionalOptionTypes(string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString) || !AzureBlobUri.TryParse(connectionString, out var uri) || uri is null)
            return [];

        return uri.Extension.ToLowerInvariant() switch
        {
            ".csv" or ".tsv" => [typeof(CsvWriterOptions)],
            ".json" or ".jsonl" or ".ndjson" => [typeof(JsonLWriterOptions)],
            ".parquet" => [typeof(ParquetWriterOptions)],
            _ => []
        };
    }

    public IDataWriter Create(string connectionString, object options, IServiceProvider serviceProvider)
        => Create(connectionString, options, new OptionsRegistry(), serviceProvider);

    public IDataWriter Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
    {
        var opt = (AzureWriterOptions)options;
        var uri = AzureBlobUri.Parse(connectionString);
        ObjectFormatMap.Resolve(uri.Extension, uri.DisplayUri);

        var resolved = AzureBlobClientFactory.Resolve(opt, uri.ResolveServiceEndpoint());
        var blobClient = resolved.ServiceClient
            .GetBlobContainerClient(uri.Container)
            .GetBlockBlobClient(uri.Key);
        var output = new AzureBlobWriterOutput(blobClient, uri.DisplayUri, resolved.Redact);

        var csvOpts = registry.Get<CsvWriterOptions>();
        if (uri.Extension.Equals(".tsv", StringComparison.OrdinalIgnoreCase) && csvOpts.Separator == ",")
        {
            csvOpts = csvOpts with { Separator = "\t" };
        }
        var jsonlOpts = registry.Get<JsonLWriterOptions>();

        return uri.Extension.ToLowerInvariant() switch
        {
            ".parquet" => new ParquetDataWriter(output),
            ".csv" or ".tsv" => new CsvDataWriter(output, csvOpts),
            ".json" or ".jsonl" or ".ndjson" => new JsonLDataWriter(output, jsonlOpts),
            _ => throw new InvalidOperationException($"Unsupported object-storage extension '{uri.Extension}'.")
        };
    }
}
