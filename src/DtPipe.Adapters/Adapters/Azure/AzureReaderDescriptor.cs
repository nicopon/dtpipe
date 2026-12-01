using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.ObjectStorage;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.Azure;

public class AzureReaderDescriptor : IProviderDescriptor<IStreamReader>, IComposedOptionsProvider
{
    public string ComponentName => ObjectStorageMetadata.AzureComponentName;
    public string Category => "Reader Options";
    public Type OptionsType => typeof(AzureReaderOptions);
    public bool CanHandle(string connectionString) => ObjectStorageMetadata.CanHandleAzure(connectionString);
    public bool SupportsStdio => false;
    public bool RequiresQuery => false;
    public bool YieldsColumnarOutput => true;

    public IReadOnlyList<Type> PossibleAdditionalOptionTypes =>
    [
        typeof(CsvReaderOptions),
        typeof(JsonLReaderOptions),
        typeof(ParquetReaderOptions)
    ];

    public IReadOnlyList<Type> GetAdditionalOptionTypes(string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString) || !AzureBlobUri.TryParse(connectionString, out var uri) || uri is null)
            return [];

        return uri.Extension.ToLowerInvariant() switch
        {
            ".csv" or ".tsv" => [typeof(CsvReaderOptions)],
            ".json" or ".jsonl" or ".ndjson" => [typeof(JsonLReaderOptions)],
            ".parquet" => [typeof(ParquetReaderOptions)],
            _ => []
        };
    }

    public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
        => Create(connectionString, options, new OptionsRegistry(), serviceProvider);

    public IStreamReader Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
    {
        var opt = (AzureReaderOptions)options;
        var uri = AzureBlobUri.Parse(connectionString);
        ObjectFormatMap.Resolve(uri.Extension, uri.DisplayUri);

        var resolved = AzureBlobClientFactory.Resolve(opt, uri.ResolveServiceEndpoint());
        var containerClient = resolved.ServiceClient.GetBlobContainerClient(uri.Container);

        var csvOpts = registry.Get<CsvReaderOptions>();
        if (uri.Extension.Equals(".tsv", StringComparison.OrdinalIgnoreCase) && csvOpts.Separator == ",")
        {
            csvOpts = new CsvReaderOptions
            {
                Separator = "\t",
                HasHeader = csvOpts.HasHeader,
                Encoding = csvOpts.Encoding,
                ColumnTypes = csvOpts.ColumnTypes,
                AutoColumnTypes = csvOpts.AutoColumnTypes,
                MaxSample = csvOpts.MaxSample,
                SchemaSave = csvOpts.SchemaSave,
                SchemaLoad = csvOpts.SchemaLoad,
            };
        }
        var jsonlOpts = registry.Get<JsonLReaderOptions>();

        IStreamReader OpenSingle(string blobKey)
        {
            var blobUri = uri.Host is null
                ? $"{uri.Scheme.ToLowerInvariant()}://{uri.Container}/{blobKey}"
                : $"{uri.Scheme.ToLowerInvariant()}://{uri.Container}@{uri.Host}/{blobKey}";
            var input = new AzureBlobReaderInput(containerClient.GetBlobClient(blobKey), blobUri, resolved.Redact);

            return uri.Extension.ToLowerInvariant() switch
            {
                ".parquet" => new ParquetStreamReader(input, serviceProvider.GetService<ILogger<ParquetStreamReader>>()),
                ".csv" or ".tsv" => new CsvStreamReader(input, csvOpts, serviceProvider.GetService<ILogger<CsvStreamReader>>()),
                ".json" or ".jsonl" or ".ndjson" => new JsonLStreamReader(input, jsonlOpts, serviceProvider.GetService<ILogger<JsonLStreamReader>>()),
                _ => throw new InvalidOperationException($"Unsupported object-storage extension '{uri.Extension}'.")
            };
        }

        if (!uri.HasGlob)
        {
            return OpenSingle(uri.Key);
        }

        Task<IReadOnlyList<string>> List(CancellationToken ct)
            => AzureBlobKeys.ListAsync(containerClient, uri, resolved.Redact, ct);

        return uri.Extension.Equals(".csv", StringComparison.OrdinalIgnoreCase)
            || uri.Extension.Equals(".tsv", StringComparison.OrdinalIgnoreCase)
            ? new ConcatenatedStreamReader(List, OpenSingle)
            : new ConcatenatedColumnarStreamReader(List, OpenSingle);
    }
}
