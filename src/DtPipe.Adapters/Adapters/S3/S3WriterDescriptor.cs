using System;
using System.Collections.Generic;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.ObjectStorage;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Expressions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.S3;

public class S3WriterDescriptor : IProviderDescriptor<IDataWriter>
{
    public string ComponentName => ObjectStorageMetadata.S3ComponentName;
    public string Category => "Writer Options";
    public Type OptionsType => typeof(S3WriterOptions);
    public bool CanHandle(string connectionString) => ObjectStorageMetadata.CanHandleS3(connectionString);
    public bool SupportsStdio => false;
    public bool RequiresQuery => false;

    public IReadOnlyList<Type> AllOptionTypes { get; } = [typeof(S3WriterOptions), .. ObjectFormats.AllWriterOptionTypes];

    public IReadOnlyList<Type> OptionTypesFor(string? connectionString)
        => ObjectStorageDescriptors.WriterOptionTypes(
            OptionsType, S3ObjectUri.TryParse(connectionString ?? string.Empty, out var uri) ? uri?.Extension : null);

    public IDataWriter Create(string connectionString, object options, IServiceProvider serviceProvider)
        => throw new NotSupportedException(
            "The S3 provider composes the options of its file format: create it with the run's OptionsRegistry.");

    public IDataWriter Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
    {
        var uri = S3ObjectUri.Parse(connectionString);
        var format = ObjectFormats.Get(uri.Extension, uri.DisplayUri);

        var resolved = S3ClientFactory.Resolve((S3WriterOptions)options, serviceProvider.GetService<IStringContentResolver>());
        var logger = serviceProvider.GetService<ILogger<S3UploadStream>>();
        var output = new ObjectWriterOutput(
            () => new S3UploadStream(resolved.Client, uri.Bucket, uri.Key, uri.DisplayUri, resolved.Redact, logger));

        return format.OpenWriter(output, uri.Key, registry);
    }
}
