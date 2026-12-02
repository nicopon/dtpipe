using System;
using System.Collections.Generic;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.ObjectStorage;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Expressions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;

namespace DtPipe.Adapters.S3;

public class S3ReaderDescriptor : IProviderDescriptor<IStreamReader>
{
    public string ComponentName => ObjectStorageMetadata.S3ComponentName;
    public string Category => "Reader Options";
    public Type OptionsType => typeof(S3ReaderOptions);
    public bool CanHandle(string connectionString) => ObjectStorageMetadata.CanHandleS3(connectionString);
    public bool SupportsStdio => false;
    public bool RequiresQuery => false;
    public bool YieldsColumnarOutput => true;

    public IReadOnlyList<Type> AllOptionTypes { get; } = [typeof(S3ReaderOptions), .. ObjectFormats.AllReaderOptionTypes];

    public IReadOnlyList<Type> OptionTypesFor(string? connectionString)
        => ObjectStorageDescriptors.ReaderOptionTypes(
            OptionsType, S3ObjectUri.TryParse(connectionString ?? string.Empty, out var uri) ? uri?.Extension : null);

    public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
        => throw new NotSupportedException(
            "The S3 provider composes the options of its file format: create it with the run's OptionsRegistry.");

    public IStreamReader Create(string connectionString, object options, OptionsRegistry registry, IServiceProvider serviceProvider)
    {
        var uri = S3ObjectUri.Parse(connectionString);
        var format = ObjectFormats.Get(uri.Extension, uri.DisplayUri);
        var resolved = S3ClientFactory.Resolve((S3ReaderOptions)options, serviceProvider.GetService<IStringContentResolver>());

        return ObjectStorageDescriptors.OpenReader(
            format,
            uri.Key,
            uri.HasGlob,
            key => new RangedReaderInput(
                new S3RangedObject(resolved.Client, uri.Bucket, key), uri.WithKey(key).DisplayUri, resolved.Redact),
            ct => S3Keys.ListAsync(resolved.Client, uri, resolved.Redact, ct),
            registry,
            serviceProvider);
    }
}
