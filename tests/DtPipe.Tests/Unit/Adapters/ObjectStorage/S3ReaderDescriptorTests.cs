using System;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.Parquet;
using DtPipe.Adapters.S3;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class S3ReaderDescriptorTests
{
    private static readonly S3ReaderOptions Options = new() { Endpoint = "http://127.0.0.1:1", AccessKey = "id", SecretKey = "secret" };

    private static IServiceProvider Services() => new ServiceCollection().AddLogging().BuildServiceProvider();

    [Fact]
    public void The_Options_Are_Those_Of_The_Provider_And_The_Format()
    {
        var descriptor = new S3ReaderDescriptor();

        Assert.Equal([typeof(S3ReaderOptions), typeof(CsvReaderOptions)], descriptor.OptionTypesFor("s3://bucket/in/*.tsv"));
        Assert.Equal([typeof(S3ReaderOptions)], descriptor.OptionTypesFor("s3://bucket/archive.zip"));
        Assert.Contains(typeof(JsonLReaderOptions), descriptor.AllOptionTypes);
    }

    [Fact]
    public void Creation_Without_The_Registry_Is_Refused()
        => Assert.Throws<NotSupportedException>(
            () => new S3ReaderDescriptor().Create("s3://bucket/data.parquet", Options, Services()));

    [Theory]
    [InlineData("s3://bucket/data.parquet", typeof(ParquetStreamReader))]
    [InlineData("s3a://bucket/data.csv", typeof(CsvStreamReader))]
    [InlineData("s3://bucket/data.ndjson", typeof(JsonLStreamReader))]
    [InlineData("s3://bucket/dt=*/part-*.parquet", typeof(ConcatenatedColumnarStreamReader))]
    [InlineData("s3://bucket/dt=*/part-?.csv", typeof(ConcatenatedStreamReader))]
    public void The_Extension_And_The_Wildcards_Choose_The_Reader(string uri, Type readerType)
        => Assert.IsType(readerType, new S3ReaderDescriptor().Create(uri, Options, new OptionsRegistry(), Services()));

    [Fact]
    public void An_Unknown_Extension_Is_Refused_Naming_The_Supported_Ones()
    {
        var ex = Assert.Throws<InvalidOperationException>(
            () => new S3ReaderDescriptor().Create("s3://bucket/data.avro", Options, new OptionsRegistry(), Services()));

        Assert.Contains(".parquet", ex.Message);
    }
}
