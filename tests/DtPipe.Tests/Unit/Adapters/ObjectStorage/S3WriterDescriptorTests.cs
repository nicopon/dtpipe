using System;
using System.Threading;
using System.Threading.Tasks;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.Parquet;
using DtPipe.Adapters.S3;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class S3WriterDescriptorTests
{
    // Nothing listens there: a call made before the commit would fail the test.
    private static readonly S3WriterOptions Unreachable = new()
    {
        Endpoint = "http://127.0.0.1:1",
        AccessKey = "id",
        SecretKey = "secret",
    };

    private static IServiceProvider Services() => new ServiceCollection().AddLogging().BuildServiceProvider();

    [Fact]
    public void The_Options_Are_Those_Of_The_Provider_And_The_Format()
    {
        var descriptor = new S3WriterDescriptor();

        Assert.Equal(
            [typeof(S3WriterOptions), typeof(ParquetWriterOptions)],
            descriptor.OptionTypesFor("s3://bucket/data.parquet"));
        Assert.Equal([typeof(S3WriterOptions)], descriptor.OptionTypesFor(null));
        Assert.Contains(typeof(CsvWriterOptions), descriptor.AllOptionTypes);
    }

    [Fact]
    public void Creation_Without_The_Registry_Is_Refused()
        => Assert.Throws<NotSupportedException>(
            () => new S3WriterDescriptor().Create("s3://bucket/data.parquet", Unreachable, Services()));

    [Theory]
    [InlineData("s3://bucket/data.parquet", typeof(ParquetDataWriter))]
    [InlineData("s3a://bucket/data.tsv", typeof(CsvDataWriter))]
    public async Task The_Extension_Chooses_The_Native_Writer_Which_Sends_Nothing_Before_Its_Commit(string uri, Type writerType)
    {
        var writer = new S3WriterDescriptor().Create(uri, Unreachable, new OptionsRegistry(), Services());

        Assert.IsType(writerType, writer);
        using var bounded = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await writer.InitializeAsync([new PipeColumnInfo("Name", typeof(string), true)], bounded.Token);
        await writer.DisposeAsync();
    }
}
