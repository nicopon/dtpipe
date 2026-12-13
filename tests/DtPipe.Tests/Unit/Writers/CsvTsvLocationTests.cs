using AwesomeAssertions;
using DtPipe.Adapters.Csv;
using DtPipe.Core.Models;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using DtPipe.Tests.Helpers;

namespace DtPipe.Tests.Unit.Writers;

/// <summary>A local '.tsv' location is tab-separated unless the options name another separator.</summary>
public class CsvTsvLocationTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"tsv_{Guid.NewGuid()}.tsv");
    private readonly IServiceProvider _services = new ServiceCollection().AddLogging().BuildServiceProvider();

    public void Dispose()
    {
        if (File.Exists(_path)) File.Delete(_path);
    }

    private static List<PipeColumnInfo> Columns() => new()
    {
        new("id", typeof(string), true),
        new("name", typeof(string), true)
    };

    [Theory]
    [InlineData("data.tsv", true)]
    [InlineData("DATA.TSV", true)]
    [InlineData("data.csv", true)]
    [InlineData("data.txt", false)]
    [InlineData("s3://bucket/data.tsv", false)]
    [InlineData("az://container/data.tsv", false)]
    public void CanHandle_ClaimsLocalTsvAndRefusesRemote(string location, bool expected)
    {
        new CsvReaderDescriptor().CanHandle(location).Should().Be(expected);
        new CsvWriterDescriptor().CanHandle(location).Should().Be(expected);
    }

    [Fact]
    public async Task LocalTsv_RoundTripsWithTabs()
    {
        var writer = new CsvWriterDescriptor().Create(_path, new CsvWriterOptions(), _services);
        await using (writer)
        {
            await writer.InitializeAsync(Columns());
            var written = new List<object?[]> { new object?[] { "1", "Alice" } };
            await ((DtPipe.Core.Abstractions.IColumnarDataWriter)writer).WriteRecordBatchAsync(
                DtPipe.Core.Infrastructure.Arrow.ArrowRowConverter.ToRecordBatch(
                    DtPipe.Core.Infrastructure.Arrow.ArrowSchemaFactory.Create(Columns()), written, written.Count));
            await writer.CompleteAsync();
        }

        (await File.ReadAllTextAsync(_path)).Replace("\r", "").TrimEnd().Should().Be("id\tname\n1\tAlice");

        var reader = new CsvReaderDescriptor().Create(_path, new CsvReaderOptions(), _services);
        await reader.OpenAsync();
        reader.Columns!.Select(c => c.Name).Should().Equal("id", "name");
        var rows = new List<object?[]>();
        await foreach (var batch in reader.ReadAsRowsAsync(100))
            for (int i = 0; i < batch.Length; i++) rows.Add(batch.Span[i]);
        rows.Should().ContainSingle().Which.Should().Equal("1", "Alice");
        await reader.DisposeAsync();
    }

    [Fact]
    public async Task ExplicitSeparator_IsKeptOnTsv()
    {
        var writer = new CsvWriterDescriptor().Create(_path, new CsvWriterOptions { Separator = ";" }, _services);
        await using (writer)
        {
            await writer.InitializeAsync(Columns());
            await writer.CompleteAsync();
        }

        (await File.ReadAllTextAsync(_path)).TrimEnd().Should().Be("id;name");
    }

    [Fact]
    public void Apply_NeverMutatesTheRegisteredOptions()
    {
        var reader = new CsvReaderOptions { HasHeader = false, Encoding = "ISO-8859-1" };
        var writer = new CsvWriterOptions { Header = false };

        var tabReader = CsvSeparator.Apply("x.TSV", reader);
        var tabWriter = CsvSeparator.Apply("x.tsv", writer);

        tabReader.Separator.Should().Be("\t");
        tabReader.HasHeader.Should().BeFalse();
        tabReader.Encoding.Should().Be("ISO-8859-1");
        tabWriter.Separator.Should().Be("\t");
        tabWriter.Header.Should().BeFalse();
        reader.Separator.Should().Be(",");
        writer.Separator.Should().Be(",");
        CsvSeparator.Apply("x.csv", reader).Should().BeSameAs(reader);
    }
}
