using AwesomeAssertions;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class ObjectFormatsTests : IDisposable
{
    private static readonly string[] Extensions = [".parquet", ".csv", ".tsv", ".json", ".jsonl", ".ndjson"];

    private readonly string _path = Path.Combine(Path.GetTempPath(), $"objfmt_{Guid.NewGuid()}.tsv");
    private readonly IServiceProvider _services = new ServiceCollection().AddLogging().BuildServiceProvider();

    public void Dispose()
    {
        if (File.Exists(_path)) File.Delete(_path);
    }

    [Theory]
    [InlineData(".parquet")]
    [InlineData(".csv")]
    [InlineData(".tsv")]
    [InlineData(".json")]
    [InlineData(".jsonl")]
    [InlineData(".ndjson")]
    [InlineData(".CSV")]
    public void EveryExtension_HasOpenersAndOptionTypes(string extension)
    {
        ObjectFormats.IsSupported(extension).Should().BeTrue();
        var format = ObjectFormats.Get(extension, "az://c/k" + extension);

        format.OpenReader.Should().NotBeNull();
        format.OpenWriter.Should().NotBeNull();
        format.ReaderOptionsType.Should().NotBeNull();
        format.WriterOptionsType.Should().NotBeNull();
    }

    [Fact]
    public void OptionTypes_AreTheDistinctSetsOfTheTable()
    {
        ObjectFormats.AllReaderOptionTypes.Should().BeEquivalentTo(
            new[] { typeof(ParquetReaderOptions), typeof(CsvReaderOptions), typeof(JsonLReaderOptions) });
        ObjectFormats.AllWriterOptionTypes.Should().BeEquivalentTo(
            new[] { typeof(ParquetWriterOptions), typeof(CsvWriterOptions), typeof(JsonLWriterOptions) });
    }

    [Theory]
    [InlineData(".parquet", true)]
    [InlineData(".json", true)]
    [InlineData(".jsonl", true)]
    [InlineData(".ndjson", true)]
    [InlineData(".csv", false)]
    [InlineData(".tsv", false)]
    public void ColumnarFlag_FollowsTheReaderKind(string extension, bool columnar)
        => ObjectFormats.Get(extension, "az://c/k").IsColumnar.Should().Be(columnar);

    [Theory]
    [InlineData(".avro")]
    [InlineData(".zip")]
    [InlineData("")]
    public void Get_RefusesUnknownExtensionsAndListsTheSupportedOnes(string extension)
    {
        ObjectFormats.IsSupported(extension).Should().BeFalse();
        ObjectFormats.TryGet(extension, out _).Should().BeFalse();

        var ex = Assert.Throws<InvalidOperationException>(() => ObjectFormats.Get(extension, "az://c/k" + extension));

        ex.Message.Should().Contain("az://c/k" + extension);
        foreach (var known in Extensions) ex.Message.Should().Contain(known);
    }

    [Fact]
    public async Task Tsv_OpensTabSeparatedOnBothSides()
    {
        var format = ObjectFormats.Get(".tsv", _path);
        var registry = new OptionsRegistry();

        var writer = format.OpenWriter(WriterOutput.ForLocalFile(_path), _path, registry);
        await using (writer)
        {
            var columns = new List<PipeColumnInfo> { new("id", typeof(string), true), new("name", typeof(string), true) };
            await writer.InitializeAsync(columns);
            var written = new List<object?[]> { new object?[] { "1", "Alice" } };
            await ((IColumnarDataWriter)writer).WriteRecordBatchAsync(
                DtPipe.Core.Infrastructure.Arrow.ArrowRowConverter.ToRecordBatch(
                    DtPipe.Core.Infrastructure.Arrow.ArrowSchemaFactory.Create(columns), written, written.Count));
            await writer.CompleteAsync();
        }
        (await File.ReadAllTextAsync(_path)).Replace("\r", "").TrimEnd().Should().Be("id\tname\n1\tAlice");

        var reader = format.OpenReader(ReaderInput.ForLocalFile(_path), _path, registry, _services);
        await reader.OpenAsync();
        reader.Columns!.Select(c => c.Name).Should().Equal("id", "name");
        await reader.DisposeAsync();
    }
}
