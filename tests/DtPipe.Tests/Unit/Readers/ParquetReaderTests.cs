using DtPipe.Adapters.Parquet;
using DtPipe.Cli.Infrastructure;
using DtPipe.Core.Options;
using AwesomeAssertions;
using Parquet;
using Parquet.Data;
using Parquet.Schema;
using Xunit;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Tests.Helpers;

namespace DtPipe.Tests.Unit.Readers;

[Collection("console-serial")]
public class ParquetReaderTests : IAsyncLifetime
{
    private string _testParquetPath = null!;

    public async ValueTask InitializeAsync()
    {
        _testParquetPath = Path.Combine(Path.GetTempPath(), $"test_{Guid.NewGuid()}.parquet");

        // Create test Parquet file
        var schema = new ParquetSchema(
            new DataField<int>("Id"),
            new DataField<string>("Name"),
            new DataField<double>("Score")
        );

        var idColumn = new int[] { 1, 2, 3 };
        var nameColumn = new string[] { "Alice", "Bob", "Charlie" };
        var scoreColumn = new double[] { 95.5, 87.3, 92.0 };

        await using var stream = File.OpenWrite(_testParquetPath);
        await using var writer = await ParquetWriter.CreateAsync(schema, stream);
        using var rowGroup = writer.CreateRowGroup();
        await rowGroup.WriteAsync<int>(schema.DataFields[0], idColumn);
        await rowGroup.WriteAsync(schema.DataFields[1], (IReadOnlyCollection<string>)nameColumn);
        await rowGroup.WriteAsync<double>(schema.DataFields[2], scoreColumn);
    }

    public ValueTask DisposeAsync()
    {
        if (File.Exists(_testParquetPath)) File.Delete(_testParquetPath);
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task ParquetReader_ShouldReadSchema()
    {
        // Arrange
        var reader = new ParquetStreamReader(_testParquetPath);

        // Act
        await reader.OpenAsync();
        var columns = reader.Columns;
        await reader.DisposeAsync();

        // Assert
        columns.Should().HaveCount(3);
        columns![0].Name.Should().Be("Id");
        columns[0].ClrType.Should().Be(typeof(int));
        columns[1].Name.Should().Be("Name");
        columns[1].ClrType.Should().Be(typeof(string));
        columns[2].Name.Should().Be("Score");
        columns[2].ClrType.Should().Be(typeof(double));
    }

    [Fact]
    public async Task ParquetReader_ShouldReadData()
    {
        // Arrange
        var reader = new ParquetStreamReader(_testParquetPath);

        // Act
        await reader.OpenAsync();
        var rows = new List<object?[]>();
        await foreach (var batch in reader.ReadAsRowsAsync(100))
        {
            foreach (var row in batch.ToArray())
            {
                rows.Add(row);
            }
        }
        await reader.DisposeAsync();

        // Assert
        rows.Should().HaveCount(3);
        rows[0][0].Should().Be(1);
        rows[0][1].Should().Be("Alice");
        rows[0][2].Should().Be(95.5);
        rows[1][1].Should().Be("Bob");
        rows[2][1].Should().Be("Charlie");
    }

    [Fact]
    public async Task ParquetReader_ShouldReadRecordBatches()
    {
        // Arrange
        var reader = new ParquetStreamReader(_testParquetPath);

        // Act
        await reader.OpenAsync();
        var batches = new List<Apache.Arrow.RecordBatch>();
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            batches.Add(batch);
        }
        await reader.DisposeAsync();

        // Assert
        batches.Should().HaveCount(1); // One row group
        var firstBatch = batches[0];
        firstBatch.Length.Should().Be(3);
        firstBatch.ColumnCount.Should().Be(3);

        var idCol = firstBatch.Column(0) as Apache.Arrow.Int32Array;
        idCol!.GetValue(0).Should().Be(1);
        idCol.GetValue(1).Should().Be(2);

        var nameCol = firstBatch.Column(1) as Apache.Arrow.StringArray;
        nameCol!.GetString(0).Should().Be("Alice");
    }

    [Fact]
    public void ParquetReaderFactory_ShouldDetectParquetFiles()
    {
        var registry = new OptionsRegistry();
        var factory = new CliStreamReaderFactory(new ParquetReaderDescriptor(), registry, null!);

        factory.CanHandle("parquet:data.parquet").Should().BeTrue();
        factory.CanHandle("data.parquet").Should().BeTrue();
        factory.CanHandle("path/to/file.PARQUET").Should().BeTrue();
        factory.CanHandle("data.csv").Should().BeFalse();
        factory.CanHandle("sqlite:test.db").Should().BeFalse();
    }

    [Fact]
    public async Task A_Row_Group_Past_The_Batch_Size_Comes_In_Batches_Of_One_Schema()
    {
        var path = Path.Combine(Path.GetTempPath(), $"batches_{Guid.NewGuid():N}.parquet");
        try
        {
            ParquetFixtures.FromDuck(path, "SELECT i AS id, 'row ' || i AS name FROM range(70000) t(i)", "ROW_GROUP_SIZE 122880");

            await using var reader = new ParquetStreamReader(path);
            await reader.OpenAsync();
            var lengths = new List<int>();
            var schemas = new List<Apache.Arrow.Schema?>();
            await foreach (var batch in reader.ReadRecordBatchesAsync())
            {
                using (batch)
                {
                    lengths.Add(batch.Length);
                    schemas.Add(batch.Schema);
                }
            }

            Assert.Equal([32_768, 32_768, 4_464], lengths);
            Assert.All(schemas, schema => Assert.Same(reader.Schema, schema));
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>The fixture's second column is annotated UNKNOWN over an INT32, as a pandas column with no value is.</summary>
    [Fact]
    public async Task A_Column_Of_The_Unknown_Type_Reads_As_The_Nulls_Of_Its_Physical_Type()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "Data", "parquet", "unknown-column.parquet");
        var copy = Path.Combine(Path.GetTempPath(), $"unknown_copy_{Guid.NewGuid():N}.parquet");
        try
        {
            await using (var reader = new ParquetStreamReader(path))
            {
                await reader.OpenAsync();
                Assert.Equal(["id", "nothing"], reader.Columns!.Select(c => c.Name));
                Assert.Equal(Int32Type.Default, reader.Schema!.GetFieldByIndex(1).DataType);

                await foreach (var batch in reader.ReadRecordBatchesAsync())
                {
                    using (batch)
                    {
                        Assert.Equal(2, batch.Length);
                        Assert.Equal(2, batch.Column(1).NullCount);
                    }
                }
            }

            var (code, output) = await PipeRun.RunAsync("-i", path, "-o", $"parquet:{copy}", "--no-stats");
            Assert.True(code == 0, output);
        }
        finally
        {
            File.Delete(copy);
        }
    }

    [Fact]
    public async Task What_Is_Not_A_Parquet_File_Is_Refused_Naming_It()
    {
        var path = Path.Combine(Path.GetTempPath(), $"notparquet_{Guid.NewGuid():N}.parquet");
        try
        {
            File.WriteAllText(path, "id,name\n1,Alice\n2,Bob\n3,Charlie\n");

            await using var reader = new ParquetStreamReader(path);
            var refusal = await Assert.ThrowsAsync<InvalidDataException>(() => reader.OpenAsync());

            Assert.Contains(path, refusal.Message);
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public async Task A_Stream_Without_Seeking_Is_Refused_With_The_Way_Out()
    {
        await using var reader = new ParquetStreamReader(new PipeInput(new MemoryStream([1, 2, 3]), "-"));

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => reader.OpenAsync());

        Assert.Contains("write it to a file first, or pass arrow:-", refusal.Message);
    }

    private sealed class PipeInput(Stream stream, string name) : ReaderInput
    {
        public override bool IsLocal => false;
        public override bool IsStdio => true;
        public override bool CanReopen => false;
        public override string DisplayName => name;
        public override Task<Stream> OpenReadAsync(CancellationToken ct = default) => Task.FromResult<Stream>(new Unseekable(stream));
    }

    private sealed class Unseekable(Stream inner) : Stream
    {
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
