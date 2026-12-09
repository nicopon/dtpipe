using Apache.Arrow.Arrays;
using Apache.Arrow.Serialization.Reflection;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Adapters.Arrow;
using AwesomeAssertions;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Arrow;

public class ArrowAdapterTests : IAsyncLifetime
{
    private string _testArrowPath = null!;

    public ValueTask InitializeAsync()
    {
        _testArrowPath = Path.Combine(Path.GetTempPath(), $"test_{Guid.NewGuid()}.arrow");
        return ValueTask.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        if (File.Exists(_testArrowPath)) File.Delete(_testArrowPath);
        return ValueTask.CompletedTask;
    }

    [Fact]
    public void ArrowTypeMapper_UuidRoundTrip_ShouldPreserveGuidValue()
    {
        // RFC 4122 bytes → .NET Guid → RFC 4122 bytes must round-trip exactly
        var original = Guid.Parse("550e8400-e29b-41d4-a716-446655440000");

        var arrowBytes = ArrowTypeMapper.ToArrowUuidBytes(original);
        var recovered = ArrowTypeMapper.FromArrowUuidBytes(arrowBytes);

        recovered.Should().Be(original);

        // Bytes should be RFC 4122 big-endian: first 4 bytes big-endian A component
        // 0x550e8400 → bytes: 55 0e 84 00
        arrowBytes[0].Should().Be(0x55);
        arrowBytes[1].Should().Be(0x0e);
        arrowBytes[2].Should().Be(0x84);
        arrowBytes[3].Should().Be(0x00);
    }

    [Fact]
    public void ArrowTypeMapper_GetArrowType_GuidReturnsFixedSizeBinary16()
    {
        // Guid uses FixedSizeBinaryType(16) + arrow.uuid metadata (Arrow canonical extension)
        var arrowType = ArrowTypeMapper.GetLogicalType(typeof(Guid)).ArrowType;
        arrowType.Should().BeOfType<Apache.Arrow.Types.FixedSizeBinaryType>();
        ((Apache.Arrow.Types.FixedSizeBinaryType)arrowType).ByteWidth.Should().Be(16);
    }

    [Fact]
    public void ArrowTypeMapper_CreateAppender_GuidProducesRfc4122Bytes()
    {
        var guid = Guid.Parse("550e8400-e29b-41d4-a716-446655440000");
        // Guid uses FixedSizeBinaryArrayBuilder → FixedSizeBinaryArray (arrow.uuid canonical extension)
        var appender = ArrowTypeMapper.CreateAppender(ArrowTypeMapper.GetField("u", typeof(Guid)));
        appender.Append(guid);
        var array = (Apache.Arrow.Arrays.FixedSizeBinaryArray)appender.Build();

        var bytes = array.GetBytes(0).ToArray();
        // First byte of RFC 4122 for "550e8400-..." must be 0x55
        bytes.Should().HaveCount(16);
        bytes[0].Should().Be(0x55);
        ArrowTypeMapper.FromArrowUuidBytes(bytes).Should().Be(guid);
    }

    [Fact]
    public async Task ArrowAdapter_ShouldWriteAndReadData()
    {
        // Arrange
        var columns = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false),
            new("Name", typeof(string), true),
            new("Value", typeof(double), false)
        };

        var rows = new List<object?[]>
        {
            new object?[] { 1, "Alice", 1.5 },
            new object?[] { 2, "Bob", 2.5 },
            new object?[] { 3, null, 3.5 }
        };

        // Act 1: Write
        var writer = new ArrowAdapterDataWriter(_testArrowPath, new ArrowWriterOptions { BatchSize = 10 });
        await writer.InitializeAsync(columns);

        // ArrowAdapterDataWriter is now purely columnar, we must use the bridge or write RecordBatches directly.
        var bridge = new ArrowRowToColumnarBridge();
        await bridge.InitializeAsync(columns, 10);

        var writeTask = Task.Run(async () =>
        {
            await foreach (var batch in bridge.ReadRecordBatchesAsync())
            {
                await writer.WriteRecordBatchAsync(batch);
            }
        });

        await bridge.IngestRowsAsync(rows.ToArray());
        await bridge.CompleteAsync();
        await writeTask;

        await writer.CompleteAsync();
        await writer.DisposeAsync();

        // Act 2: Read
        var reader = new ArrowAdapterStreamReader(_testArrowPath, new ArrowReaderOptions());
        await reader.OpenAsync();
        var readColumns = reader.Columns;
        var readRows = new List<object?[]>();
        await foreach (var batch in reader.ReadBatchesAsync(100))
        {
            readRows.AddRange(batch.ToArray());
        }
        await reader.DisposeAsync();

        // Assert
        readColumns.Should().HaveCount(3);
        readRows.Should().HaveCount(3);
        readRows[0][0].Should().Be(1);
        readRows[0][1].Should().Be("Alice");
        readRows[0][2].Should().Be(1.5);
        readRows[2][1].Should().BeNull();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ArrowAdapter_Reader_KeepsTheDecimalWidthTheWriterDeclared(bool withBatch)
    {
        var columns = new List<PipeColumnInfo>
        {
            new("Declared", typeof(decimal), true, Precision: 10, Scale: 2),
            new("Undeclared", typeof(decimal), true)
        };

        var writer = new ArrowAdapterDataWriter(_testArrowPath, new ArrowWriterOptions { BatchSize = 10 });
        await writer.InitializeAsync(columns);
        if (withBatch)
        {
            var bridge = new ArrowRowToColumnarBridge();
            await bridge.InitializeAsync(columns, 10);
            var writeTask = Task.Run(async () =>
            {
                await foreach (var batch in bridge.ReadRecordBatchesAsync())
                    await writer.WriteRecordBatchAsync(batch);
            });
            await bridge.IngestRowsAsync(new[] { new object?[] { 12.50m, 1.25m } });
            await bridge.CompleteAsync();
            await writeTask;
        }
        await writer.CompleteAsync();
        await writer.DisposeAsync();

        var reader = new ArrowAdapterStreamReader(_testArrowPath, new ArrowReaderOptions());
        await reader.OpenAsync();
        var read = reader.Columns!;
        await reader.DisposeAsync();

        read[0].Precision.Should().Be(10);
        read[0].Scale.Should().Be(2);
        read[1].Precision.Should().BeNull();
        read[1].Scale.Should().BeNull();
    }

    [Fact]
    public void ValueConverter_DateTimeOffset_To_DateTime_ShouldReturnUtcDateTime()
    {
        var dto = new DateTimeOffset(2025, 11, 8, 23, 0, 0, TimeSpan.Zero);
        object boxed = dto;
        var result = DtPipe.Core.Helpers.ValueConverter.ConvertValue(boxed, typeof(DateTime));
        result.Should().BeOfType<DateTime>();
        ((DateTime)result).Should().Be(dto.UtcDateTime);
    }

    [Fact]
    public void ColumnConverterFactory_DateTimeOffset_To_DateTime_ShouldWork()
    {
        var dto = new DateTimeOffset(2025, 11, 8, 23, 0, 0, TimeSpan.Zero);
        var converter = DtPipe.Core.Helpers.ColumnConverterFactory.Build(typeof(DateTimeOffset), typeof(DateTime), "n");
        var result = converter((object)dto);
        result.Should().BeOfType<DateTime>();
        ((DateTime)result).Should().Be(dto.UtcDateTime);
    }
}
