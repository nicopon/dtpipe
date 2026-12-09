using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Types;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Models;
using DtPipe.Tests.Unit.Conformance;
using Parquet;
using Xunit;

namespace DtPipe.Tests.Unit.Readers;

/// <summary>
/// The Parquet writer reads a time of day as the canonical reading does: a count outside a day is refused
/// naming the column, never written as midnight, and a count inside one is written in microseconds.
/// </summary>
public class ParquetTimeOfDayTests : IAsyncLifetime
{
    private string _path = null!;

    public ValueTask InitializeAsync()
    {
        _path = Path.Combine(Path.GetTempPath(), $"time_{Guid.NewGuid():N}.parquet");
        return ValueTask.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        if (File.Exists(_path)) File.Delete(_path);
        return ValueTask.CompletedTask;
    }

    public static TheoryData<string> OutsideADayCases()
    {
        var names = new TheoryData<string>();
        foreach (var @case in ArrowTypeCases.OutsideADay) names.Add(@case.Name);
        return names;
    }

    [Theory]
    [MemberData(nameof(OutsideADayCases))]
    public async Task A_Time_Outside_A_Day_Is_Refused_Naming_The_Column(string name)
    {
        var @case = ArrowTypeCases.OutsideADay.Single(c => c.Name == name);

        var refusal = await Assert.ThrowsAsync<ArrowValueException>(() => WriteAsync(@case.Field, @case.Build()));

        Assert.Equal("v", refusal.Column);
    }

    [Fact]
    public async Task A_Time_Of_Day_At_The_Edges_Of_A_Day_Is_Written_In_Microseconds()
    {
        var type = new Time64Type(TimeUnit.Nanosecond);
        var values = new ArrowBuffer.Builder<long>().Append(0).Append(86_399_999_999_999L).Build();
        var column = ArrowArrayFactory.BuildArray(new ArrayData(type, 2, 0, 0, [ArrowBuffer.Empty, values]));

        await WriteAsync(new Field("v", type, true), column);

        await using var stream = File.OpenRead(_path);
        await using var parquet = await ParquetReader.CreateAsync(stream);
        using var rowGroup = parquet.OpenRowGroupReader(0);
        var read = new long?[2];
        await rowGroup.ReadAsync<long>(parquet.Schema.DataFields[0], read);
        Assert.Equal([0L, 86_399_999_999L], read);
    }

    private async Task WriteAsync(Field field, IArrowArray column)
    {
        await using var writer = new ParquetDataWriter(_path);
        await writer.InitializeAsync([new PipeColumnInfo("v", typeof(TimeOnly), true)]);
        await writer.WriteRecordBatchAsync(new RecordBatch(new Schema([field], null), [column], column.Length));
        await writer.CompleteAsync();
    }
}
