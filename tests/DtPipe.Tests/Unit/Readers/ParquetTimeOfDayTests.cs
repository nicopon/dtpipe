using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Types;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Models;
using DtPipe.Tests.Unit.Conformance;
using DtPipe.Core.Abstractions;
using DtPipe.Tests.Helpers;
using Parquet;
using Xunit;

namespace DtPipe.Tests.Unit.Readers;

/// <summary>
/// The Parquet writer reads a time of day as the canonical reading does: a count outside a day is refused
/// naming the column, never written as midnight, and a count inside one is written in microseconds. The reader
/// refuses a count outside a day in a file the same way, in each unit.
/// </summary>
[Collection("console-serial")]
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

    public static TheoryData<string> FileCases() => new() { "-1 ns", "a day in us", "a day in ms" };

    [Theory]
    [MemberData(nameof(FileCases))]
    public async Task A_File_Time_Outside_A_Day_Is_Refused_Naming_The_Column(string name)
    {
        IArrowType type = name.EndsWith("ns") ? new Time64Type(TimeUnit.Nanosecond)
            : name.EndsWith("us") ? new Time64Type(TimeUnit.Microsecond)
            : new Time32Type(TimeUnit.Millisecond);
        IArrowArray cells = type is Time32Type
            ? new Time32Array.Builder(TimeUnit.Millisecond).Append(1_000).Append(86_400_000).Build()
            : new Time64Array.Builder((Time64Type)type).Append(1_000).Append(name.StartsWith('-') ? -1 : 86_400_000_000).Build();
        using var batch = new RecordBatch(new Schema([new Field("v", type, true)], null), [cells], 2);
        await ParquetFixtures.FromEngineeredWoodAsync(_path, batch);

        await using var reader = new ParquetStreamReader(_path);
        await reader.OpenAsync();
        var refusal = await Assert.ThrowsAsync<ColumnValueRefusedException>(async () =>
        {
            await foreach (var read in reader.ReadRecordBatchesAsync()) read.Dispose();
        });
        Assert.Equal("v", refusal.Column);

        var (code, output) = await PipeRun.RunAsync(
            "-i", _path, "--alias", "a", "--from", "a", "--sql", "select v from a", "-o", $"csv:{_path}.csv", "--no-stats");
        File.Delete($"{_path}.csv");
        Assert.Equal(1, code);
        Assert.Contains("column 'v'", output);
    }

    private async Task WriteAsync(Field field, IArrowArray column)
    {
        await using var writer = new ParquetDataWriter(_path);
        await writer.InitializeAsync([new PipeColumnInfo("v", typeof(TimeOnly), true)]);
        await writer.WriteRecordBatchAsync(new RecordBatch(new Schema([field], null), [column], column.Length));
        await writer.CompleteAsync();
    }
}
