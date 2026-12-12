using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Core.Pipelines;
using DtPipe.Core.Pipelines.Dag;
using DtPipe.Engine;
using DtPipe.Processors.DuckDB;
using DtPipe.Services;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Core;

/// <summary>
/// A batch whose schema is not its arrays is refused, naming the column and what handed it over: at the source, after a
/// step and at the entry of a SQL step. Each batch here declares milliseconds over an array of microseconds.
/// </summary>
public sealed class DeclaredTypeGuardTests
{
    private static readonly TimestampType Micro = new(TimeUnit.Microsecond, (string?)null);
    private static readonly TimestampType Milli = new(TimeUnit.Millisecond, (string?)null);

    public static TheoryData<IArrowType, IArrowType> Describing => new()
    {
        { new TimestampType(TimeUnit.Microsecond, "UTC"), new TimestampType(TimeUnit.Microsecond, "Europe/Paris") },
        { new Decimal128Type(10, 2), new Decimal128Type(38, 2) },
        { new ListType(new Field("item", Int32Type.Default, true)), new ListType(new Field("element", Int32Type.Default, true)) },
        { Int8Type.Default, Int8Type.Default },
    };

    public static TheoryData<IArrowType, IArrowType> NotDescribing => new()
    {
        { Milli, Micro },
        { Micro, new TimestampType(TimeUnit.Microsecond, "UTC") },
        { new Decimal128Type(38, 18), new Decimal128Type(38, 2) },
        { BooleanType.Default, Int8Type.Default },
        { Int32Type.Default, StringType.Default },
        { new FixedSizeBinaryType(16), new FixedSizeBinaryType(8) },
        { new ListType(Milli), new ListType(Micro) },
        { new StructType([new Field("a", Int32Type.Default, true)]), new StructType([new Field("b", Int32Type.Default, true)]) },
    };

    [Theory]
    [MemberData(nameof(Describing))]
    public void A_Zone_Name_A_Precision_Or_A_Child_Name_Describes_The_Same_Array(IArrowType declared, IArrowType built)
        => Assert.True(DeclaredTypeGuard.Describes(declared, built));

    [Theory]
    [MemberData(nameof(NotDescribing))]
    public void A_Unit_A_Zone_Or_None_A_Scale_A_Width_Or_A_Layout_Does_Not(IArrowType declared, IArrowType built)
        => Assert.False(DeclaredTypeGuard.Describes(declared, built));

    [Fact]
    public void A_Field_That_Does_Not_Describe_Its_Array_Is_Refused_Naming_The_Column_And_The_Producer()
    {
        using var batch = Mislabelled();

        var ex = Assert.Throws<InvalidOperationException>(() => DeclaredTypeGuard.Check(batch, "the step X"));

        Assert.Equal(
            "Column 'v' is declared timestamp[Millisecond, no zone] and the step X hands it over as timestamp[Microsecond, no zone]: "
            + "read under the declared type, its cells would be other values.", ex.Message);
    }

    [Fact]
    public async Task A_Step_That_Hands_On_A_Batch_Its_Schema_Does_Not_Describe_Is_Refused_Naming_It()
    {
        var executor = new PipelineExecutor([], NullLogger<PipelineExecutor>.Instance);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await foreach (var batch in executor.ApplyColumnarSegmentAsync(
                One(Described()), [new MislabellingDataTransformer()], Mock.Of<IExportProgress>(), default))
                batch.Dispose();
        });

        Assert.Contains("Column 'v' is declared timestamp[Millisecond, no zone] and the step Mislabelling hands it over", ex.Message);
    }

    [Fact]
    public async Task A_Source_That_Hands_Over_A_Batch_Its_Schema_Does_Not_Describe_Is_Refused()
    {
        var executor = new PipelineExecutor([], NullLogger<PipelineExecutor>.Instance);
        var reader = new MislabellingReader();
        using var cts = new CancellationTokenSource();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => executor.ExecuteSegmentedPipelineAsync(
            reader, Mock.Of<IColumnarDataWriter>(), [], reader.Columns!, new PipelineOptions(), Mock.Of<IExportProgress>(), cts, cts.Token));

        Assert.Contains("Column 'v' is declared timestamp[Millisecond, no zone] and the source hands it over", ex.Message);
    }

    [Fact]
    public async Task A_SQL_Step_Refuses_A_Batch_Its_Schema_Does_Not_Describe_Naming_The_Branch()
    {
        var channel = Channel.CreateUnbounded<RecordBatch>();
        channel.Writer.TryWrite(Mislabelled());
        channel.Writer.Complete();
        var registry = new MemoryChannelRegistry();
        var announced = new Schema([new Field("v", Milli, true)], null);
        registry.RegisterArrowChannel("a", channel, announced);
        registry.UpdateArrowChannelSchema("a", announced);
        await using var processor = new DuckDBSqlProcessor(
            registry, "select v from a", "a", "a", refAliases: [], refChannelAliases: [], NullLogger<DuckDBSqlProcessor>.Instance);

        var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            await processor.OpenAsync();
            await foreach (var batch in processor.ReadRecordBatchesAsync()) batch.Dispose();
        });

        Assert.Contains("Column 'v' is declared timestamp[Millisecond, no zone] and the branch 'a' hands it over", ex.Message);
    }

    private static RecordBatch Described()
        => new(new Schema([new Field("v", Micro, true)], null), [Microseconds()], 1);

    private static RecordBatch Mislabelled()
        => new(new Schema([new Field("v", Milli, true)], null), [Microseconds()], 1);

    private static TimestampArray Microseconds()
        => new TimestampArray.Builder(Micro).Append(new DateTimeOffset(2024, 1, 1, 10, 0, 0, TimeSpan.Zero)).Build();

    private static async IAsyncEnumerable<RecordBatch> One(RecordBatch batch)
    {
        await Task.Yield();
        yield return batch;
    }

    // Declares milliseconds over the microseconds it is handed.
    private sealed class MislabellingDataTransformer : IColumnarTransformer
    {
        public bool CanProcessColumnar => true;
        public ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
            => ValueTask.FromResult(columns);
        public object?[]? Transform(IReadOnlyList<object?> row) => [.. row];
        public ValueTask<RecordBatch?> TransformBatchAsync(RecordBatch batch, CancellationToken ct = default)
            => ValueTask.FromResult<RecordBatch?>(new RecordBatch(
                new Schema([new Field("v", Milli, true)], null), [ArrowOwnership.RetainArray(batch.Column(0))], batch.Length));
    }

    private sealed class MislabellingReader : IColumnarStreamReader
    {
        public IReadOnlyList<PipeColumnInfo>? Columns { get; } = [new PipeColumnInfo("v", typeof(DateTime), true)];
        public Schema? Schema => new([new Field("v", Milli, true)], null);
        public Task OpenAsync(CancellationToken ct = default) => Task.CompletedTask;

        public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync([EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.Yield();
            yield return Mislabelled();
        }

        public IAsyncEnumerable<ReadOnlyMemory<object?[]>> ReadBatchesAsync(int batchSize, CancellationToken ct = default)
            => throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
