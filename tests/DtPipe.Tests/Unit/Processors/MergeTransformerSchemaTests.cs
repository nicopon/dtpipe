using System.Threading.Channels;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Pipelines.Dag;
using DtPipe.Processors.Merge;
using Xunit;

namespace DtPipe.Tests.Unit.Processors;

public class MergeTransformerSchemaTests
{
    private static Schema Of(params (string Name, IArrowType Type)[] columns)
    {
        var builder = new Schema.Builder();
        foreach (var (name, type) in columns)
            builder.Field(new Field(name, type, true));
        return builder.Build();
    }

    private static Schema Of(params Field[] fields) => new(fields, null);

    private static MergeTransformer Merge(Schema first, Schema second)
    {
        var registry = new MemoryChannelRegistry();
        foreach (var (alias, schema) in new[] { ("a", first), ("b", second) })
        {
            var channel = Channel.CreateUnbounded<RecordBatch>();
            registry.RegisterArrowChannel(alias, channel, schema);
            registry.UpdateArrowChannelSchema(alias, schema);
            channel.Writer.TryComplete();
        }
        return new MergeTransformer(registry, ["a", "b"]);
    }

    // The merge judges a channel when it reaches it, so a refusal comes out of the read.
    private static async Task OpenAndReadAsync(MergeTransformer merge)
    {
        await merge.OpenAsync();
        await foreach (var batch in merge.ReadResultsAsync())
            batch.Dispose();
    }

    [Fact]
    public async Task Open_SameColumns_TakesTheFirstChannelsSchema()
    {
        var first = Of(("id", Int32Type.Default), ("name", StringType.Default));
        var merge = Merge(first, Of(("id", Int32Type.Default), ("name", StringType.Default)));

        await merge.OpenAsync();

        Assert.Same(first, merge.Schema);
        Assert.Equal(["id", "name"], merge.Columns!.Select(c => c.Name));
    }

    [Fact]
    public async Task TimestampsThatDifferOnlyByZone_AreTheSameColumn()
    {
        var merge = Merge(
            Of(("at", new TimestampType(TimeUnit.Microsecond, (string?)null))),
            Of(("at", new TimestampType(TimeUnit.Microsecond, "UTC"))));

        await OpenAndReadAsync(merge);
    }

    [Fact]
    public async Task ColumnOfAnotherType_IsRefusedNamingTheColumnAndTheChannels()
    {
        var merge = Merge(
            Of(("a", Int32Type.Default), ("b", StringType.Default)),
            Of(("a", StringType.Default), ("b", new DoubleType())));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => OpenAndReadAsync(merge));

        Assert.Contains("--merge", ex.Message);
        Assert.Contains("column 'a'", ex.Message);
        Assert.Contains("'a'", ex.Message);
        Assert.Contains("'b'", ex.Message);
    }

    // A step that rewrites a timestamp builds it in microseconds, beside the same column another branch left in its unit.
    [Fact]
    public async Task TimestampsOfAnotherUnit_AreTheSameColumn()
    {
        var merge = Merge(
            Of(("at", new TimestampType(TimeUnit.Microsecond, (string?)null))),
            Of(("at", new TimestampType(TimeUnit.Nanosecond, (string?)null))));

        await OpenAndReadAsync(merge);
    }

    // Each pair holds cells that read as one type, a step having rewritten the column on one side.
    public static TheoryData<Field, Field> CellsOfOneType => new()
    {
        { new Field("v", BooleanType.Default, true), new Field("v", Int8Type.Default, true, [KeyValuePair.Create("ARROW:extension:name", "arrow.bool8")]) },
        { new Field("v", new TimestampType(TimeUnit.Microsecond, (string?)null), true), new Field("v", new TimestampType(TimeUnit.Second, (string?)null), true) },
        { new Field("v", new TimestampType(TimeUnit.Microsecond, (string?)null), true), new Field("v", Date64Type.Default, true) },
        { new Field("v", new Time64Type(TimeUnit.Microsecond), true), new Field("v", new Time32Type(TimeUnit.Millisecond), true) },
        { new Field("v", new Decimal128Type(38, 18), true), new Field("v", new Decimal128Type(10, 2), true) },
    };

    [Theory]
    [MemberData(nameof(CellsOfOneType))]
    public async Task ColumnsWhoseCellsReadAsOneType_AreTheSameColumn(Field first, Field second)
        => await OpenAndReadAsync(Merge(Of(first), Of(second)));

    [Fact]
    public async Task ColumnsOfOneLayoutWhoseCellsReadAsOtherTypes_AreRefused()
    {
        var merge = Merge(
            Of(new Field("v", Int8Type.Default, true)),
            Of(new Field("v", Int8Type.Default, true, [KeyValuePair.Create("ARROW:extension:name", "arrow.bool8")])));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => OpenAndReadAsync(merge));

        Assert.Contains("column 'v' is int8 in 'a' and int8 (arrow.bool8) in 'b'", ex.Message);
    }

    [Fact]
    public async Task NestedTypesWithAnotherChild_AreRefused()
    {
        var merge = Merge(
            Of(("tags", new ListType(new Field("item", StringType.Default, true)))),
            Of(("tags", new ListType(new Field("item", Int64Type.Default, true)))));

        await Assert.ThrowsAsync<InvalidOperationException>(() => OpenAndReadAsync(merge));
    }

    [Fact]
    public async Task DifferentColumnCount_IsRefused()
    {
        var merge = Merge(
            Of(("id", Int32Type.Default), ("name", StringType.Default)),
            Of(("id", Int32Type.Default)));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => OpenAndReadAsync(merge));

        Assert.Contains("1 columns where 'a' has 2", ex.Message);
    }

    [Fact]
    public async Task DifferentColumnName_IsRefused()
    {
        var merge = Merge(
            Of(("id", Int32Type.Default)),
            Of(("key", Int32Type.Default)));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => OpenAndReadAsync(merge));

        Assert.Contains("column 0", ex.Message);
    }

    // A branch announces with its first batch, which may come only once the merge has read the channels before it.
    [Fact]
    public async Task Open_WaitsForTheFirstChannelOnly_AndReadsItBeforeTheNextAnnounces()
    {
        var registry = new MemoryChannelRegistry();
        var schema = Of(("id", Int32Type.Default));
        var first = Channel.CreateUnbounded<RecordBatch>();
        var second = Channel.CreateUnbounded<RecordBatch>();
        registry.RegisterArrowChannel("a", first, schema);
        registry.RegisterArrowChannel("b", second, schema);
        registry.UpdateArrowChannelSchema("a", schema);
        first.Writer.TryWrite(Batch(schema, 1));
        first.Writer.TryComplete();
        var merge = new MergeTransformer(registry, ["a", "b"]);

        await merge.OpenAsync().WaitAsync(TimeSpan.FromSeconds(10));
        await using var results = merge.ReadResultsAsync().GetAsyncEnumerator();
        Assert.True(await results.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10)));
        results.Current.Dispose();

        var next = results.MoveNextAsync().AsTask();
        Assert.False(next.IsCompleted);
        registry.UpdateArrowChannelSchema("b", schema);
        second.Writer.TryWrite(Batch(schema, 2));
        second.Writer.TryComplete();
        Assert.True(await next.WaitAsync(TimeSpan.FromSeconds(10)));
        Assert.Equal(2, ((Int32Array)results.Current.Column(0)).GetValue(0));
        results.Current.Dispose();
        Assert.False(await results.MoveNextAsync());
    }

    // A channel whose schema is known without rows is judged at the open, before the merge's target is prepared.
    [Fact]
    public async Task A_Channel_Judged_At_The_Open_Is_Refused_By_The_Open()
    {
        var registry = new MemoryChannelRegistry();
        foreach (var (alias, schema) in new[] { ("a", Of(("id", Int32Type.Default))), ("b", Of(("id", StringType.Default))) })
        {
            registry.RegisterArrowChannel(alias, Channel.CreateUnbounded<RecordBatch>(), schema);
            registry.UpdateArrowChannelSchema(alias, schema);
        }
        var merge = new MergeTransformer(registry, ["a", "b"], new HashSet<string> { "b" });

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => merge.OpenAsync());

        Assert.Contains("column 'id' is int32 in 'a' and utf8 in 'b'", ex.Message);
    }

    private static RecordBatch Batch(Schema schema, int value)
        => new(schema, [new Int32Array.Builder().Append(value).Build()], 1);
}
