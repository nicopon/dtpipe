using Apache.Arrow;
using Apache.Arrow.Types;
using AwesomeAssertions;
using DtPipe.Core.Models;
using DtPipe.Tests.Helpers;
using DtPipe.Transformers.Services;
using Xunit;

namespace DtPipe.Tests.Unit.Transformers;

/// <summary>A step's new batch: what it wrote, beside what it hands on, which outlives the input.</summary>
public class ArrowColumnOperationsTests
{
    private static Int32Array Numbers(TrackingMemoryPool pool, params int[] values)
        => new Int32Array.Builder().AppendRange(values).Build(pool);

    [Fact]
    public void BuildAll_DisposesTheColumnsItMade_WhenALaterOneFails()
    {
        var pool = new TrackingMemoryPool();

        var build = () => ArrowColumnOperations.BuildAll(3, rank => rank < 2 ? Numbers(pool, 1, 2) : throw new InvalidOperationException("no third column"));

        build.Should().Throw<InvalidOperationException>().WithMessage("no third column");
        pool.ActiveAllocations.Should().Be(0);
    }

    /// <summary>
    /// The written column takes the announced field, the other keeps its own with its metadata, and a rank past the input's last is added.
    /// The column handed on is still readable once the input is disposed, and the result frees what both held.
    /// </summary>
    [Fact]
    public void Rewrite_HandsOnTheColumnsItDoesNotWrite_AndTheyOutliveTheInput()
    {
        var pool = new TrackingMemoryPool();
        var marked = new Field("kept", Int32Type.Default, false, new Dictionary<string, string> { ["origin"] = "source" });
        var schema = new Schema([marked, new Field("old", Int32Type.Default, false)], new Dictionary<string, string> { ["batch"] = "metadata" });
        var batch = new RecordBatch(schema, [Numbers(pool, 1, 2), Numbers(pool, 3, 4)], 2);
        PipeColumnInfo[] announced = [new("kept", typeof(long), true), new("old", typeof(int), true), new("added", typeof(int), true)];

        var result = ArrowColumnOperations.Rewrite(batch, announced, rank => rank == 0 ? null : Numbers(pool, 10 * rank, 20 * rank));
        batch.Dispose();

        result.Schema.Metadata.Should().Contain("batch", "metadata");
        result.Schema.GetFieldByIndex(0).Should().BeSameAs(marked);
        result.Schema.GetFieldByIndex(1).IsNullable.Should().BeTrue("the step announced it so");
        result.Schema.FieldsList.Select(field => field.Name).Should().Equal("kept", "old", "added");
        Enumerable.Range(0, 3).Select(rank => ((Int32Array)result.Column(rank)).Values.ToArray()).Should().BeEquivalentTo(
            new[] { new[] { 1, 2 }, [10, 20], [20, 40] }, options => options.WithStrictOrdering());

        result.Dispose();
        pool.ActiveAllocations.Should().Be(0);
    }
}
