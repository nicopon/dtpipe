using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Tests.Helpers;
using DtPipe.Transformers.Arrow.Format;
using DtPipe.Transformers.Arrow.Overwrite;
using AwesomeAssertions;
using Xunit;

namespace DtPipe.Tests.Unit.Transformers;

/// <summary>
/// Overwrite and format steps interleaved over one column: each step reads the column as the step before it
/// rewrote it, never as the source typed it, and a batch built from the columns the steps hand on
/// (<see cref="ArrowSchemaFactory.Create"/>) holds the text an overwrite wrote.
/// </summary>
public class InterleavedOverwriteFormatTests
{
    /// <summary>
    /// Overwrite A→Val1, Format B←{A}, Overwrite A→Val2, Format C←{A}: A=Val2, B=Val1, C=Val2.
    /// </summary>
    [Fact]
    public async Task Pipeline_ShouldProduceCorrectValues_WhenOverwriteAndFormatAreInterleaved()
    {
        // Initial schema: A, B, C as string (as they are after the first Overwrite runs)
        var columns = new List<PipeColumnInfo>
        {
            new("A", typeof(string), true),
            new("B", typeof(string), true),
            new("C", typeof(string), true),
        };
        var row = new object?[] { "original_A", "original_B", "original_C" };

        // Stage 1: Overwrite A = "Val1"
        var overwrite1 = new OverwriteDataTransformer(new OverwriteOptions { Overwrite = ["A:Val1"] });
        var cols1 = (await overwrite1.InitializeAsync(columns)).ToList();
        var batch1 = TestBatchBuilder.FromRows(columns, row);
        var result1 = await overwrite1.TransformBatchAsync(batch1);
        result1.Should().NotBeNull();
        TestBatchBuilder.GetVal(result1!, 0, 0).Should().Be("Val1", "Overwrite1 sets A=Val1");

        // Extract row from result1 for next stage
        var row1 = new object?[]
        {
            TestBatchBuilder.GetVal(result1!, 0, 0),
            TestBatchBuilder.GetVal(result1!, 1, 0),
            TestBatchBuilder.GetVal(result1!, 2, 0),
        };

        // Stage 2: Format B = "{A}", a template that reads another column
        var format1 = new FormatDataTransformer(new FormatOptions { Format = ["B:{A}"] });
        var cols2 = (await format1.InitializeAsync(cols1)).ToList();
        var transformedRow1 = StepRows.TransformOne(format1, cols1, row1)!;
        transformedRow1[1].Should().Be("Val1", "Format1 sets B = value of A = Val1");

        // Stage 3: Overwrite A = "Val2", over a batch built from the columns the steps handed on
        var overwrite2 = new OverwriteDataTransformer(new OverwriteOptions { Overwrite = ["A:Val2"] });
        var cols3 = (await overwrite2.InitializeAsync(cols2)).ToList();

        var bridgedBatch = ArrowRowConverter.ToRecordBatch(
            ArrowSchemaFactory.Create(cols3), [transformedRow1], 1);

        bridgedBatch.Schema.GetFieldByIndex(0).DataType.Should().BeOfType<StringType>(
            "the column the overwrite rewrote is text");

        var result3 = await overwrite2.TransformBatchAsync(bridgedBatch);
        result3.Should().NotBeNull();
        TestBatchBuilder.GetVal(result3!, 0, 0).Should().Be("Val2", "Overwrite2 sets A=Val2");
        TestBatchBuilder.GetVal(result3!, 1, 0).Should().Be("Val1", "B retains Val1 from Format1");

        // Stage 4: Format C = "{A}" → C = Val2
        var row3 = new object?[]
        {
            TestBatchBuilder.GetVal(result3!, 0, 0),
            TestBatchBuilder.GetVal(result3!, 1, 0),
            TestBatchBuilder.GetVal(result3!, 2, 0),
        };
        var format2 = new FormatDataTransformer(new FormatOptions { Format = ["C:{A}"] });
        await format2.InitializeAsync(cols3);
        var transformedRow3 = StepRows.TransformOne(format2, cols3, row3)!;

        transformedRow3[0].Should().Be("Val2", "A = Val2");
        transformedRow3[1].Should().Be("Val1", "B = Val1");
        transformedRow3[2].Should().Be("Val2", "C = value of A = Val2");
    }
}
