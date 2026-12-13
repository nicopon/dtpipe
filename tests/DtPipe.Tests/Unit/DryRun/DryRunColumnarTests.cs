using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.DryRun;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.DryRun;

public class DryRunColumnarTests
{
    private class ColumnarOnlyTransformer : BaseColumnarTransformer
    {
        public override bool CanProcessColumnar => true;

        protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
        {
            // Simple transformer that adds 1 to the first column
            var firstCol = (Int32Array)batch.Column(0);
            var builder = new Int32Array.Builder();
            for (int i = 0; i < batch.Length; i++)
            {
                builder.Append(firstCol.GetValue(i)!.Value + 1);
            }

            var newSchema = new Schema(new[] { new Field("id", Int32Type.Default, false) }, null);
            return new ValueTask<RecordBatch?>(new RecordBatch(newSchema, new[] { builder.Build() }, batch.Length));
        }

        // We explicitly DO NOT override Transform(row) to simulate columnar-only
    }

    [Fact]
    public async Task Sample_Mode_Runs_A_Columnar_Only_Transformer_Through_The_Real_Path()
    {
        // Arrange
        var columns = new List<PipeColumnInfo> { new("id", typeof(int), false) };
        var reader = new DtPipe.Tests.Helpers.StatedRowsReader(columns, new object?[] { 10 });

        var pipeline = new List<IDataTransformer> { new ColumnarOnlyTransformer() };

        // Act
        var result = await DtPipe.Tests.Helpers.SampleRunHarness.AnalyzeAsync(reader, pipeline, 1);

        // Assert — the transformer ran through TransformBatchAsync, not a row-mode fallback.
        Assert.Single(result.Samples);
        var stages = result.Samples[0].Stages;
        Assert.Equal(2, stages.Count); // Input + Transformer
        Assert.Equal(10, stages[0].Values![0]);
        Assert.Equal(11, stages[1].Values![0]);
    }
}
