using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Pipelines;
using DtPipe.Engine;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Services;

public class PipelineSegmenterTests
{
    [Fact]
    public void GetSegments_EmptyPipeline_ReturnsEmptyList()
    {
        // Act
        var segments = PipelineSegmenter.GetSegments(new List<IDataTransformer>());

        // Assert
        Assert.Empty(segments);
    }

    [Fact]
    public void GetSegments_OnlyColumnar_ReturnsSingleColumnarSegment()
    {
        // Arrange
        var mockColT = new Mock<IColumnarTransformer>();
        mockColT.As<IDataTransformer>();
        var pipeline = new List<IDataTransformer> { mockColT.Object };

        // Act
        var segments = PipelineSegmenter.GetSegments(pipeline);

        // Assert
        Assert.Single(segments);
        Assert.True(segments[0].IsColumnar);
        Assert.Equal(pipeline, segments[0].Transformers);
    }

    /// <summary>Every step runs on batches, so the steps of a branch are one segment, in pipeline order.</summary>
    [Fact]
    public void GetSegments_EveryStep_InOneColumnarSegment_InOrder()
    {
        var pipeline = new List<IDataTransformer> { Columnar(), Columnar(), Columnar() };

        var segments = PipelineSegmenter.GetSegments(pipeline);

        var segment = Assert.Single(segments);
        Assert.True(segment.IsColumnar);
        Assert.Equal(pipeline, segment.Transformers);
    }

    /// <summary>A step that does not run on batches has no way through the engine: it is refused at its initialisation.</summary>
    [Fact]
    public async Task A_Step_That_Does_Not_Run_On_Batches_Is_Refused_Naming_It()
    {
        var rowStep = new Mock<IDataTransformer>().Object;

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await PipelineExecutor.InitializeStepAsync(rowStep, [new PipeColumnInfo("v", typeof(int), true)], CancellationToken.None));

        Assert.Contains(rowStep.GetType().Name, refusal.Message);
        Assert.Contains("IColumnarTransformer", refusal.Message);
    }

    private static IDataTransformer Columnar()
    {
        var mock = new Mock<IColumnarTransformer>();
        mock.As<IDataTransformer>();
        return mock.Object;
    }
}
