using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Core.Pipelines;

/// <summary>
/// The steps of a branch the engine runs on batches, in pipeline order, with the columns they take and hand on.
/// <see cref="IsColumnar"/> is what a display shows of the segment.
/// </summary>
public sealed class PipelineSegment
{
    public bool IsColumnar { get; }
    public List<IDataTransformer> Transformers { get; }
    public IReadOnlyList<PipeColumnInfo> InputSchema { get; set; } = Array.Empty<PipeColumnInfo>();
    public IReadOnlyList<PipeColumnInfo> OutputSchema { get; set; } = Array.Empty<PipeColumnInfo>();

    public PipelineSegment(bool isColumnar, List<IDataTransformer> transformers)
    {
        IsColumnar = isColumnar;
        Transformers = transformers;
    }
}

/// <summary>
/// Groups the steps of a branch into the segment the engine runs: one segment of every step, on batches, or
/// none for a branch with no step.
/// </summary>
public static class PipelineSegmenter
{
    public static List<PipelineSegment> GetSegments(List<IDataTransformer> pipeline)
        => pipeline.Count == 0 ? [] : [new PipelineSegment(true, [.. pipeline])];
}
