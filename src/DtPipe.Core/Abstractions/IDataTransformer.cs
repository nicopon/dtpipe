using DtPipe.Core.Models;

namespace DtPipe.Core.Abstractions;

/// <summary>
/// A step of the pipeline, as its factory builds it. It runs on batches, through
/// <see cref="IColumnarTransformer"/>, which every step implements.
/// </summary>
public interface IDataTransformer
{
    /// <summary>
    /// Initializes the transformer with input column metadata.
    /// Returns the output column schema (may include additional virtual columns).
    /// This enables cascade initialization where output of one transformer
    /// becomes input to the next.
    /// </summary>
    ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default);
}
