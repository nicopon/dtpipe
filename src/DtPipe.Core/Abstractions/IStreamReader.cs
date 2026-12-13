namespace DtPipe.Core.Abstractions;

using DtPipe.Core.Models;

/// <summary>
/// A source of a pipeline: what a reader factory builds. Its rows are read as batches, through
/// <see cref="IColumnarStreamReader"/>, which every reader implements.
/// </summary>
public interface IStreamReader : IAsyncDisposable
{
    /// <summary>
    /// Gets the columns of the result set. Available after OpenAsync.
    /// </summary>
    IReadOnlyList<PipeColumnInfo>? Columns { get; }

    /// <summary>
    /// Opens the connection and executes the query.
    /// </summary>
    Task OpenAsync(CancellationToken ct = default);
}
