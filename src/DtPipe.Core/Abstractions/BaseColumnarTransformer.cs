using System.Runtime.CompilerServices;
using Apache.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Core.Abstractions;

/// <summary>
/// Base class for columnar transformers. See <c>.claude/rules/engine-invariants.md</c> › "RecordBatch ownership
/// (columnar path)" for the disposal contract the segment runner and these implementations share.
/// </summary>
public abstract class BaseColumnarTransformer : IColumnarTransformer
{
    public ValueTask<RecordBatch?> TransformBatchAsync(RecordBatch batch, CancellationToken ct = default)
        => TransformBatchSafeAsync(batch, ct);

    /// <summary>
    /// Core transformation logic. Return one of:
    /// <list type="bullet">
    /// <item>the same <paramref name="batch"/> reference — pure pass-through; the caller keeps
    /// owning it and disposes it once;</item>
    /// <item>a new <see cref="RecordBatch"/> — the caller disposes <paramref name="batch"/> after
    /// this returns, so any input column reused in the result MUST be wrapped in
    /// <see cref="ArrowOwnership.RetainArray"/>;</item>
    /// <item><c>null</c> — the batch is dropped; the caller disposes <paramref name="batch"/>.</item>
    /// </list>
    /// </summary>
    protected abstract ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default);

    public virtual async IAsyncEnumerable<RecordBatch> FlushBatchAsync([EnumeratorCancellation] CancellationToken ct = default)
    {
        await Task.CompletedTask;
        yield break;
    }

    public virtual ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
        => new(columns);

    public virtual ValueTask DisposeAsync()
    {
        return ValueTask.CompletedTask;
    }
}
