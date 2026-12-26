using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace DtPipe.Contracts;

/// <summary>
/// Reads the schema off a columnar stream on its way past, and changes nothing.
///
/// <para>
/// Unlike <c>CheckpointTee</c> this holds no reference to a <see cref="RecordBatch"/> and retains
/// no buffer: a <see cref="Apache.Arrow.Schema"/> is managed metadata, so keeping it after the
/// batch is disposed is safe, while keeping the batch would make this an owner and put a second
/// dispose on a path that already has exactly one (.claude/rules/engine-invariants.md › "RecordBatch ownership").
/// </para>
/// </summary>
public sealed class ContractTee
{
    /// <summary>The schema of the first batch that went past, or null if none did.</summary>
    public Schema? CapturedSchema { get; private set; }

    /// <summary>
    /// Yields every batch of <paramref name="source"/> unchanged, capturing the first one's schema.
    /// </summary>
    /// <remarks>
    /// The schema is taken from the batch, which is what the writer receives. The column list says the
    /// same of every column a source publishes, nested types and extension metadata included, but a
    /// step may announce a nullability its batches do not carry: the contract promises what was handed over.
    /// </remarks>
    public async IAsyncEnumerable<RecordBatch> TeeAsync(
        IAsyncEnumerable<RecordBatch> source,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        await foreach (var batch in source.WithCancellation(ct))
        {
            CapturedSchema ??= batch.Schema;
            yield return batch;
        }
    }
}
