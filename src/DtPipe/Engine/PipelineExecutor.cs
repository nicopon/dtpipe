using System.Runtime.CompilerServices;
using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Models;

namespace DtPipe.Engine;

/// <summary>
/// Runs a branch: the batches of its reader, through its steps in order, to its writer. A branch with no step takes the same
/// path as any other, so a rule of the path holds for both.
/// </summary>
internal static class PipelineExecutor
{
    /// <summary>Stage 0 for <see cref="ISampleTap"/>: the reader's own output. The steps are numbered from 1, in order.</summary>
    private const int ReaderStage = 0;

    // What hands a batch over at the reader stage, as a refusal names it.
    private const string Source = "the source";

    /// <param name="reader">The open source of the branch.</param>
    /// <param name="writer">The initialised target, which owns each batch it is handed.</param>
    /// <param name="steps">The steps, each initialised by <see cref="InitializeStepAsync"/>.</param>
    /// <param name="options">What bounds and samples the read.</param>
    /// <param name="progress">Told the rows read, left by each step, and written.</param>
    /// <param name="ct">Stops the run.</param>
    /// <param name="tap">Offered each batch on its way past in a sample; null in a run, which then pays nothing for it.</param>
    /// <param name="materialise">
    /// What keeps the stream the writer receives (a checkpoint, a contract). It sits at the end of the chain, so what is kept
    /// replays the rows that were written.
    /// </param>
    internal static async Task ExecuteAsync(
        IStreamReader reader,
        IDataWriter writer,
        IReadOnlyList<IDataTransformer> steps,
        PipelineOptions options,
        IExportProgress progress,
        CancellationToken ct,
        ISampleTap? tap = null,
        Func<IAsyncEnumerable<RecordBatch>, IAsyncEnumerable<RecordBatch>>? materialise = null)
    {
        var batches = DescribedAsync(reader.ReadRecordBatchesAsync(ct), ct);
        if (options.SamplingRate is > 0 and < 1.0)
            batches = ApplySamplingAsync(batches, options.SamplingRate, options.SamplingSeed is { } seed ? new Random(seed) : Random.Shared, ct);
        if (options.Limit > 0) batches = ApplyLimitAsync(batches, options.Limit, ct);
        batches = ReportReadAsync(batches, progress, tap, ct);
        if (steps.Count > 0) batches = ApplyStepsAsync(batches, steps, progress, ct, tap);
        if (materialise is not null) batches = materialise(batches);

        await foreach (var batch in batches.WithCancellation(ct))
        {
            var rows = batch.Length;
            // The writer takes ownership of the batch and disposes it.
            await writer.WriteRecordBatchAsync(batch, ct);
            progress.ReportWrite(rows);
        }
    }

    /// <summary>
    /// Initialises <paramref name="step"/> on the columns handed to it and returns the columns it hands on. A step runs
    /// on batches: one that does not (<see cref="IColumnarTransformer"/>) is refused, naming it.
    /// </summary>
    internal static ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeStepAsync(
        IDataTransformer step, IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct)
    {
        if (step is not IColumnarTransformer)
            throw new InvalidOperationException(
                $"The step {step.GetType().Name} does not run on batches: a step implements IColumnarTransformer.");
        return step.InitializeAsync(columns, ct);
    }

    /// <summary>
    /// The batches of <paramref name="source"/> as the last step leaves them, then what each step still held at the end of the
    /// stream, through the steps after it. It owns every batch it pulls (see .claude/rules/engine-invariants.md › "RecordBatch
    /// ownership") and never disposes one it yields.
    /// </summary>
    internal static async IAsyncEnumerable<RecordBatch> ApplyStepsAsync(
        IAsyncEnumerable<RecordBatch> source,
        IReadOnlyList<IDataTransformer> steps,
        IExportProgress progress,
        [EnumeratorCancellation] CancellationToken ct,
        ISampleTap? tap = null)
    {
        await foreach (var batch in source.WithCancellation(ct))
        {
            if (await RunStepsAsync(batch, steps, 0, progress, tap, ct) is { } result) yield return result;
        }

        for (var i = 0; i < steps.Count; i++)
        {
            await foreach (var held in ((IColumnarTransformer)steps[i]).FlushBatchAsync(ct))
            {
                if (held is null) continue;
                RefuseUndescribed(held, steps[i]);
                if (tap?.WantsMore == true) tap.OnBatch(i + 1, held);
                if (await RunStepsAsync(held, steps, i + 1, progress, tap, ct) is { } result) yield return result;
            }
        }
    }

    // The batch through the steps from the one at `from`, null when one of them holds it back or drops every row. A step that
    // returns the batch it was given hands on the one live object; any other result has retained what it reuses, so the input
    // is disposed.
    private static async ValueTask<RecordBatch?> RunStepsAsync(
        RecordBatch batch, IReadOnlyList<IDataTransformer> steps, int from, IExportProgress progress, ISampleTap? tap, CancellationToken ct)
    {
        for (var i = from; i < steps.Count; i++)
        {
            var result = await ((IColumnarTransformer)steps[i]).TransformBatchAsync(batch, ct);
            if (!ReferenceEquals(result, batch)) batch.Dispose();
            if (result is null) return null;

            batch = result;
            RefuseUndescribed(batch, steps[i]);
            progress.ReportTransform(i + 1, batch.Length);
            if (tap?.WantsMore == true) tap.OnBatch(i + 1, batch);
        }
        return batch;
    }

    /// <summary>The batches of the source, each refused, and disposed, when its schema is not its arrays.</summary>
    private static async IAsyncEnumerable<RecordBatch> DescribedAsync(
        IAsyncEnumerable<RecordBatch> source, [EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var batch in source.WithCancellation(ct))
        {
            Refuse(batch, Source);
            yield return batch;
        }
    }

    // A step hands on a batch its consumer reads by its schema: one that does not describe its arrays is refused, and
    // disposed, since it is owned here.
    private static void RefuseUndescribed(RecordBatch batch, IDataTransformer step)
        => Refuse(batch, $"the step {step.GetType().Name.Replace("DataTransformer", "")}");

    private static void Refuse(RecordBatch batch, string producer)
    {
        try
        {
            DeclaredTypeGuard.Check(batch, producer);
        }
        catch
        {
            batch.Dispose();
            throw;
        }
    }

    // The tap only looks: the batch goes on to its owner, and the tap neither disposes nor keeps it.
    private static async IAsyncEnumerable<RecordBatch> ReportReadAsync(
        IAsyncEnumerable<RecordBatch> source, IExportProgress progress, ISampleTap? tap, [EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var batch in source.WithCancellation(ct))
        {
            progress.ReportRead(batch.Length);
            if (tap?.WantsMore == true) tap.OnBatch(ReaderStage, batch);
            yield return batch;
        }
    }

    /// <summary>
    /// Bounds a columnar stream to <paramref name="limit"/> source rows, then stops pulling.
    /// </summary>
    /// <remarks>
    /// The bound belongs at the source, once. It is the only position where it stops work instead of
    /// discarding work already done, and the only one that answers the question <c>--limit</c> asks
    /// — how many rows to READ — the same way whatever sits downstream, a sample included, which never
    /// reads more than it shows. Applied again at the writer, it would count the rows a filter kept.
    /// </remarks>
    private static async IAsyncEnumerable<RecordBatch> ApplyLimitAsync(
        IAsyncEnumerable<RecordBatch> source, int limit, [EnumeratorCancellation] CancellationToken ct)
    {
        long remaining = limit;
        await foreach (var batch in source.WithCancellation(ct))
        {
            if (batch.Length > remaining)
            {
                yield return CutHead(batch, (int)remaining);
                yield break;
            }

            remaining -= batch.Length;
            yield return batch;
            if (remaining == 0) yield break;
        }
    }

    /// <summary>
    /// The first <paramref name="count"/> rows of <paramref name="batch"/>, which the caller owned and
    /// no longer does: the cut is a view over the same buffers, so it works for every column type, and
    /// it goes to whoever receives it. SliceShared (not Slice) reference-counts the buffers, which is
    /// what lets the cut outlive the batch disposed here.
    /// </summary>
    private static RecordBatch CutHead(RecordBatch batch, int count)
    {
        var head = batch.SliceShared(0, count);
        batch.Dispose();
        return head;
    }

    // The kept rows are gathered buffer by buffer, so a sampled value is the value the source holds.
    private static async IAsyncEnumerable<RecordBatch> ApplySamplingAsync(
        IAsyncEnumerable<RecordBatch> source, double rate, Random sampler, [EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var batch in source.WithCancellation(ct))
        {
            var kept = new int[batch.Length];
            var count = 0;
            for (var i = 0; i < batch.Length; i++)
                if (sampler.NextDouble() <= rate) kept[count++] = i;

            if (count == 0)
            {
                batch.Dispose();
                continue;
            }
            yield return count == batch.Length ? batch : TakeRows(batch, kept.AsSpan(0, count));
        }
    }

    // The rows of a batch the caller owned and no longer does, as CutHead.
    private static RecordBatch TakeRows(RecordBatch batch, ReadOnlySpan<int> rows)
    {
        using (batch) return ArrowTake.Take(batch, rows);
    }
}
