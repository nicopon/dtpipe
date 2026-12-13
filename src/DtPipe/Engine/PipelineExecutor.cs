using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Core.Pipelines;
using DtPipe.Services;
using Microsoft.Extensions.Logging;

namespace DtPipe.Engine;

public sealed class PipelineExecutor
{
    private readonly IEnumerable<IColumnarToRowBridgeFactory> _columnarToRowBridgeFactories;
    private readonly ILogger<PipelineExecutor> _logger;

    public PipelineExecutor(
        IEnumerable<IColumnarToRowBridgeFactory> columnarToRowBridgeFactories,
        ILogger<PipelineExecutor> logger)
    {
        _columnarToRowBridgeFactories = columnarToRowBridgeFactories ?? throw new ArgumentNullException(nameof(columnarToRowBridgeFactories));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <summary>Stage 0 for <see cref="ISampleTap"/>: the reader's own output.</summary>
    private const int ReaderStage = 0;

    /// <summary>
    /// Offers each batch to the tap on its way past. Not owned here: the batch is yielded on
    /// to whoever owns it, and the tap is contractually forbidden from disposing or keeping it.
    /// Returns the source unchanged when there is no tap, so an ordinary run pays nothing.
    /// </summary>
    private static IAsyncEnumerable<RecordBatch> TapBatchesAsync(
        IAsyncEnumerable<RecordBatch> source, ISampleTap? tap, int stageIndex, CancellationToken ct)
        => tap is null ? source : TapBatchesCoreAsync(source, tap, stageIndex, ct);

    private static async IAsyncEnumerable<RecordBatch> TapBatchesCoreAsync(
        IAsyncEnumerable<RecordBatch> source, ISampleTap tap, int stageIndex,
        [EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var batch in source.WithCancellation(ct))
        {
            if (tap.WantsMore) tap.OnBatch(stageIndex, batch);
            yield return batch;
        }
    }

    private static IAsyncEnumerable<IReadOnlyList<object?>> TapRowsAsync(
        IAsyncEnumerable<IReadOnlyList<object?>> source, ISampleTap? tap, int stageIndex, CancellationToken ct)
        => tap is null ? source : TapRowsCoreAsync(source, tap, stageIndex, ct);

    private static async IAsyncEnumerable<IReadOnlyList<object?>> TapRowsCoreAsync(
        IAsyncEnumerable<IReadOnlyList<object?>> source, ISampleTap tap, int stageIndex,
        [EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var row in source.WithCancellation(ct))
        {
            if (tap.WantsMore) tap.OnRow(stageIndex, row);
            yield return row;
        }
    }

    internal async Task DrainColumnarSourceAsync(
        IAsyncEnumerable<RecordBatch> source,
        IColumnarDataWriter writer,
        int limit,
        IExportProgress progress,
        bool reportReads,
        CancellationToken ct)
    {
        long rowCount = 0;
        await foreach (var batch in source.WithCancellation(ct))
        {
            var batchToWriter = limit > 0 && rowCount + batch.Length > limit
                ? CutHead(batch, (int)(limit - rowCount))
                : batch;

            if (reportReads) progress.ReportRead(batchToWriter.Length);
            // The writer takes ownership of batchToWriter and disposes it.
            await writer.WriteRecordBatchAsync(batchToWriter, ct);
            progress.ReportWrite(batchToWriter.Length);
            rowCount += batchToWriter.Length;

            if (limit > 0 && rowCount >= limit) break;
        }
    }

    internal async Task DirectColumnarTransferAsync(
        IAsyncEnumerable<RecordBatch> source,
        IColumnarDataWriter writer,
        int limit,
        IExportProgress progress,
        CancellationToken ct)
    {
        await DrainColumnarSourceAsync(source, writer, limit, progress, reportReads: true, ct);
    }

    internal async Task ExecuteSegmentedPipelineAsync(
        IStreamReader reader,
        IDataWriter writer,
        List<PipelineSegment> segments,
        IReadOnlyList<PipeColumnInfo> columns,
        PipelineOptions options,
        IExportProgress progress,
        CancellationTokenSource linkedCts,
        CancellationToken ct,
        ISampleTap? tap = null,
        Func<IAsyncEnumerable<RecordBatch>, IAsyncEnumerable<RecordBatch>>? materialise = null)
    {
        var columnarReader = reader as IColumnarStreamReader
            ?? throw new InvalidOperationException($"Reader '{reader.GetType().Name}' does not read batches: a reader implements IColumnarStreamReader.");

        if (segments.Count == 0)
        {
            if (writer is IColumnarDataWriter cw)
            {
                // Both columnar: direct zero-copy transfer
                var source = DescribedAsync(columnarReader.ReadRecordBatchesAsync(ct), Source, ct);
                if (options.SamplingRate > 0 && options.SamplingRate < 1.0)
                {
                    var sampler = options.SamplingSeed.HasValue ? new Random(options.SamplingSeed.Value) : Random.Shared;
                    source = ApplySamplingAsync(source, options.SamplingRate, sampler, ct);
                }
                // The bound sits ahead of the tap, as it does in the segmented path: the reader stage
                // reports what the run read, not the whole batch the limit then cut.
                if (options.Limit > 0) source = ApplyLimitAsync(source, options.Limit, ct);
                source = TapBatchesAsync(source, tap, ReaderStage, ct);
                if (materialise is not null) source = materialise(source);
                await DirectColumnarTransferAsync(source, cw, options.Limit, progress, ct);
            }
            else if (writer is IRowDataWriter rw)
            {
                // Row-mode writer: the bridge to rows stands at the writer boundary.
                var bridgeFac = _columnarToRowBridgeFactories.FirstOrDefault()
                    ?? throw new InvalidOperationException("No ColumnarToRowBridgeFactory");
                var batchSource = DescribedAsync(columnarReader.ReadRecordBatchesAsync(ct), Source, ct);
                if (materialise is not null) batchSource = materialise(batchSource);
                var rowSource = TapRowsAsync(
                    BridgeColumnarToRowsAsync(batchSource, bridgeFac, ct), tap, ReaderStage, ct);
                await DirectRowTransferFromRowsAsync(rowSource, rw, options.BatchSize, options.Limit, options.SamplingRate, options.SamplingSeed, progress, ct);
            }
            else
            {
                throw new InvalidOperationException($"Writer '{writer.GetType().Name}' supports neither IRowDataWriter nor IColumnarDataWriter.");
            }
            return;
        }

        var batches = DescribedAsync(columnarReader.ReadRecordBatchesAsync(ct), Source, ct);
        if (options.SamplingRate > 0 && options.SamplingRate < 1.0)
        {
            var sampler = options.SamplingSeed.HasValue ? new Random(options.SamplingSeed.Value) : Random.Shared;
            batches = ApplySamplingAsync(batches, options.SamplingRate, sampler, ct);
        }
        if (options.Limit > 0)
            batches = ApplyLimitAsync(batches, options.Limit, ct);
        batches = ReportColumnarReadAsync(batches, progress, ct);
        batches = TapBatchesAsync(batches, tap, ReaderStage, ct);

        // Stage numbering for the tap: 0 is the reader, then the transformers in pipeline
        // order. Each segment consumes as many stage numbers as it holds transformers.
        int stageBase = ReaderStage;
        foreach (var segment in segments)
        {
            batches = ApplyColumnarSegmentAsync(batches, segment.Transformers, progress, ct, tap, stageBase);
            stageBase += segment.Transformers.Count;
        }

        // The materialisation point sits at the end of the chain, so a checkpoint holds exactly what
        // the writer receives — which is what makes resuming from it replay the same rows rather than
        // an earlier approximation of them.
        if (materialise is not null)
            batches = materialise(batches);

        if (writer is IColumnarDataWriter columnarWriter)
        {
            // Limit 0: the bound is the source's, applied once at its entry. Re-applying it here would
            // cap rows WRITTEN, which is a different question from the rows read that --limit asks
            // about, and the two disagree behind a filter.
            await ConsumeColumnarStreamAsync(batches, columnarWriter, limit: 0, progress, ct);
        }
        else if (writer is IRowDataWriter rowWriter)
        {
            // Row-mode writer: the bridge to rows stands at the writer boundary.
            var bridgeFac = _columnarToRowBridgeFactories.FirstOrDefault() ?? throw new InvalidOperationException("No ColumnarToRowBridgeFactory");
            await ConsumeRowStreamAsync(BridgeColumnarToRowsAsync(batches, bridgeFac, ct), rowWriter, options.BatchSize, progress, ct);
        }
        else
        {
            throw new InvalidOperationException($"Writer '{writer.GetType().Name}' supports neither IRowDataWriter nor IColumnarDataWriter.");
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

    private async IAsyncEnumerable<IReadOnlyList<object?>> BridgeColumnarToRowsAsync(
        IAsyncEnumerable<RecordBatch> batches,
        IColumnarToRowBridgeFactory factory,
        [EnumeratorCancellation] CancellationToken ct)
    {
        var bridge = factory.CreateBridge();
        await foreach (var batch in batches.WithCancellation(ct))
        {
            using (batch)
            {
                await foreach (var row in bridge.ConvertBatchToRowsAsync(batch, ct))
                {
                    yield return row;
                }
            }
        }
    }

    internal async IAsyncEnumerable<RecordBatch> ApplyColumnarSegmentAsync(
        IAsyncEnumerable<RecordBatch> source,
        List<IDataTransformer> transformers,
        IExportProgress progress,
        [EnumeratorCancellation] CancellationToken ct,
        ISampleTap? tap = null,
        int stageBase = 0)
    {
        // Ownership (see .claude/rules/engine-invariants.md › "RecordBatch ownership"): this method owns every batch it
        // pulls from `source`. It disposes each input once the transformer chain has consumed it —
        // a transformer that returns a new batch reusing input columns has retained them, so the
        // dispose is safe. A transformer returning the same reference is pure pass-through; that
        // one object stays live and is disposed downstream, not here.
        await foreach (var batch in source.WithCancellation(ct))
        {
            RecordBatch? currentBatch = batch;

            for (int i = 0; i < transformers.Count; i++)
            {
                var t = transformers[i];
                var transCol = (IColumnarTransformer)t;
                var res = await transCol.TransformBatchAsync(currentBatch!, ct);
                if (!ReferenceEquals(res, currentBatch))
                    currentBatch!.Dispose();
                currentBatch = res;
                if (currentBatch == null) break;
                RefuseUndescribed(currentBatch, t);
                progress.ReportTransform(stageBase + i + 1, currentBatch.Length);
                if (tap?.WantsMore == true) tap.OnBatch(stageBase + i + 1, currentBatch);
            }
            if (currentBatch != null)
            {
                yield return currentBatch;
            }
        }

        // Process final flush from stateful transformers. A flushed batch is owned here; run it
        // through the downstream transformers with the same dispose-the-input rule.
        for (int i = 0; i < transformers.Count; i++)
        {
            var t = (IColumnarTransformer)transformers[i];
            await foreach (var flushedBatch in t.FlushBatchAsync(ct))
            {
                if (flushedBatch == null) continue;
                RecordBatch? current = flushedBatch;
                RefuseUndescribed(current, transformers[i]);

                if (tap?.WantsMore == true) tap.OnBatch(stageBase + i + 1, current);

                for (int j = i + 1; j < transformers.Count && current != null; j++)
                {
                    var nextT = (IColumnarTransformer)transformers[j];
                    var res = await nextT.TransformBatchAsync(current, ct);
                    if (!ReferenceEquals(res, current))
                        current.Dispose();
                    current = res;
                    if (current != null)
                    {
                        RefuseUndescribed(current, transformers[j]);
                        progress.ReportTransform(stageBase + j + 1, current.Length);
                        if (tap?.WantsMore == true) tap.OnBatch(stageBase + j + 1, current);
                    }
                }

                if (current != null) yield return current;
            }
        }
    }

    // What hands a batch over at the reader stage, as a refusal names it.
    private const string Source = "the source";

    /// <summary>The batches of <paramref name="source"/>, each refused, and disposed, when its schema is not its arrays.</summary>
    private static async IAsyncEnumerable<RecordBatch> DescribedAsync(
        IAsyncEnumerable<RecordBatch> source, string producer, [EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var batch in source.WithCancellation(ct))
        {
            Refuse(batch, producer);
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

    private async Task ConsumeColumnarStreamAsync(
        IAsyncEnumerable<RecordBatch> source,
        IColumnarDataWriter writer,
        int limit,
        IExportProgress progress,
        CancellationToken ct)
    {
        await DrainColumnarSourceAsync(source, writer, limit, progress, reportReads: false, ct);
    }

    internal async Task ConsumeRowStreamAsync(
        IAsyncEnumerable<IReadOnlyList<object?>> source,
        IRowDataWriter writer,
        int batchSize,
        IExportProgress progress,
        CancellationToken ct)
    {
        var batcher = new SampledBatcher(writer, batchSize, 0, 1.0, null, progress, reportReads: false);
        try
        {
            await foreach (var row in source.WithCancellation(ct))
            {
                await batcher.ProcessRowAsync(row, ct);
            }
        }
        catch (LimitReachedException) { }
        finally
        {
            await batcher.FlushAsync(ct);
        }
    }

    internal async Task DrainRowSourceAsync(
        IAsyncEnumerable<object?[]> rows,
        IRowDataWriter writer,
        int batchSize,
        int limit,
        double samplingRate,
        int? samplingSeed,
        IExportProgress progress,
        CancellationToken ct)
    {
        var batcher = new SampledBatcher(writer, batchSize, limit, samplingRate, samplingSeed, progress, reportReads: true);
        try
        {
            await foreach (var row in rows.WithCancellation(ct))
            {
                await batcher.ProcessRowAsync(row, ct);
            }
        }
        catch (LimitReachedException) { }
        finally
        {
            await batcher.FlushAsync(ct);
        }
    }

    private async Task DirectRowTransferFromRowsAsync(
        IAsyncEnumerable<IReadOnlyList<object?>> rows,
        IRowDataWriter writer,
        int batchSize,
        int limit,
        double samplingRate,
        int? samplingSeed,
        IExportProgress progress,
        CancellationToken ct)
    {
        async IAsyncEnumerable<object?[]> MaterializeRows([EnumeratorCancellation] CancellationToken innerCt = default)
        {
            await foreach (var r in rows.WithCancellation(innerCt))
            {
                // ArrowRowView is a struct, so the array arm never matches what the
                // columnar→row bridge yields. Naming the view calls its own ToArray directly,
                // with no interface dispatch and no boxed iterator behind it.
                yield return r switch
                {
                    object?[] arr => arr,
                    ArrowRowView view => view.ToArray(),
                    _ => r.ToArray(),
                };
            }
        }

        await DrainRowSourceAsync(MaterializeRows(ct), writer, batchSize, limit, samplingRate, samplingSeed, progress, ct);
    }

    /// <summary>
    /// Bounds a columnar stream to <paramref name="limit"/> source rows, then stops pulling.
    /// </summary>
    /// <remarks>
    /// The bound belongs at the source. It is the only position where it stops work instead of
    /// discarding work already done, and the only one that answers the question <c>--limit</c> asks
    /// — how many rows to READ — the same way whatever sits downstream, a sample included, which never
    /// reads more than it shows.
    /// </remarks>
    private async IAsyncEnumerable<RecordBatch> ApplyLimitAsync(
        IAsyncEnumerable<RecordBatch> source,
        int limit,
        [EnumeratorCancellation] CancellationToken ct)
    {
        long seen = 0;
        await foreach (var batch in source.WithCancellation(ct))
        {
            var remaining = limit - seen;
            if (batch.Length <= remaining)
            {
                seen += batch.Length;
                yield return batch;
                if (seen >= limit) yield break;
                continue;
            }

            yield return CutHead(batch, (int)remaining);
            yield break;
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

    private async IAsyncEnumerable<RecordBatch> ApplySamplingAsync(
        IAsyncEnumerable<RecordBatch> source,
        double rate,
        Random sampler,
        [EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var batch in source.WithCancellation(ct))
        {
            var sampled = SampleBatch(batch, rate, sampler);
            if (ReferenceEquals(sampled, batch))
            {
                yield return sampled;
                continue;
            }
            // SampleBatch built a new batch (or an empty one): the input is ours to dispose.
            batch.Dispose();
            if (sampled.Length > 0)
                yield return sampled;
            else
                sampled.Dispose();
        }
    }

    private async IAsyncEnumerable<RecordBatch> ReportColumnarReadAsync(
        IAsyncEnumerable<RecordBatch> source,
        IExportProgress progress,
        [EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var batch in source.WithCancellation(ct))
        {
            progress.ReportRead(batch.Length);
            yield return batch;
        }
    }

    // The kept rows are gathered buffer by buffer, so a sampled value is the value the source holds.
    private static RecordBatch SampleBatch(RecordBatch batch, double rate, Random sampler)
    {
        var kept = new int[batch.Length];
        int sampledCount = 0;
        for (int i = 0; i < batch.Length; i++)
        {
            if (sampler.NextDouble() <= rate)
                kept[sampledCount++] = i;
        }

        if (sampledCount == 0)
            return new RecordBatch(batch.Schema, System.Array.Empty<IArrowArray>(), 0);

        if (sampledCount == batch.Length)
            return batch;

        return ArrowTake.Take(batch, kept.AsSpan(0, sampledCount));
    }
}
