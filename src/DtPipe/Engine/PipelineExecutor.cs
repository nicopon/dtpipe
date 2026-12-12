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
        // Determine whether any segment is columnar. When there are columnar segments, the pipeline
        // must enter Arrow mode at some point regardless of the writer type — columnar transformers
        // only implement TransformBatchAsync and must not be called via Transform(row).
        // ── Materialisation needs a RecordBatch to tee ────────────────────────────────────
        // A pipeline that is row-mode at the writer boundary has none. Rather than refuse the
        // request, append an EMPTY columnar segment: the existing device — three lines below,
        // a row reader feeding a columnar writer already gets one — and it makes the engine
        // bridge to Arrow at the end of the chain, tee there, and bridge back.
        //
        // The Arrow round-trip this introduces is not an artefact of the bridge: a checkpoint
        // IS Arrow, so resuming from one pays the same conversion whatever we do here. Refusing
        // would not avoid the round-trip, it would only prevent checkpointing.
        //
        // It costs an ordinary run nothing, structurally: without --checkpoint the segment is
        // never added and not one branch below sees a difference.
        if (materialise is not null && (segments.Count == 0 || !segments[^1].IsColumnar))
        {
            segments.Add(new PipelineSegment(true, new List<IDataTransformer>())
            {
                InputSchema = columns,
                OutputSchema = columns
            });
            _logger.LogDebug("[Materialise] appended an empty columnar segment to reach Arrow at the writer boundary");
        }

        bool hasColumnarSegments = segments.Any(s => s.IsColumnar);
        bool takesEitherShape = writer is IEitherShapeWriter;

        if (segments.Count == 0)
        {
            if (reader is IColumnarStreamReader cr && writer is IColumnarDataWriter cw)
            {
                // Both columnar: direct zero-copy transfer
                var source = DescribedAsync(cr.ReadRecordBatchesAsync(ct), Source, ct);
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
            else if (reader is IColumnarStreamReader crForRows && writer is IRowDataWriter rw)
            {
                // Columnar reader → row-mode writer: bridge via existing infrastructure.
                // Do NOT call ReadBatchesAsync — route through ReadRecordBatchesAsync + bridge.
                var bridgeFac = _columnarToRowBridgeFactories.FirstOrDefault()
                    ?? throw new InvalidOperationException("No ColumnarToRowBridgeFactory");
                var batchSource = DescribedAsync(crForRows.ReadRecordBatchesAsync(ct), Source, ct);
                if (materialise is not null) batchSource = materialise(batchSource);
                var rowSource = TapRowsAsync(
                    BridgeColumnarToRowsAsync(batchSource, bridgeFac, ct), tap, ReaderStage, ct);
                await DirectRowTransferFromRowsAsync(rowSource, rw, options.BatchSize, options.Limit, options.SamplingRate, options.SamplingSeed, progress, ct);
            }
            else if (writer is IRowDataWriter rw2)
            {
                // Row-only reader → row-mode writer: the direct path, with no Arrow anywhere.
                // Materialisation never lands here — the segment appended above guarantees a
                // columnar boundary — so this branch stays exactly as fast as it was.
                await DirectRowTransferAsync(reader, rw2, options.BatchSize, options.Limit, options.SamplingRate, options.SamplingSeed, progress, tap, ct);
            }
            else
            {
                // Row reader + columnar writer with no transformers: bridge rows→Arrow via dummy segment
                segments.Add(new PipelineSegment(true, new List<IDataTransformer>())
                {
                    InputSchema = columns,
                    OutputSchema = columns
                });
            }
        }

        if (segments.Count > 0)
        {
            IAsyncEnumerable<RecordBatch> currentColumnarSource = null!;
            IAsyncEnumerable<IReadOnlyList<object?>> currentRowSource = null!;
            bool isCurrentColumnar = false;
            // What the rows came from, once the stream is in rows: a bridge back to Arrow reads its fields there.
            RowOrigin? rowOrigin = null;

            if (reader is IColumnarStreamReader columnarReader
                && (hasColumnarSegments || (writer is IColumnarDataWriter && !takesEitherShape)))
            {
                // Start in Arrow mode when columnar segments are present or the writer needs batches.
                // This avoids materialising object?[] rows for data that will be processed as RecordBatches.
                currentColumnarSource = DescribedAsync(columnarReader.ReadRecordBatchesAsync(ct), Source, ct);
                if (options.SamplingRate > 0 && options.SamplingRate < 1.0)
                {
                    var sampler = options.SamplingSeed.HasValue ? new Random(options.SamplingSeed.Value) : Random.Shared;
                    currentColumnarSource = ApplySamplingAsync(currentColumnarSource, options.SamplingRate, sampler, ct);
                }
                if (options.Limit > 0)
                    currentColumnarSource = ApplyLimitAsync(currentColumnarSource, options.Limit, ct);
                currentColumnarSource = ReportColumnarReadAsync(currentColumnarSource, progress, ct);
                currentColumnarSource = TapBatchesAsync(currentColumnarSource, tap, ReaderStage, ct);
                isCurrentColumnar = true;
            }
            else
            {
                // Row-mode sink (or row-only reader): start in row mode — zero bridges needed
                currentRowSource = TapRowsAsync(
                    ProduceRowStreamAsync(reader, options.BatchSize, options.Limit, options.SamplingRate, options.SamplingSeed, progress, ct),
                    tap, ReaderStage, ct);
                rowOrigin = new RowOrigin(segments[0].InputSchema, (reader as IColumnarStreamReader)?.Schema);
                isCurrentColumnar = false;
            }

            // Stage numbering for the tap: 0 is the reader, then the transformers in pipeline
            // order. Each segment consumes as many stage numbers as it holds transformers.
            int stageBase = ReaderStage;
            foreach (var segment in segments)
            {
                if (segment.IsColumnar)
                {
                    if (!isCurrentColumnar)
                    {
                        currentColumnarSource = BridgeRowsToColumnarAsync(currentRowSource, segment.InputSchema, options.BatchSize, options.MaxBatchBytes, ct, rowOrigin);
                        isCurrentColumnar = true;
                    }
                    currentColumnarSource = ApplyColumnarSegmentAsync(currentColumnarSource, segment.Transformers, progress, ct, tap, stageBase);
                }
                else
                {
                    if (isCurrentColumnar)
                    {
                        var bridgeFac = _columnarToRowBridgeFactories.FirstOrDefault() ?? throw new InvalidOperationException("No ColumnarToRowBridgeFactory");
                        rowOrigin = new RowOrigin(segment.InputSchema, fields: null);
                        currentRowSource = BridgeColumnarToRowsAsync(rowOrigin.TakeFieldsOf(currentColumnarSource, ct), bridgeFac, ct);
                        isCurrentColumnar = false;
                    }
                    currentRowSource = ApplyRowSegmentAsync(currentRowSource, segment.Transformers, progress, ct, tap, stageBase);
                }
                stageBase += segment.Transformers.Count;
            }

            // A writer that takes either shape gets what the chain ends in, with no bridge to reach it.
            if (writer is IColumnarDataWriter columnarWriter && (isCurrentColumnar || !takesEitherShape))
            {
                if (!isCurrentColumnar)
                    currentColumnarSource = BridgeRowsToColumnarAsync(currentRowSource, columns, options.BatchSize, options.MaxBatchBytes, ct, rowOrigin);
                // The materialisation point sits at the end of the chain, so a checkpoint holds
                // exactly what the writer would have received — which is what makes resuming
                // from it replay the same rows rather than an earlier approximation of them.
                if (materialise is not null)
                    currentColumnarSource = materialise(currentColumnarSource);
                // Limit 0: the bound is the source's, applied once at whichever entry this run took.
                // Re-applying it here would cap rows WRITTEN, which is a different question from
                // the rows read that --limit asks about, and the two disagree behind a filter.
                await ConsumeColumnarStreamAsync(currentColumnarSource, columnarWriter, limit: 0, progress, ct);
            }
            else if (writer is IRowDataWriter rowWriter)
            {
                if (isCurrentColumnar)
                {
                    if (materialise is not null)
                        currentColumnarSource = materialise(currentColumnarSource);
                    var bridgeFac = _columnarToRowBridgeFactories.FirstOrDefault() ?? throw new InvalidOperationException("No ColumnarToRowBridgeFactory");
                    currentRowSource = BridgeColumnarToRowsAsync(currentColumnarSource, bridgeFac, ct);
                }
                await ConsumeRowStreamAsync(currentRowSource, rowWriter, options.BatchSize, progress, ct);
            }
            else
            {
                throw new InvalidOperationException($"Writer '{writer.GetType().Name}' supports neither IRowDataWriter nor IColumnarDataWriter.");
            }
        }
    }

    /// <summary>
    /// Initialises <paramref name="step"/> on the columns handed to it and returns the columns it hands on. A step that
    /// runs on rows hands each column on as the bridge back to Arrow builds it (<see cref="CarriedByRows"/>), so the
    /// columns describe the batches that follow it.
    /// </summary>
    internal static async ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeStepAsync(
        IDataTransformer step, IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct)
    {
        var output = await step.InitializeAsync(columns, ct);
        return step is IColumnarTransformer { CanProcessColumnar: true } ? output : CarriedByRows(output);
    }

    /// <summary>
    /// The columns of a stream of rows, as a bridge to Arrow builds them: a field no value can be written into (a
    /// dictionary, a decimal of 32 bits) is rebuilt from the type its values read as, at the width it declares. A
    /// field with no such type (a map) is kept, and the bridge refuses it naming the column.
    /// </summary>
    internal static IReadOnlyList<PipeColumnInfo> CarriedByRows(IReadOnlyList<PipeColumnInfo> columns)
    {
        List<PipeColumnInfo>? carried = null;
        for (var i = 0; i < columns.Count; i++)
        {
            var column = columns[i];
            if (ArrowTypeMapper.HasAppender(column.Field.DataType) || !ArrowTypeMapper.TryGetLogicalType(column.ClrType, out _))
                continue;
            carried ??= new List<PipeColumnInfo>(columns);
            carried[i] = column.Rewritten(ArrowTypeMapper.GetField(column.Name, column.ClrType, column.IsNullable, column.Precision, column.Scale));
        }
        return carried ?? columns;
    }

    internal async IAsyncEnumerable<IReadOnlyList<object?>> ProduceRowStreamAsync(
        IStreamReader reader,
        int batchSize,
        int limit,
        double samplingRate,
        int? samplingSeed,
        IExportProgress progress,
        [EnumeratorCancellation] CancellationToken ct)
    {
        Random? sampler = samplingRate > 0 && samplingRate < 1.0 ? (samplingSeed.HasValue ? new Random(samplingSeed.Value) : Random.Shared) : null;
        long rowCount = 0;
        await foreach (var batch in reader.ReadBatchesAsync(batchSize, ct))
        {
            for (int i = 0; i < batch.Length; i++)
            {
                if (sampler != null && sampler.NextDouble() > samplingRate) continue;
                yield return batch.Span[i];
                progress.ReportRead(1);
                if (limit > 0 && ++rowCount >= limit) yield break;
            }
        }
    }

    /// <summary>
    /// The rows of <paramref name="columns"/> as batches. A column a row step handed on keeps the field it entered the
    /// rows with (<paramref name="origin"/>), so a timestamp of milliseconds stays one; any other column takes the field
    /// its type describes, which is what its values are. The schema is read at the first row, once the batch the rows
    /// came from has been taken apart.
    /// </summary>
    internal async IAsyncEnumerable<RecordBatch> BridgeRowsToColumnarAsync(
        IAsyncEnumerable<IReadOnlyList<object?>> rows,
        IReadOnlyList<PipeColumnInfo> columns,
        int batchSize,
        long maxBatchBytes,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct,
        RowOrigin? origin = null)
    {
        Schema? schema = null;
        var buffer = new List<IReadOnlyList<object?>>(batchSize);
        long bufferBytes = 0;
        long firstRecord = 1;
        await foreach (var row in rows.WithCancellation(ct))
        {
            schema ??= BridgedSchema(columns, origin);
            buffer.Add(row);
            if (maxBatchBytes > 0) bufferBytes += EstimateRowBytes(row);
            if (buffer.Count >= batchSize || (maxBatchBytes > 0 && bufferBytes >= maxBatchBytes))
            {
                yield return RowsToBatch(schema, buffer, firstRecord);
                firstRecord += buffer.Count;
                buffer.Clear();
                bufferBytes = 0;
            }
        }
        // An empty stream is judged too: a column no row step can hand on is refused whatever the rows.
        schema ??= BridgedSchema(columns, origin);
        if (buffer.Count > 0)
        {
            yield return RowsToBatch(schema, buffer, firstRecord);
        }
    }

    private static Schema BridgedSchema(IReadOnlyList<PipeColumnInfo> columns, RowOrigin? origin)
    {
        var schema = origin?.SchemaOf(columns) ?? ArrowSchemaFactory.Create(columns);
        if (schema.FieldsList.FirstOrDefault(f => !ArrowTypeMapper.HasAppender(f.DataType)) is { } unbuilt)
            throw new InvalidOperationException(
                $"Column '{unbuilt.Name}' is {unbuilt.DataType.Name}, which a row step cannot hand on to this writer: " +
                "cast it to text at the source, or drop it before the row step.");
        return schema;
    }

    /// <summary>
    /// The buffered rows as a batch. A row step carries a value its column's Arrow type cannot take as far
    /// as this: a text reader has no such limit, and a transformer can compute one.
    /// </summary>
    private static RecordBatch RowsToBatch(Schema schema, List<IReadOnlyList<object?>> rows, long firstRecord)
    {
        try
        {
            return ArrowRowConverter.ToRecordBatch(schema, rows, rows.Count, firstRecord);
        }
        catch (Apache.Arrow.Serialization.ArrowValueException fault)
        {
            throw ColumnValueRefusedException.Unfit(
                fault, schema, $"Record {fault.Record}",
                "Keep it as text: declare the column 'string', or cast it in the source query.");
        }
    }

    /// <summary>
    /// Rough byte estimate for one row buffered before the row→columnar bridge. Variable-width
    /// values count their payload; everything else a flat 8. Only used when a byte cap is set.
    /// </summary>
    private static long EstimateRowBytes(IReadOnlyList<object?> row)
    {
        long total = 0;
        for (int i = 0; i < row.Count; i++)
        {
            total += row[i] switch
            {
                null => 0,
                string s => s.Length,
                byte[] b => b.Length,
                _ => 8,
            };
        }
        return total;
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

    private async IAsyncEnumerable<IReadOnlyList<object?>> ApplyRowSegmentAsync(
        IAsyncEnumerable<IReadOnlyList<object?>> source,
        List<IDataTransformer> transformers,
        IExportProgress progress,
        [EnumeratorCancellation] CancellationToken ct,
        ISampleTap? tap = null,
        int stageBase = 0)
    {
        await foreach (var row in source.WithCancellation(ct))
        {
            var results = ProcessRowThroughTransformers(row, transformers, progress, ct, tap, stageBase);
            foreach (var r in results) yield return r;
        }

        // Process final flush from stateful transformers
        for (int i = 0; i < transformers.Count; i++)
        {
            var t = transformers[i];
            var flushedRows = t.Flush().ToList();
            if (flushedRows.Count > 0)
            {
                var remainingTransformers = transformers.Skip(i + 1).ToList();
                foreach (var fr in flushedRows)
                {
                    if (tap?.WantsMore == true) tap.OnRow(stageBase + i + 1, fr);
                    var results = ProcessRowThroughTransformers(fr, remainingTransformers, progress, ct, tap, stageBase + i + 1);
                    foreach (var r in results) yield return r;
                }
            }
        }
    }

    internal List<IReadOnlyList<object?>> ProcessRowThroughTransformers(
        IReadOnlyList<object?> row,
        List<IDataTransformer> p,
        IExportProgress progress,
        CancellationToken ct,
        ISampleTap? tap = null,
        int stageBase = 0)
    {
        var currentRows = new List<IReadOnlyList<object?>> { row };
        for (int i = 0; i < p.Count; i++)
        {
            var transformer = p[i];
            var stage = stageBase + i + 1;
            var nextRows = new List<IReadOnlyList<object?>>();
            foreach (var r in currentRows)
            {
                if (transformer is IMultiRowTransformer multi)
                {
                    foreach (var res in multi.TransformMany(r))
                    {
                        if (res != null) { nextRows.Add(res); progress.ReportTransform(stage, 1); }
                    }
                }
                else
                {
                    var res = transformer.Transform(r);
                    if (res != null) { nextRows.Add(res); progress.ReportTransform(stage, 1); }
                }
            }
            currentRows = nextRows;
            if (tap?.WantsMore == true)
            {
                foreach (var r in currentRows) tap.OnRow(stage, r);
            }
            if (currentRows.Count == 0) break;
        }
        return currentRows;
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

    private async Task DirectRowTransferAsync(
        IStreamReader reader,
        IRowDataWriter writer,
        int batchSize,
        int limit,
        double samplingRate,
        int? samplingSeed,
        IExportProgress progress,
        ISampleTap? tap,
        CancellationToken ct)
    {
        if (limit <= 0 && (samplingRate <= 0 || samplingRate >= 1.0) && tap is null)
        {
            await foreach (var batch in reader.ReadBatchesAsync(batchSize, ct))
            {
                if (batch.Length == 0) continue;
                var rows = System.Runtime.InteropServices.MemoryMarshal.TryGetArray(batch, out var segment)
                    && segment.Offset == 0 && segment.Count == segment.Array!.Length
                    ? (IReadOnlyList<object?[]>)segment.Array
                    : batch.ToArray();
                progress.ReportRead(rows.Count);
                await writer.WriteBatchAsync(rows, ct);
                progress.ReportWrite(rows.Count);
            }
            return;
        }

        async IAsyncEnumerable<object?[]> FlattenBatches([EnumeratorCancellation] CancellationToken innerCt = default)
        {
            await foreach (var batch in reader.ReadBatchesAsync(batchSize, innerCt))
            {
                var arr = batch.ToArray();
                for (int i = 0; i < arr.Length; i++)
                {
                    yield return arr[i];
                }
            }
        }

        async IAsyncEnumerable<object?[]> Tapped([EnumeratorCancellation] CancellationToken innerCt = default)
        {
            await foreach (var row in FlattenBatches(innerCt))
            {
                if (tap?.WantsMore == true) tap.OnRow(ReaderStage, row);
                yield return row;
            }
        }

        await DrainRowSourceAsync(tap is null ? FlattenBatches(ct) : Tapped(ct), writer, batchSize, limit, samplingRate, samplingSeed, progress, ct);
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
    /// The row entry carries the same bound inside <see cref="ProduceRowStreamAsync"/>. The columnar
    /// entry carried none, so <c>--limit</c> reached the target only when the writer happened to be
    /// columnar and was absent entirely otherwise: a Parquet source with one columnar transformer
    /// wrote its whole million rows to a CSV that asked for ten, and <c>--dry-run</c> paid the same
    /// price against the invariant that a sample never reads more than it shows.
    /// <para>
    /// The bound belongs at the source. It is the only position where it stops work instead of
    /// discarding work already done, and the only one that answers the question <c>--limit</c> asks
    /// — how many rows to READ — the same way whatever sits downstream.
    /// </para>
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
