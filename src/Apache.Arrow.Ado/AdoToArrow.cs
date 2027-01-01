using System.Data.Common;
using System.Runtime.CompilerServices;
using Apache.Arrow.Types;

namespace Apache.Arrow.Ado;

/// <summary>
/// Provides methods to convert ADO.NET <see cref="DbDataReader"/> results into Apache Arrow <see cref="RecordBatch"/>es.
/// </summary>
public static class AdoToArrow
{
    /// <summary>
    /// Reads the rows of <paramref name="reader"/> into batches of the schema <paramref name="config"/> gives its columns.
    /// </summary>
    /// <param name="reader">The open data reader to read from. The reader will NOT be closed by this method.</param>
    /// <param name="config">Optional configuration. If null, defaults are used.</param>
    /// <param name="consumerFactory">What reads each column, by its type and its ordinal. If null, <see cref="AdoConsumerFactory.Create"/>.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    public static IAsyncEnumerable<RecordBatch> ReadToArrowBatchesAsync(
        DbDataReader reader,
        AdoToArrowConfig? config = null,
        Func<IArrowType, int, IAdoConsumer>? consumerFactory = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(reader);
        config ??= new AdoToArrowConfigBuilder().Build();
        return ReadToArrowBatchesAsync(reader, AdoToArrowUtils.CreateSchema(reader, config), config.TargetBatchSize, config.MaxBatchBytes,
            consumerFactory, cancellationToken);
    }

    /// <summary>
    /// Reads the rows of <paramref name="reader"/> into batches of <paramref name="schema"/>, whose fields are the columns of the result
    /// in their order. What the driver says of a column is not asked.
    /// </summary>
    /// <param name="reader">The open data reader to read from. The reader will NOT be closed by this method.</param>
    /// <param name="schema">The schema of every batch.</param>
    /// <param name="targetBatchSize">Rows of a batch; the last one may hold fewer.</param>
    /// <param name="maxBatchBytes">Bytes at which a batch is cut before it is full, <c>0</c> for no bound.</param>
    /// <param name="consumerFactory">What reads each column, by its type and its ordinal. If null, <see cref="AdoConsumerFactory.Create"/>.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    public static async IAsyncEnumerable<RecordBatch> ReadToArrowBatchesAsync(
        DbDataReader reader,
        Schema schema,
        int targetBatchSize,
        long maxBatchBytes = 0,
        Func<IArrowType, int, IAdoConsumer>? consumerFactory = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        using var cutter = new BatchCutter(reader, schema, targetBatchSize, maxBatchBytes, consumerFactory);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            if (cutter.Consume() is { } batch) yield return batch;
        if (cutter.Rest() is { } rest) yield return rest;
    }

    /// <summary>The synchronous twin of <see cref="ReadToArrowBatchesAsync(DbDataReader, AdoToArrowConfig?, Func{IArrowType, int, IAdoConsumer}?, CancellationToken)"/>.</summary>
    public static IEnumerable<RecordBatch> ReadToArrowBatches(
        DbDataReader reader,
        AdoToArrowConfig? config = null,
        Func<IArrowType, int, IAdoConsumer>? consumerFactory = null)
    {
        ArgumentNullException.ThrowIfNull(reader);
        config ??= new AdoToArrowConfigBuilder().Build();

        using var cutter = new BatchCutter(reader, AdoToArrowUtils.CreateSchema(reader, config), config.TargetBatchSize, config.MaxBatchBytes, consumerFactory);
        while (reader.Read())
            if (cutter.Consume() is { } batch) yield return batch;
        if (cutter.Rest() is { } rest) yield return rest;
    }

    // The body both loops share: a row the reader stands on enters the batch, which is cut at the
    // configured row count or byte size, and the rest is cut once the reader ends.
    private sealed class BatchCutter(
        DbDataReader reader, Schema schema, int targetBatchSize, long maxBatchBytes, Func<IArrowType, int, IAdoConsumer>? consumerFactory) : IDisposable
    {
        private CompositeAdoConsumer? _consumer;
        private int _rows;
        private long _record;

        // The batch the current row completes, or null while it is not full.
        public RecordBatch? Consume()
        {
            _consumer ??= new CompositeAdoConsumer(schema, consumerFactory);
            _consumer.ConsumeRow(reader, ++_record);
            _rows++;

            if (_rows < targetBatchSize && (maxBatchBytes <= 0 || _consumer.EstimatedByteSize < maxBatchBytes))
                return null;

            return Cut();
        }

        // The rows left once the reader ended, or null when there are none.
        public RecordBatch? Rest() => _rows > 0 && _consumer is not null ? Cut() : null;

        private RecordBatch Cut()
        {
            var batch = _consumer!.BuildBatchAndReset(_rows);
            _rows = 0;
            return batch;
        }

        public void Dispose() => _consumer?.Dispose();
    }
}
