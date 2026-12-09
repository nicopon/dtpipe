using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Runtime.CompilerServices;
using System.Threading;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace Apache.Arrow.Ado;

/// <summary>
/// Provides methods to convert ADO.NET <see cref="DbDataReader"/> results into Apache Arrow <see cref="RecordBatch"/>es.
/// </summary>
public static class AdoToArrow
{
    /// <summary>
    /// Reads data from a <see cref="DbDataReader"/> and converts it into a sequence of <see cref="RecordBatch"/>es asynchronously.
    /// </summary>
    /// <param name="reader">The open data reader to read from. The reader will NOT be closed by this method.</param>
    /// <param name="config">Optional configuration. If null, defaults are used.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>An async enumerable sequence of RecordBatches.</returns>
    public static async IAsyncEnumerable<RecordBatch> ReadToArrowBatchesAsync(
        DbDataReader reader,
        AdoToArrowConfig? config = null,
        Func<IArrowType, int, IAdoConsumer>? consumerFactory = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (reader == null) throw new ArgumentNullException(nameof(reader));

        using var cutter = new BatchCutter(reader, config, consumerFactory);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            if (cutter.Consume() is { } batch) yield return batch;
        if (cutter.Rest() is { } rest) yield return rest;
    }

    /// <summary>
    /// Reads data from a <see cref="DbDataReader"/> and converts it into a sequence of <see cref="RecordBatch"/>es synchronously.
    /// </summary>
    public static IEnumerable<RecordBatch> ReadToArrowBatches(
        DbDataReader reader,
        AdoToArrowConfig? config = null,
        Func<IArrowType, int, IAdoConsumer>? consumerFactory = null)
    {
        if (reader == null) throw new ArgumentNullException(nameof(reader));

        using var cutter = new BatchCutter(reader, config, consumerFactory);
        while (reader.Read())
            if (cutter.Consume() is { } batch) yield return batch;
        if (cutter.Rest() is { } rest) yield return rest;
    }

    // The body both loops share: a row the reader stands on enters the batch, which is cut at the
    // configured row count or byte size, and the rest is cut once the reader ends.
    private sealed class BatchCutter : IDisposable
    {
        private readonly DbDataReader _reader;
        private readonly AdoToArrowConfig _config;
        private readonly Func<IArrowType, int, IAdoConsumer>? _consumerFactory;
        private readonly Schema _schema;
        private CompositeAdoConsumer? _consumer;
        private int _rows;
        private long _record;

        public BatchCutter(DbDataReader reader, AdoToArrowConfig? config, Func<IArrowType, int, IAdoConsumer>? consumerFactory)
        {
            _reader = reader;
            _config = config ?? new AdoToArrowConfigBuilder().Build();
            _consumerFactory = consumerFactory;
            _schema = AdoToArrowUtils.CreateSchema(reader, _config);
        }

        // The batch the current row completes, or null while it is not full.
        public RecordBatch? Consume()
        {
            _consumer ??= new CompositeAdoConsumer(_reader, _schema, _consumerFactory);
            _consumer.ConsumeRow(_reader, ++_record);
            _rows++;

            if (_rows < _config.TargetBatchSize
                && (_config.MaxBatchBytes <= 0 || _consumer.EstimatedByteSize < _config.MaxBatchBytes))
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
