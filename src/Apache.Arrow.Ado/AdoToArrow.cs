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

        config ??= new AdoToArrowConfigBuilder().Build();

        var schema = AdoToArrowUtils.CreateSchema(reader, config);
        long maxBatchBytes = config.MaxBatchBytes;
        int rowsInBuffer = 0;
        long record = 0;
        CompositeAdoConsumer? compositeConsumer = null;

        try
        {
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                compositeConsumer ??= new CompositeAdoConsumer(reader, schema, consumerFactory);

                compositeConsumer.ConsumeRow(reader, ++record);
                rowsInBuffer++;

                if (rowsInBuffer >= config.TargetBatchSize
                    || (maxBatchBytes > 0 && compositeConsumer.EstimatedByteSize >= maxBatchBytes))
                {
                    yield return compositeConsumer.BuildBatchAndReset(rowsInBuffer);
                    rowsInBuffer = 0;
                }
            }

            if (rowsInBuffer > 0 && compositeConsumer != null)
            {
                yield return compositeConsumer.BuildBatchAndReset(rowsInBuffer);
            }
        }
        finally
        {
            compositeConsumer?.Dispose();
        }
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

        config ??= new AdoToArrowConfigBuilder().Build();

        var schema = AdoToArrowUtils.CreateSchema(reader, config);
        long maxBatchBytes = config.MaxBatchBytes;

        int rowsInBuffer = 0;
        long record = 0;
        CompositeAdoConsumer? compositeConsumer = null;

        try
        {
            while (reader.Read())
            {
                compositeConsumer ??= new CompositeAdoConsumer(reader, schema, consumerFactory);

                compositeConsumer.ConsumeRow(reader, ++record);
                rowsInBuffer++;

                if (rowsInBuffer >= config.TargetBatchSize
                    || (maxBatchBytes > 0 && compositeConsumer.EstimatedByteSize >= maxBatchBytes))
                {
                    yield return compositeConsumer.BuildBatchAndReset(rowsInBuffer);
                    rowsInBuffer = 0;
                }
            }

            if (rowsInBuffer > 0 && compositeConsumer != null)
            {
                yield return compositeConsumer.BuildBatchAndReset(rowsInBuffer);
            }
        }
        finally
        {
            compositeConsumer?.Dispose();
        }
    }
}
