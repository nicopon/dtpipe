using System;
using System.Data.Common;
using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Types;

namespace Apache.Arrow.Ado;

/// <summary>
/// Orchestrates an array of <see cref="IAdoConsumer"/> instances, one per column
/// in the source <see cref="DbDataReader"/>.
/// </summary>
internal sealed class CompositeAdoConsumer : IDisposable
{
    private readonly IAdoConsumer[] _consumers;
    private readonly Schema _schema;

    /// <summary>
    /// Gets the Arrow schema used by this consumer.
    /// </summary>
    public Schema Schema => _schema;

    /// <param name="reader">The data reader (used only for schema introspection if needed).</param>
    /// <param name="mappedSchema">The Arrow schema describing the columns to consume.</param>
    /// <param name="consumerFactory">
    /// Optional factory for creating per-column consumers. When null, <see cref="AdoConsumerFactory.Create"/>
    /// is used. Inject a custom factory to handle provider-specific type quirks
    /// (e.g. a Guid-returning column mapped to BinaryType).
    /// </param>
    public CompositeAdoConsumer(DbDataReader reader, Schema mappedSchema,
        Func<IArrowType, int, IAdoConsumer>? consumerFactory = null)
    {
        _schema = mappedSchema;
        _consumers = new IAdoConsumer[_schema.FieldsList.Count];

        var factory = consumerFactory ?? AdoConsumerFactory.Create;
        for (int i = 0; i < _consumers.Length; i++)
        {
            var field = _schema.GetFieldByIndex(i);
            _consumers[i] = factory(field.DataType, i);
        }
    }

    /// <param name="reader">The reader, on the row to consume.</param>
    /// <param name="record">One-based position of the row, for the fault of a value that does not fit.</param>
    public void ConsumeRow(DbDataReader reader, long record)
    {
        int i = 0;
        try
        {
            for (; i < _consumers.Length; i++)
            {
                _consumers[i].Consume(reader);
            }
        }
        catch (Exception fault) when (ArrowValueException.IsValueFault(fault))
        {
            var field = _schema.GetFieldByIndex(i);
            throw new ArrowValueException(field.Name, field.DataType, fault.GetType().Name, record);
        }
    }

    /// <summary>Approximate size, in bytes, of the rows buffered so far across all columns.</summary>
    public long EstimatedByteSize
    {
        get
        {
            long total = 0;
            for (int i = 0; i < _consumers.Length; i++)
                total += _consumers[i].EstimatedByteSize;
            return total;
        }
    }

    /// <summary>
    /// Builds the batch of the rows consumed so far, then resets every consumer for the next batch. The
    /// consumers keep their builders, and the capacity those reached: an Arrow builder copies its contents
    /// into buffers the array owns, so the batch returned shares no memory with what is consumed next.
    /// </summary>
    public RecordBatch BuildBatchAndReset(int rowCount)
    {
        var arrays = new IArrowArray[_consumers.Length];
        for (int i = 0; i < _consumers.Length; i++)
        {
            arrays[i] = _consumers[i].BuildArray();
        }
        Reset();
        return new RecordBatch(_schema, arrays, rowCount);
    }

    public void Reset()
    {
        for (int i = 0; i < _consumers.Length; i++)
        {
            _consumers[i].Reset();
        }
    }

    public void Dispose()
    {
        for (int i = 0; i < _consumers.Length; i++)
        {
            _consumers[i].Dispose();
        }
    }
}
