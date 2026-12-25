using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace DtPipe.Core.Infrastructure.Arrow;

/// <summary>
/// A dictionary-encoded column decoded where a reader hands it over, for every reader that produces
/// Arrow itself. The encoding is storage, not meaning, and past this point no step has to know it: a
/// columnar writer has no form for one. Decoding gathers the values at the indices through
/// <see cref="ArrowTake"/>, so a decoded value is the value the dictionary holds. A dictionary nested in a
/// list or a struct stays encoded, and so does one whose values <see cref="ArrowTake.CanTake"/> refuses: a
/// value still reads through it, and a gate answers for the rest.
/// </summary>
public static class ArrowDictionaries
{
    /// <summary>The schema of the decoded batches; <paramref name="schema"/> itself when it holds nothing to decode.</summary>
    public static Schema Decode(Schema schema)
    {
        if (!schema.FieldsList.Any(IsDecoded)) return schema;

        var fields = schema.FieldsList.Select(f => IsDecoded(f)
            ? new Field(f.Name, ((DictionaryType)f.DataType).ValueType, f.IsNullable, f.HasMetadata ? f.Metadata : null)
            : f);
        return new Schema(fields, schema.Metadata);
    }

    /// <summary>
    /// <paramref name="batch"/> under <paramref name="decoded"/>, the schema <see cref="Decode(Schema)"/>
    /// gave for it. Takes ownership of the batch and returns it unchanged when the two schemas are one.
    /// </summary>
    public static RecordBatch Decode(RecordBatch batch, Schema decoded)
    {
        if (ReferenceEquals(batch.Schema, decoded)) return batch;

        using (batch)
        {
            var columns = new IArrowArray[batch.ColumnCount];
            for (var i = 0; i < columns.Length; i++)
            {
                columns[i] = batch.Column(i) is DictionaryArray dictionary && IsDecoded(batch.Schema.GetFieldByIndex(i))
                    ? Flatten(dictionary)
                    : ArrowOwnership.RetainArray(batch.Column(i));
            }
            return new RecordBatch(decoded, columns, batch.Length);
        }
    }

    private static bool IsDecoded(Field field)
        => field.DataType is DictionaryType dictionary && ArrowTake.CanTake(dictionary.ValueType);

    private static IArrowArray Flatten(DictionaryArray dictionary)
    {
        var positions = dictionary.Indices switch
        {
            Int8Array a => Positions(a),
            UInt8Array a => Positions(a),
            Int16Array a => Positions(a),
            UInt16Array a => Positions(a),
            Int32Array a => Positions(a),
            UInt32Array a => Positions(a),
            Int64Array a => Positions(a),
            UInt64Array a => Positions(a),
            var other => throw new NotSupportedException($"A dictionary indexed by {ArrowTypeMap.Spell(other.Data.DataType)} cannot be decoded."),
        };
        return ArrowTake.Take(dictionary.Dictionary, positions);
    }

    // Each row's position in the dictionary, and -1 for a null row, which ArrowTake reads as a null.
    private static int[] Positions<T>(PrimitiveArray<T> indices) where T : struct, System.Numerics.IBinaryInteger<T>
    {
        var values = indices.Values;
        var positions = new int[indices.Length];
        for (var row = 0; row < positions.Length; row++)
            positions[row] = indices.IsNull(row) ? -1 : int.CreateChecked(values[row]);
        return positions;
    }
}
