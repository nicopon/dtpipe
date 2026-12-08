using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace DtPipe.Tests.Shared;

/// <summary>
/// The invariant every batch a reader produces holds: each column's array is of the type its field
/// announces, and as long as the batch. Linked into every test project that reads a source into Arrow.
/// </summary>
internal static class ArrowBatchAssert
{
    /// <summary>
    /// Asserts that each column of <paramref name="batch"/> is as long as the batch and that its array is of the type
    /// its field announces.
    /// </summary>
    public static void AssertBatchMatchesSchema(RecordBatch batch)
    {
        for (var i = 0; i < batch.ColumnCount; i++)
        {
            var field = batch.Schema.GetFieldByIndex(i);
            var array = batch.Column(i);

            Assert.True(
                Describe(field.DataType) == Describe(array.Data.DataType),
                $"Column '{field.Name}': the field announces {Describe(field.DataType)}, the array holds {Describe(array.Data.DataType)}.");
            Assert.True(
                array.Length == batch.Length,
                $"Column '{field.Name}': the array holds {array.Length} values, the batch {batch.Length} rows.");
        }
    }

    /// <summary>A type with every parameter that changes what a value means: unit, zone, width, scale, children.</summary>
    private static string Describe(IArrowType type) => type switch
    {
        TimestampType t => $"timestamp[{t.Unit}, {t.Timezone ?? "none"}]",
        Time32Type t => $"time32[{t.Unit}]",
        Time64Type t => $"time64[{t.Unit}]",
        DurationType t => $"duration[{t.Unit}]",
        Decimal32Type t => $"decimal32({t.Precision}, {t.Scale})",
        Decimal64Type t => $"decimal64({t.Precision}, {t.Scale})",
        Decimal128Type t => $"decimal128({t.Precision}, {t.Scale})",
        Decimal256Type t => $"decimal256({t.Precision}, {t.Scale})",
        FixedSizeBinaryType t => $"fixed_size_binary[{t.ByteWidth.ToString(CultureInfo.InvariantCulture)}]",
        NestedType t => $"{t.Name}<{string.Join(", ", t.Fields.Select(f => $"{f.Name}: {Describe(f.DataType)}"))}>",
        _ => type.Name,
    };
}
