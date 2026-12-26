using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;

namespace DtPipe.Adapters.Common;

/// <summary>The one difference a batch may have from the columns a run announced.</summary>
internal static class AnnouncedColumn
{
    /// <summary>
    /// Whether a column that arrives as <paramref name="received"/>, another field than the one announced, still goes into
    /// the column <paramref name="announced"/> fixed: a decimal of another width, or a timestamp of another unit with a zone
    /// where the announced one has one. A <c>--merge</c> hands on each branch's batches under their own fields, the engine
    /// having refused a value the column would not keep.
    /// </summary>
    public static bool Takes(Field announced, Field received)
    {
        if (ReferenceEquals(announced, received)) return false;
        if (announced.DataType is TimestampType a && received.DataType is TimestampType b)
            return string.IsNullOrEmpty(a.Timezone) == string.IsNullOrEmpty(b.Timezone);

        return ArrowTypeMap.DecimalShape(announced.DataType) is not null && ArrowTypeMap.DecimalShape(received.DataType) is not null;
    }
}
