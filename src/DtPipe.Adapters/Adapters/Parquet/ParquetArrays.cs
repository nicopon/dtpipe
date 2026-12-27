using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;

namespace DtPipe.Adapters.Parquet;

/// <summary>
/// The values of an array appended into a column of another type, where <see cref="DtPipe.Core.Infrastructure.Arrow.ArrowRetype"/>
/// cannot read its buffers under it.
/// </summary>
internal static class ParquetArrays
{
    /// <summary>
    /// <paramref name="array"/>, stored as <paramref name="from"/>, rebuilt into a column of <paramref name="to"/> by reading
    /// each cell and appending it, which refuses a value the new column does not hold. The caller keeps the old array.
    /// </summary>
    /// <exception cref="Apache.Arrow.Serialization.ArrowValueException">A cell does not fit the new column.</exception>
    public static IArrowArray Rebuild(IArrowArray array, Field from, Field to)
    {
        var read = ArrowTypeMap.CompileValueReader(array, from);
        var appender = ArrowTypeMap.CompileAppender(to);
        appender.Reserve(array.Length);
        for (var row = 0; row < array.Length; row++) appender.Append(read(row));
        return appender.Build();
    }
}
