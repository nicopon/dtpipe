using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;

namespace DtPipe.Adapters.Parquet;

/// <summary>
/// An array under another type: the same buffers read under another description, or the same values appended into
/// another column. Neither copies a buffer a description can change, and both take the array they are given.
/// </summary>
internal static class ParquetArrays
{
    /// <summary>
    /// <paramref name="type"/> with each child field replaced by <paramref name="child"/> of it, at the first level only
    /// (the callback recurses by calling back); <paramref name="type"/> itself when no child changes.
    /// </summary>
    public static IArrowType With(IArrowType type, Func<Field, Field> child)
    {
        switch (type)
        {
            case MapType map:
                {
                    var (key, value) = (child(map.KeyField), child(map.ValueField));
                    return ReferenceEquals(key, map.KeyField) && ReferenceEquals(value, map.ValueField)
                        ? type
                        : new MapType(key, value);
                }
            case ListType list:
                {
                    var item = child(list.ValueField);
                    return ReferenceEquals(item, list.ValueField) ? type : new ListType(item);
                }
            case FixedSizeListType list:
                {
                    var item = child(list.ValueField);
                    return ReferenceEquals(item, list.ValueField) ? type : new FixedSizeListType(item, list.ListSize);
                }
            case StructType structure:
                {
                    var fields = structure.Fields.Select(child).ToList();
                    return fields.Zip(structure.Fields).All(pair => ReferenceEquals(pair.First, pair.Second)) ? type : new StructType(fields);
                }
            default:
                return type;
        }
    }

    /// <summary>
    /// <paramref name="array"/> read as <paramref name="type"/>, its children included, over the same buffers: the layouts
    /// of the two types are the same. The result and <paramref name="array"/> share their handles, so only one of them is disposed.
    /// </summary>
    public static IArrowArray Retyped(IArrowArray array, IArrowType type)
        => ArrowArrayFactory.BuildArray(Retyped(array.Data, type));

    private static ArrayData Retyped(ArrayData data, IArrowType type)
    {
        ArrayData[] children = type switch
        {
            // A map's one child is its entries, a struct of its key and its value.
            MapType map => [Retyped(data.Children[0], map.KeyValueType)],
            ListType list => [Retyped(data.Children[0], list.ValueDataType)],
            FixedSizeListType list => [Retyped(data.Children[0], list.ValueDataType)],
            StructType structure => structure.Fields.Select((field, i) => Retyped(data.Children[i], field.DataType)).ToArray(),
            _ => []
        };
        return new ArrayData(type, data.Length, data.NullCount, data.Offset, data.Buffers, children.Length == 0 ? null : children);
    }

    /// <summary>
    /// <paramref name="array"/>, stored as <paramref name="from"/>, rebuilt into a column of <paramref name="to"/> by reading
    /// each cell and appending it, which refuses a value the new column does not hold. The old array is disposed.
    /// </summary>
    /// <exception cref="Apache.Arrow.Serialization.ArrowValueException">A cell does not fit the new column.</exception>
    public static IArrowArray Rebuilt(IArrowArray array, Field from, Field to)
    {
        var rebuilt = Rebuild(array, from, to);
        array.Dispose();
        return rebuilt;
    }

    /// <summary>
    /// <see cref="Rebuilt"/> without disposing <paramref name="array"/>, for a caller that does not own it.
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
