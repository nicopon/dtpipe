using Apache.Arrow;
using Apache.Arrow.Types;

namespace DtPipe.Core.Infrastructure.Arrow;

/// <summary>An array read under another description of the same layout, its nullability or its names at any depth, no value copied.</summary>
public static class ArrowRetype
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
                        : new MapType(key, value, map.KeySorted);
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

    /// <summary><paramref name="field"/> with every cell it holds, at any depth, declared nullable; the key of a map is never null, in every map.</summary>
    public static Field Nullable(Field field)
    {
        var type = field.DataType is MapType map
            ? new MapType(map.KeyField, Nullable(map.ValueField), map.KeySorted)
            : With(field.DataType, Nullable);
        return new Field(field.Name, type, nullable: true, field.HasMetadata ? field.Metadata : null);
    }

    /// <summary>
    /// <paramref name="array"/> read as <paramref name="type"/>, its children included, over the same buffers: the layouts
    /// of the two types are the same. The result and <paramref name="array"/> share their handles, so only one of them is disposed.
    /// </summary>
    public static IArrowArray Retyped(IArrowArray array, IArrowType type)
        => ArrowArrayFactory.BuildArray(Retyped(array.Data, type, (cells, _) => cells.Buffers));

    /// <summary><paramref name="data"/> read as <paramref name="type"/>, each level over the buffers <paramref name="buffers"/> gives for it.</summary>
    public static ArrayData Retyped(ArrayData data, IArrowType type, Func<ArrayData, IArrowType, ArrowBuffer[]> buffers)
    {
        var children = type switch
        {
            // A map's one child is its entries, a struct of its key and its value.
            MapType map => new[] { Retyped(data.Children[0], map.KeyValueType, buffers) },
            ListType list => [Retyped(data.Children[0], list.ValueDataType, buffers)],
            FixedSizeListType list => [Retyped(data.Children[0], list.ValueDataType, buffers)],
            StructType structure => structure.Fields.Select((field, i) => Retyped(data.Children[i], field.DataType, buffers)).ToArray(),
            // A layout this method does not walk into keeps what is below it.
            _ => data.Children
        };
        return new ArrayData(type, data.Length, data.NullCount, data.Offset, buffers(data, type), children, data.Dictionary);
    }
}
