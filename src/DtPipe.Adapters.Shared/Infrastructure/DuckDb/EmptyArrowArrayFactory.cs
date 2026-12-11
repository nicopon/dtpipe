using Apache.Arrow;
using Apache.Arrow.Types;

namespace DtPipe.Adapters.Shared.Infrastructure.DuckDb;

/// <summary>
/// Builds 0-row Arrow arrays, off which <see cref="DuckDbArrowColumn"/> resolves a field's DuckDB type before
/// any data comes.
/// </summary>
internal static class EmptyArrowArrayFactory
{
    // A buffer is owned by the array built on it, and the caller disposes that array: one shared across
    // calls would be freed by the first.
    private static ArrowBuffer ZeroInt32Buffer() => new ArrowBuffer.Builder<int>(1).Append(0).Build();
    private static ArrowBuffer ZeroInt64Buffer() => new ArrowBuffer.Builder<long>(1).Append(0).Build();

    public static IArrowArray CreateEmpty(IArrowType type)
    {
        switch (type)
        {
            case NullType:
                return new NullArray(0);
            case StringType:
                return new StringArray.Builder().Build();
            case BinaryType:
                return new BinaryArray.Builder().Build();
            case LargeStringType:
            case LargeBinaryType:
                return global::Apache.Arrow.ArrowArrayFactory.BuildArray(
                    new ArrayData(type, 0, 0, 0, [ArrowBuffer.Empty, ZeroInt64Buffer(), ArrowBuffer.Empty]));
            case StringViewType:
                return new StringViewArray.Builder().Build();
            case BinaryViewType:
                return new BinaryViewArray.Builder().Build();
            case ListType lt:
                return new ListArray(lt, 0, ZeroInt32Buffer(), CreateEmpty(lt.ValueDataType), ArrowBuffer.Empty);
            case LargeListType llt:
                return new LargeListArray(llt, 0, ZeroInt64Buffer(), CreateEmpty(llt.ValueDataType), ArrowBuffer.Empty);
            case FixedSizeListType fsl:
                return new FixedSizeListArray(fsl, 0, CreateEmpty(fsl.ValueDataType), ArrowBuffer.Empty);
            case ListViewType lvt:
                return global::Apache.Arrow.ArrowArrayFactory.BuildArray(
                    new ArrayData(lvt, 0, 0, 0, [ArrowBuffer.Empty, ArrowBuffer.Empty, ArrowBuffer.Empty], [CreateEmpty(lvt.ValueDataType).Data]));
            case LargeListViewType llvt:
                return global::Apache.Arrow.ArrowArrayFactory.BuildArray(
                    new ArrayData(llvt, 0, 0, 0, [ArrowBuffer.Empty, ArrowBuffer.Empty, ArrowBuffer.Empty], [CreateEmpty(llvt.ValueDataType).Data]));
            case StructType st:
                return new StructArray(st, 0, st.Fields.Select(f => CreateEmpty(f.DataType)).ToArray(), ArrowBuffer.Empty);
            case MapType mt:
                return new MapArray(mt, 0, ZeroInt32Buffer(), CreateEmpty(mt.Fields[0].DataType), ArrowBuffer.Empty);
            case DictionaryType dt:
                return new DictionaryArray(dt, CreateEmpty(dt.IndexType), CreateEmpty(dt.ValueType));
            case RunEndEncodedType ree:
                return new RunEndEncodedArray(CreateEmpty(ree.RunEndsDataType), CreateEmpty(ree.ValuesDataType));
            case UnionType ut:
                return global::Apache.Arrow.ArrowArrayFactory.BuildArray(
                    new ArrayData(
                        ut, 0, 0, 0,
                        ut.Mode == UnionMode.Dense ? [ArrowBuffer.Empty, ArrowBuffer.Empty] : [ArrowBuffer.Empty],
                        ut.Fields.Select(f => CreateEmpty(f.DataType).Data).ToArray()));
            default:
                return global::Apache.Arrow.ArrowArrayFactory.BuildArray(
                    new ArrayData(type, 0, 0, 0, [ArrowBuffer.Empty, ArrowBuffer.Empty]));
        }
    }
}
