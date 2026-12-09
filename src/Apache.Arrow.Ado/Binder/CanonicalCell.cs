using System;
using System.Data.Common;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;

namespace Apache.Arrow.Ado.Binder;

/// <summary>
/// A cell as <see cref="ArrowTypeMap.CompileValueReader"/> reads it, the value <see cref="RecordBatchDataReader"/>
/// hands over for it: a binder that reads its cells here holds no rule of its own for its type. The reader is
/// compiled once for each array the binder walks, and dropped with the binder; a binder that holds one walks
/// one column at a time, never from two threads.
/// </summary>
internal sealed class CanonicalCell
{
    private IArrowArray? _array;
    private Func<int, object?>? _read;

    /// <summary>
    /// The value of a cell the caller knows is not null. A cell the reading refuses is refused naming
    /// <paramref name="parameter"/>, the one name of its column a binder knows.
    /// </summary>
    /// <exception cref="ArrowValueException">The reading refuses the cell.</exception>
    public object Read(IArrowArray array, int row, DbParameter parameter)
    {
        if (!ReferenceEquals(array, _array))
        {
            _read = ArrowTypeMap.CompileValueReader(array, new Field(string.Empty, array.Data.DataType, nullable: true));
            _array = array;
        }

        try
        {
            return _read!(row)!;
        }
        catch (ArrowValueException fault)
        {
            throw new ArrowValueException(parameter.ParameterName, fault.ArrowType, fault.CauseTypeName);
        }
    }

    /// <summary>Lets go of the last array walked.</summary>
    public void Release()
    {
        _array = null;
        _read = null;
    }
}
