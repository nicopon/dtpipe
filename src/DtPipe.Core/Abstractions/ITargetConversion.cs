using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Models;

namespace DtPipe.Core.Abstractions;

/// <summary>
/// A writer whose batches become its target's columns before it writes any. The run and a sample ask it the same
/// conversion, so a sample refuses the value the run would refuse.
/// </summary>
public interface ITargetConversion
{
    /// <summary>The conversion of the batches of <paramref name="columns"/> into <paramref name="target"/> as it stands. It reads and writes nothing.</summary>
    IBatchConversion Into(IReadOnlyList<PipeColumnInfo> columns, TargetSchemaInfo target);

    /// <summary>
    /// What the conversion does of the values of <paramref name="column"/> in <paramref name="target"/>, said off the two types
    /// before any value is read. Null from a writer that does not say, whose columns are then compared by their types alone.
    /// </summary>
    ColumnConversion? Judge(PipeColumnInfo column, TargetColumnInfo target) => null;
}

/// <summary>What a writer's conversion does of the values of one type in a column of another.</summary>
public enum ColumnConversion
{
    /// <summary>It has none: the first value that is not null stops the run.</summary>
    None,

    /// <summary>It judges each value: one the column would not give back stops the run.</summary>
    ByValue,

    /// <summary>The column keeps every value of the type.</summary>
    Whole
}

/// <summary>Reads a batch as the columns of a target.</summary>
public interface IBatchConversion
{
    /// <summary>
    /// The target's columns, read off <paramref name="batch"/>, which stays the caller's and must outlive them. A value its
    /// column does not keep is refused when it is read, naming the column.
    /// </summary>
    IReadOnlyList<TargetCells> Read(RecordBatch batch);
}

/// <summary>The cells of one column of a target, in the type the column holds.</summary>
/// <param name="Array">The source's array.</param>
/// <param name="Field">What the cells of <paramref name="Array"/> are.</param>
/// <param name="Converted">The reading of a cell in the column's type; null when the array's cells are of that type as they are.</param>
public readonly record struct TargetCells(IArrowArray Array, Field Field, Func<int, object?>? Converted)
{
    /// <summary>The reading of a cell in the column's type, null for a null.</summary>
    public Func<int, object?> Reader() => Converted ?? ArrowTypeMap.CompileValueReader(Array, Field);
}
