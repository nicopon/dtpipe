using DtPipe.Adapters.Common;
using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure.DuckDb;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Models;
using DuckDB.NET.Native;
using Microsoft.Extensions.Logging;
using DuckTypes = DuckDB.NET.Native.NativeMethods.LogicalType;

namespace DtPipe.Adapters.DuckDB;

/// <summary>The source column that fills a column of the target, and what the refusal of a value it sends says:
/// one of a type the writer does not convert, one the conversion would round or cut.</summary>
internal sealed record DuckDbColumnSource(int Ordinal, string Name, string NotConverted, string NotKept);

/// <summary>
/// One column of a DuckDB table being written. Its source's cells reach DuckDB by one of three roads, chosen on
/// the Arrow type of the source's array:
/// <list type="bullet">
/// <item>as they are, their buffers handed over, when DuckDB reads that type as the column's own or as one
/// it casts to it with no value changed (<see cref="Carries"/>), each cell within what the type holds
/// (<see cref="HeldCells.Require"/>);</item>
/// <item>counted in microseconds, for a timestamp of another unit into a column that counts in them
/// (<see cref="DuckDbHeldCells.InMicroseconds"/>);</item>
/// <item>rebuilt one by one in the column's type otherwise (<see cref="DuckDbCellForm"/>).</item>
/// </list>
/// No other cast is left to DuckDB, which rounds without saying so. A cell no road carries is refused naming
/// the column.
/// </summary>
internal sealed class DuckDbTargetColumn : IDisposable
{
    private enum Road { AsTheyAre, InMicroseconds, Rebuilt }

    private static readonly Field Nulls = new("null", NullType.Default, true);

    private readonly DuckDBNativeConnection _connection;
    private readonly DuckDBLogicalType _type;
    private readonly DuckDbColumnSource? _source;
    private readonly DuckDbCellForm? _form;
    private readonly ILogger _logger;

    // The road, chosen for this field and kept while the batches bring the same one.
    private Field? _field;
    private Field? _announced;
    private IArrowType? _sent;
    private Road _road;
    private DuckDbArrowColumn? _handed;
    private Func<object, object>? _convert;

    /// <summary>
    /// The column <paramref name="target"/>, filled by <paramref name="source"/>, or by nulls when there is none.
    /// Takes ownership of <paramref name="type"/>, its DuckDB type.
    /// </summary>
    /// <exception cref="InvalidOperationException">No value of a source is written to a column of this type.</exception>
    public DuckDbTargetColumn(DuckDBNativeConnection connection, DuckDBLogicalType type, TargetColumnInfo target, DuckDbColumnSource? source, ILogger logger)
    {
        _connection = connection;
        _type = type;
        _source = source;
        _logger = logger;
        if (source is null) return;

        _form = DuckDbCellForm.Of(type, source.Name);
        if (IsUnwritable(type))
        {
            type.Dispose();
            throw new InvalidOperationException(
                $"Column '{target.Name}' is {target.NativeType}, which the DuckDB appender cannot write: " +
                "write to a column of another type.");
        }
    }

    /// <summary>The DuckDB type of the cells <see cref="Fill"/> references, once <see cref="Read"/> chose the road.</summary>
    public DuckDBLogicalType HandedType => _handed!.LogicalType;

    /// <summary>Chooses the road of the cells of <paramref name="batch"/>.</summary>
    public void Read(RecordBatch batch)
    {
        var field = _source is null ? Nulls : FieldOf(batch, _source.Ordinal);
        if (ReferenceEquals(field, _field)) return;

        _handed?.Dispose();
        _handed = null;
        _field = null;

        _road = InMicroseconds(field) is { } counted && Opens(counted) ? Road.InMicroseconds
            : DuckDbHeldCells.Covers(field.DataType) && Opens(field) ? Road.AsTheyAre
            : Road.Rebuilt;
        if (_road == Road.Rebuilt)
        {
            _handed = new DuckDbArrowColumn(_connection, _form?.Field ?? Nulls, _logger);
            _convert = _form?.From(ArrowTypeMap.GetClrTypeFromField(field));
        }

        _field = field;
        if (_source is not null) _logger.LogDebug("DuckDB column {Column}: cells {Road}", _source.Name, _road);
    }

    // What the array is, which the schema may not say: a step may announce a column as another type than it passes
    // on, and DuckDB reads the buffers by the type it is given.
    private Field FieldOf(RecordBatch batch, int ordinal)
    {
        var (announced, sent) = (batch.Schema.GetFieldByIndex(ordinal), batch.Column(ordinal).Data.DataType);
        if (ReferenceEquals(announced, _announced) && ReferenceEquals(sent, _sent)) return _field ?? announced;
        (_announced, _sent) = (announced, sent);

        if (ReferenceEquals(sent, announced.DataType)) return announced;
        var type = ArrowTypeSignature.Of(sent);
        if (type == ArrowTypeSignature.Of(announced.DataType)) return announced;
        return _field is not null && type == ArrowTypeSignature.Of(_field.DataType) ? _field : new Field(announced.Name, sent, announced.IsNullable);
    }

    // Opens the hand-over of cells under this field, when the column takes what DuckDB reads there.
    private bool Opens(Field field)
    {
        var handed = new DuckDbArrowColumn(_connection, field, _logger);
        if (Carries(handed.LogicalType, _type))
        {
            _handed = handed;
            return true;
        }
        handed.Dispose();
        return false;
    }

    private static Field? InMicroseconds(Field field)
        => field.DataType is TimestampType { Unit: not TimeUnit.Microsecond } moments
            ? new Field(field.Name, new TimestampType(TimeUnit.Microsecond, moments.Timezone), field.IsNullable)
            : null;

    /// <summary>
    /// Makes the vector <paramref name="index"/> of <paramref name="chunk"/> hold the column's cells of
    /// <paramref name="rows"/>, which stay the caller's.
    /// </summary>
    public void Fill(DuckDBDataChunk chunk, int index, RecordBatch rows)
    {
        if (!_handed!.TryReference(Cells(rows), chunk.DangerousGetHandle(), (ulong)index, out var error))
            throw new InvalidOperationException($"Column '{_source?.Name}': DuckDB refused its cells: {error}");
    }

    private IArrowArray Cells(RecordBatch rows)
    {
        if (_source is null) return new NullArray(rows.Length);

        var cells = rows.Column(_source.Ordinal);
        switch (_road)
        {
            case Road.Rebuilt:
                return Rebuild(cells);
            case Road.InMicroseconds:
                return DuckDbHeldCells.InMicroseconds((TimestampArray)cells, _source.Name);
            default:
                HeldCells.Require(cells, _source.Name, DuckDbHeldCells.Leaf);
                RequireArrayLength(cells);
                return ArrowOwnership.RetainArray(cells);
        }
    }

    private IArrowArray Rebuild(IArrowArray cells)
    {
        var read = ArrowTypeMap.CompileValueReader(cells, _field!);
        var rebuilt = _form is null ? null : ArrowTypeMap.CompileAppender(_form.Field);
        rebuilt?.Reserve(cells.Length);

        for (var row = 0; row < cells.Length; row++)
        {
            if (ValueOf(read, row) is not { } value) rebuilt?.AppendNull();
            else if (rebuilt is null) throw NotConverted();
            else Append(rebuilt, value);
        }
        return rebuilt?.Build() ?? new NullArray(cells.Length);
    }

    // The reading names the element of a list and not its column, and .NET's own fault quotes the value.
    private object? ValueOf(Func<int, object?> read, int row)
    {
        try { return read(row); }
        catch (ArrowValueException ex) { throw new ArrowValueException(_source!.Name, ex.ArrowType, ex.CauseTypeName); }
        catch (Exception ex) when (ArrowValueException.IsValueFault(ex)) { throw new ArrowValueException(_source!.Name, _field!.DataType, ex.GetType().Name); }
    }

    private void Append(ArrowAppender rebuilt, object value)
    {
        try { rebuilt.Append(_convert!(value)); }
        catch (OverflowException ex) { throw NotHeld(ex); }
        catch (DuckDbCellForm.LossException) { throw new InvalidOperationException(_source!.NotKept); }
        catch (InvalidCastException) { throw NotConverted(); }
        // Not chained: the engine words the cause it finds in the chain, and this one knows only the cell's form.
        catch (ArrowValueException ex) { throw ex.CauseTypeName == nameof(OverflowException) ? NotHeld() : NotConverted(); }
    }

    // A list goes to an ARRAY as it is, and DuckDB refuses one of another length without naming the column.
    private void RequireArrayLength(IArrowArray cells)
    {
        if (cells is not ListArray lists || DuckTypes.DuckDBGetTypeId(_type) != DuckDBType.Array) return;

        var length = DuckTypes.DuckDBArrayVectorGetSize(_type);
        for (var row = 0; row < lists.Length; row++)
            if (lists.IsValid(row) && lists.GetValueLength(row) != length)
                throw NotHeld();
    }

    private InvalidOperationException NotHeld(Exception? cause = null)
        => new($"Column '{_source!.Name}' cannot hold a value of the source.", cause);

    private InvalidOperationException NotConverted() => new(_source!.NotConverted);

    /// <summary>
    /// Whether DuckDB takes a column that reads as <paramref name="source"/> into one of <paramref name="column"/>
    /// with every value kept: one of the same type, a column of nulls, a LIST and an ARRAY of the same elements.
    /// </summary>
    private static bool Carries(DuckDBLogicalType source, DuckDBLogicalType column)
        => (DuckTypes.DuckDBGetTypeId(source), DuckTypes.DuckDBGetTypeId(column)) switch
        {
            (DuckDBType.SqlNull, _) => true,
            (DuckDBType.List, DuckDBType.Array) or (DuckDBType.Array, DuckDBType.List) => SameElements(source, column),
            _ => IsSame(source, column)
        };

    private static bool IsSame(DuckDBLogicalType source, DuckDBLogicalType column)
    {
        var type = DuckTypes.DuckDBGetTypeId(source);
        return type == DuckTypes.DuckDBGetTypeId(column) && type switch
        {
            DuckDBType.Decimal => DuckTypes.DuckDBDecimalWidth(source) == DuckTypes.DuckDBDecimalWidth(column)
                                  && DuckTypes.DuckDBDecimalScale(source) == DuckTypes.DuckDBDecimalScale(column),
            DuckDBType.List => SameElements(source, column),
            DuckDBType.Array => DuckTypes.DuckDBArrayVectorGetSize(source) == DuckTypes.DuckDBArrayVectorGetSize(column) && SameElements(source, column),
            // Its number alone does not tell such a type from another of the kind.
            DuckDBType.Enum or DuckDBType.Struct or DuckDBType.Map or DuckDBType.Union or DuckDBType.Invalid => false,
            _ => true
        };
    }

    private static bool SameElements(DuckDBLogicalType source, DuckDBLogicalType column)
    {
        using var sent = DuckDbCellForm.ElementOf(source);
        using var held = DuckDbCellForm.ElementOf(column);
        return IsSame(sent, held);
    }

    // A composite, and a list of composites, of lists or of bytes: no source column is taken for one
    // (DuckDbColumns.ListElementOf), so the run ends before it reads a row.
    private static bool IsUnwritable(DuckDBLogicalType type)
    {
        if (DuckTypes.DuckDBGetTypeId(type) is not (DuckDBType.List or DuckDBType.Array)) return IsComposite(type);

        using var element = DuckDbCellForm.ElementOf(type);
        return IsComposite(element) || DuckTypes.DuckDBGetTypeId(element) is DuckDBType.List or DuckDBType.Array or DuckDBType.Blob;
    }

    private static bool IsComposite(DuckDBLogicalType type)
        => DuckTypes.DuckDBGetTypeId(type) is DuckDBType.Struct or DuckDBType.Map or DuckDBType.Union;

    public void Dispose()
    {
        _handed?.Dispose();
        _type.Dispose();
    }
}
