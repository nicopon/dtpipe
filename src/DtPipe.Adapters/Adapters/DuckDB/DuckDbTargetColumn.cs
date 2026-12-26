using DtPipe.Adapters.Common;
using Apache.Arrow;
using DtPipe.Adapters.Shared.Infrastructure;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure.DuckDb;
using DtPipe.Core.Infrastructure.Arrow;
using DuckDB.NET.Native;
using Microsoft.Extensions.Logging;
using DuckTypes = DuckDB.NET.Native.NativeMethods.LogicalType;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// One column of a DuckDB table being written. Its source's cells reach DuckDB by one of two roads, chosen on
/// the Arrow type of the source's array:
/// <list type="bullet">
/// <item>as they are, their buffers handed over, when DuckDB reads that type as the column's own or as one
/// it casts to it with no value changed (<see cref="Carries"/>), each cell within what the type holds
/// (<see cref="HeldCells.Require"/>);</item>
/// <item>rebuilt one by one otherwise, in the column's form (<see cref="DuckDbCellForm"/>), from the cells the shared
/// conversion reads (<see cref="TargetConversion.Reading"/>).</item>
/// </list>
/// No other cast is left to DuckDB, which rounds without saying so. A cell no road carries is refused naming
/// the column.
/// </summary>
internal sealed class DuckDbTargetColumn : IDisposable
{
    private enum Road { AsTheyAre, Rebuilt }

    private static readonly Field Nulls = new("null", NullType.Default, true);

    private readonly DuckDBNativeConnection _connection;
    private readonly DuckDBLogicalType _type;
    private readonly TargetConversion.Column? _source;
    private readonly DuckDbCellForm? _form;
    private readonly ILogger _logger;

    // The road, chosen for this field and kept while the batches bring the same one.
    private Field? _field;
    private Field? _announced;
    private IArrowType? _sent;
    private Road _road;
    private DuckDbArrowColumn? _handed;
    private Func<IArrowArray, Field, long, Func<int, object?>>? _cells;
    private long _records;

    /// <summary>
    /// The column <paramref name="source"/> fills, its cells rebuilt in <paramref name="form"/>, or a column of nulls when there is
    /// no source. Takes ownership of <paramref name="type"/>, its DuckDB type.
    /// </summary>
    public DuckDbTargetColumn(DuckDBNativeConnection connection, DuckDBLogicalType type, TargetConversion.Column? source, DuckDbCellForm? form, ILogger logger)
    {
        _connection = connection;
        _type = type;
        _source = source;
        _form = form;
        _logger = logger;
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

        _road = DuckDbHeldCells.Covers(field.DataType) && Opens(field) ? Road.AsTheyAre : Road.Rebuilt;
        if (_road == Road.Rebuilt)
        {
            _handed = new DuckDbArrowColumn(_connection, _form?.Field ?? Nulls, _logger);
            _cells = _source is null ? null : TargetConversion.Reading(field, _source);
        }

        _field = field;
        if (_source is not null) _logger.LogDebug("DuckDB column {Column}: cells {Road}", _source.SourceName, _road);
    }

    // What the array is, which the schema may not say: a step may announce a column as another type than it passes
    // on, and DuckDB reads the buffers by the type it is given.
    private Field FieldOf(RecordBatch batch, int ordinal)
    {
        var (announced, sent) = (batch.Schema.GetFieldByIndex(ordinal), batch.Column(ordinal).Data.DataType);
        if (ReferenceEquals(announced, _announced) && ReferenceEquals(sent, _sent)) return _field ?? announced;
        (_announced, _sent) = (announced, sent);

        if (ReferenceEquals(sent, announced.DataType)) return announced;
        if (ArrowTypeEquality.Same(sent, announced.DataType)) return announced;
        return _field is not null && ArrowTypeEquality.Same(sent, _field.DataType) ? _field : new Field(announced.Name, sent, announced.IsNullable);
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

    /// <summary>
    /// Makes the vector <paramref name="index"/> of <paramref name="chunk"/> hold the column's cells of
    /// <paramref name="rows"/>, which stay the caller's.
    /// </summary>
    public void Fill(DuckDBDataChunk chunk, int index, RecordBatch rows)
    {
        if (!_handed!.TryReference(Cells(rows), chunk.DangerousGetHandle(), (ulong)index, out var error))
            throw new InvalidOperationException($"Column '{_source?.SourceName}': DuckDB refused its cells: {error}");
    }

    private IArrowArray Cells(RecordBatch rows)
    {
        if (_source is null) return new NullArray(rows.Length);

        var cells = rows.Column(_source.Ordinal);
        var before = _records;
        _records += cells.Length;
        if (_road == Road.Rebuilt) return Rebuild(cells, before);

        HeldCells.Require(cells, _source.SourceName, DuckDbHeldCells.Leaf);
        RequireArrayLength(cells);
        return ArrowOwnership.RetainArray(cells);
    }

    // A column whose type has no form takes nulls alone: the reading refuses any other cell.
    private IArrowArray Rebuild(IArrowArray cells, long before)
    {
        var read = _cells!(cells, _field!, before);
        var rebuilt = _form is null ? null : ArrowTypeMap.CompileAppender(_form.Field);
        rebuilt?.Reserve(cells.Length);

        for (var row = 0; row < cells.Length; row++)
        {
            if (read(row) is { } value) Append(rebuilt!, value);
            else rebuilt?.AppendNull();
        }
        return rebuilt?.Build() ?? new NullArray(cells.Length);
    }

    // Not chained: the engine words the cause it finds in the chain, and this one knows only the cell's form.
    private void Append(ArrowAppender rebuilt, object value)
    {
        try { rebuilt.Append(value); }
        catch (Exception refusal) when (refusal is OverflowException or ArrowValueException) { throw NotHeld(); }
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

    private InvalidOperationException NotHeld() => new(DuckDbCellForm.NotHeld(_source!));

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

    public void Dispose()
    {
        _handed?.Dispose();
        _type.Dispose();
    }
}
