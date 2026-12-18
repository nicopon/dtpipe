using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Parquet;

/// <summary>
/// How one top-level column of a run is written: the field the column is announced as, the field the file holds it as,
/// and what its cells go through to match. EngineeredWood's types never leave this folder, and a column no file form
/// carries is refused here, before the target exists. Every array goes to the file under the file's type, even one that
/// needs no change: the file's schema is the one its batches carry, names of a list's element included.
/// </summary>
internal sealed class ParquetColumnWriting
{
    private enum How { Retyped, Rebuilt }

    private readonly How _how;
    private readonly Field _received;
    private readonly Field _announced;
    private readonly Field _file;
    private readonly bool _judges;
    private readonly bool _holdsMap;
    private readonly bool _holdsBool8;
    private readonly Action<IArrowArray>? _holds;

    private ParquetColumnWriting(How how, Field received, Field announced, Action<IArrowArray>? holds)
    {
        _how = how;
        _received = received;
        _announced = announced;
        _holds = holds;
        _file = ToFile(announced, announced.Name);
        _judges = HeldCells.Judges(announced.DataType) || Any(announced, IsJudgedLeaf);
        _holdsMap = Any(announced, f => f.DataType is MapType);
        _holdsBool8 = Any(announced, ArrowTypeMap.IsBool8);
    }

    /// <summary>The field of <paramref name="column"/> as the file holds it.</summary>
    public static Field FileField(PipeColumnInfo column)
    {
        var announced = Announced(column);
        return ToFile(announced, announced.Name);
    }

    /// <summary>
    /// Whether the file has a form for <paramref name="field"/>, at any depth: no duration, no column of nulls, no
    /// dictionary, no struct without a field, and below a parent no decimal other than a 128-bit one and no extension
    /// whose reading is not its storage's (a 128-bit integer, a bit string, a time with a zone).
    /// </summary>
    public static bool Writes(Field field) => Writes(field, nested: false);

    private static bool Writes(Field field, bool nested)
    {
        switch (field.DataType)
        {
            case DurationType or Apache.Arrow.Types.NullType or DictionaryType:
                return false;
            case StructType structure:
                return structure.Fields.Count > 0 && structure.Fields.All(f => Writes(f, nested: true));
            case ListType list:
                return Writes(list.ValueField, nested: true);
            case FixedSizeListType list:
                return Writes(list.ValueField, nested: true);
            case MapType map:
                return Writes(map.KeyField, nested: true) && Writes(map.ValueField, nested: true);
            case Decimal32Type or Decimal64Type or Decimal256Type:
                return !nested;
            default:
                return !nested || !IsOpaque(field);
        }
    }

    /// <summary>
    /// The writing of the column <paramref name="column"/> for cells that arrive as <paramref name="received"/>, which is the
    /// field announced when the batch is the one the run announced.
    /// </summary>
    /// <exception cref="ColumnTypeRefusedException">The cells arrive in a form that cannot be rebuilt into the announced column.</exception>
    public static ParquetColumnWriting Of(Field received, PipeColumnInfo column)
    {
        var announced = Announced(column);
        if (SameReading(received, announced))
            return new ParquetColumnWriting(How.Retyped, received, announced, null);

        RefuseRebuild(received, announced);
        return new ParquetColumnWriting(How.Rebuilt, received, announced, JudgeUnits(received, announced));
    }

    /// <summary>
    /// The cells of the column as the file holds them. Nothing of <paramref name="array"/> is taken; what is built here goes
    /// into <paramref name="built"/>, for the caller to dispose once the file has taken the batch.
    /// </summary>
    /// <exception cref="ArrowValueException">A cell does not fit the file's column. It names the column.</exception>
    public IArrowArray Write(IArrowArray array, List<IDisposable> built)
    {
        var cells = array;
        if (_how == How.Rebuilt)
        {
            _holds?.Invoke(array);
            cells = ParquetArrays.Rebuild(array, _received, _announced);
            built.Add(cells);
        }

        if (_judges) HeldCells.Require(cells, _announced.Name, JudgeLeaf);
        if (_holdsMap) RequireKeys(cells, _announced.Name);

        return ArrowArrayFactory.BuildArray(ToFileData(cells.Data, _announced, _file));
    }

    // ---- The announced column, and the file's -------------------------------------------------------------------

    // The column as the rest of the run knows it, but for what the file holds under another form: a text, and a decimal at
    // the width the column declares (the default width when it declares none, or one no 128-bit decimal holds).
    private static Field Announced(PipeColumnInfo column)
    {
        if (column.ClrType == typeof(object) || column.ClrType == typeof(string))
            return new Field(column.Name, StringType.Default, true);

        if (column.Field.DataType is Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type)
        {
            IArrowType decimals = column is { Precision: int p, Scale: int s } && p >= 1 && p <= 38 && s >= 0 && s <= p
                ? new Decimal128Type(p, s)
                : ArrowTypeMap.DefaultDecimalType;
            return new Field(column.Name, decimals, true);
        }

        return column.Field;
    }

    // The field under the type the file holds, nullable whatever the source says: the nullability announced is the source's.
    private static Field ToFile(Field field, string name) => new(name, FileType(field), true);

    private static IArrowType FileType(Field field)
    {
        if (ArrowTypeMap.IsUuid(field)) return GuidType.Default;
        if (ArrowTypeMap.IsBool8(field)) return BooleanType.Default;

        return field.DataType switch
        {
            Date64Type => new TimestampType(TimeUnit.Millisecond, (string?)null),
            TimestampType { Timezone: "" } moments => new TimestampType(moments.Unit, (string?)null),
            ListType list => new ListType(ToFile(list.ValueField, "element")),
            FixedSizeListType list => new FixedSizeListType(ToFile(list.ValueField, "element"), list.ListSize),
            MapType map => new MapType(
                new Field("key", FileType(map.KeyField), false),
                new Field("value", FileType(map.ValueField), true)),
            StructType structure => new StructType(structure.Fields.Select(f => ToFile(f, f.Name)).ToList()),
            _ => field.DataType
        };
    }

    // ---- Cells --------------------------------------------------------------------------------------------------

    // The cells' data under the file's types: the same buffers, but for a bool8, whose bytes are packed into bits.
    private static ArrayData ToFileData(ArrayData data, Field announced, Field file)
    {
        var type = file.DataType;
        if (ArrowTypeMap.IsBool8(announced)) return Bits(data);

        ArrayData[]? children = type switch
        {
            MapType map => [ToFileEntries(data.Children[0], (MapType)announced.DataType, map)],
            ListType list => [ToFileData(data.Children[0], ((ListType)announced.DataType).ValueField, list.ValueField)],
            FixedSizeListType list => [ToFileData(data.Children[0], ((FixedSizeListType)announced.DataType).ValueField, list.ValueField)],
            StructType structure => structure.Fields
                .Select((field, i) => ToFileData(data.Children[i], ((StructType)announced.DataType).Fields[i], field))
                .ToArray(),
            _ => null
        };
        return new ArrayData(type, data.Length, data.NullCount, data.Offset, data.Buffers, children);
    }

    private static ArrayData ToFileEntries(ArrayData entries, MapType announced, MapType file)
        => new(file.KeyValueType, entries.Length, entries.NullCount, entries.Offset, entries.Buffers,
            [ToFileData(entries.Children[0], announced.KeyField, file.KeyField), ToFileData(entries.Children[1], announced.ValueField, file.ValueField)]);

    private static ArrayData Bits(ArrayData bytes)
    {
        var from = bytes.Offset;
        var cells = bytes.Buffers[1].Span;
        var bits = new byte[(from + bytes.Length + 7) / 8];
        for (var i = from; i < from + bytes.Length; i++)
            if (cells[i] != 0) bits[i >> 3] |= (byte)(1 << (i & 7));
        return new ArrayData(BooleanType.Default, bytes.Length, bytes.NullCount, from, [bytes.Buffers[0], new ArrowBuffer(bits)]);
    }

    // ---- What the file would keep as something else --------------------------------------------------------------

    private static bool IsJudgedLeaf(Field field)
        => field.DataType is StringType or TimestampType { Unit: TimeUnit.Second };

    // What only this format judges at a leaf of the walk: a text that is not UTF-8, and a count of seconds the file's
    // milliseconds cannot hold.
    private static void JudgeLeaf(IArrowArray cells, int start, int count, string column)
    {
        switch (cells)
        {
            case StringArray texts:
                HeldCells.RequireUtf8(texts, start, count, column);
                break;
            case TimestampArray { Data.DataType: TimestampType { Unit: TimeUnit.Second } } moments:
                const long limit = long.MaxValue / 1000;
                if (HeldCells.FirstOutside(moments, start, count, -limit, limit) is not null)
                    throw new ArrowValueException(column, moments.Data.DataType, "outside what a millisecond count holds");
                break;
        }
    }

    // A map's key is required in the file, wherever the map stands. A row that is null holds no entry to read.
    private static void RequireKeys(IArrowArray cells, string column)
    {
        switch (cells)
        {
            case MapArray map:
                var keys = map.Keys;
                if (keys.NullCount > 0)
                {
                    var offsets = map.ValueOffsets;
                    for (var row = 0; row < map.Length; row++)
                    {
                        if (map.IsNull(row)) continue;
                        for (var i = offsets[row]; i < offsets[row + 1]; i++)
                            if (keys.IsNull(i)) throw new ArrowValueException(column, map.Data.DataType, "a null key");
                    }
                }
                RequireKeys(keys, column);
                RequireKeys(map.Values, column);
                break;
            case ListArray list:
                RequireKeys(list.Values, column);
                break;
            case FixedSizeListArray list:
                RequireKeys(list.Values, column);
                break;
            case StructArray structure:
                foreach (var field in structure.Fields) RequireKeys(field, column);
                break;
        }
    }

    // ---- A batch whose field is not the one announced ------------------------------------------------------------

    private static bool IsOpaque(Field field)
        => ArrowExtensionInfo.TryRead(field, out var extension) && extension.Is("arrow.opaque");

    private static bool Any(Field field, Func<Field, bool> predicate)
    {
        if (predicate(field)) return true;
        return field.DataType switch
        {
            StructType structure => structure.Fields.Any(f => Any(f, predicate)),
            ListType list => Any(list.ValueField, predicate),
            FixedSizeListType list => Any(list.ValueField, predicate),
            MapType map => Any(map.KeyField, predicate) || Any(map.ValueField, predicate),
            _ => false
        };
    }

    // Whether the cells of one field read as those of the other with no change of buffer, decimal width, unit, zone or reading.
    private static bool SameReading(Field a, Field b)
    {
        if (ArrowTypeMap.IsUuid(a) != ArrowTypeMap.IsUuid(b) || ArrowTypeMap.IsBool8(a) != ArrowTypeMap.IsBool8(b)
            || IsOpaque(a) != IsOpaque(b))
            return false;

        return (a.DataType, b.DataType) switch
        {
            (Decimal32Type x, Decimal32Type y) => x.Precision == y.Precision && x.Scale == y.Scale,
            (Decimal64Type x, Decimal64Type y) => x.Precision == y.Precision && x.Scale == y.Scale,
            (Decimal128Type x, Decimal128Type y) => x.Precision == y.Precision && x.Scale == y.Scale,
            (Decimal256Type x, Decimal256Type y) => x.Precision == y.Precision && x.Scale == y.Scale,
            (TimestampType x, TimestampType y) => x.Unit == y.Unit && string.IsNullOrEmpty(x.Timezone) == string.IsNullOrEmpty(y.Timezone),
            (Time32Type x, Time32Type y) => x.Unit == y.Unit,
            (Time64Type x, Time64Type y) => x.Unit == y.Unit,
            (FixedSizeBinaryType x, FixedSizeBinaryType y) => x.TypeId == y.TypeId && x.ByteWidth == y.ByteWidth,
            (ListType x, ListType y) => SameReading(x.ValueField, y.ValueField),
            (FixedSizeListType x, FixedSizeListType y) => x.ListSize == y.ListSize && SameReading(x.ValueField, y.ValueField),
            (MapType x, MapType y) => SameReading(x.KeyField, y.KeyField) && SameReading(x.ValueField, y.ValueField),
            (StructType x, StructType y) => x.Fields.Count == y.Fields.Count
                && x.Fields.Zip(y.Fields).All(p => p.First.Name == p.Second.Name && SameReading(p.First, p.Second)),
            _ => a.DataType.TypeId == b.DataType.TypeId
        };
    }

    // A rebuild goes cell by cell through the appender, which refuses a value the column does not hold. It cannot tell a
    // column from another where the appender has no form, where field names differ (a field it misses would read as null),
    // or where a unit under a parent does not widen into the column's (a finer one, or a coarser one into nanoseconds),
    // whose cells are judged by no pass of their own.
    private static void RefuseRebuild(Field received, Field announced)
    {
        if (!ArrowTypeMap.HasAppender(announced.DataType))
            throw Refused(received, announced, "has no form a column of another width can be rebuilt into");
        if (Differs(received, announced, nested: false) is { } why)
            throw Refused(received, announced, why);
    }

    private static string? Differs(Field received, Field announced, bool nested)
    {
        switch (received.DataType, announced.DataType)
        {
            case (StructType x, StructType y):
                if (x.Fields.Count != y.Fields.Count || x.Fields.Zip(y.Fields).Any(p => p.First.Name != p.Second.Name))
                    return "has fields of other names than the column's";
                return x.Fields.Zip(y.Fields).Select(p => Differs(p.First, p.Second, nested: true)).FirstOrDefault(why => why is not null);
            case (ListType x, ListType y):
                return Differs(x.ValueField, y.ValueField, nested: true);
            case (TimestampType x, TimestampType y) when nested && x.Unit != y.Unit:
                if (ArrowWidening.Widens(x, y)) return null;
                return Finer(x.Unit, y.Unit) ? "holds a unit finer than the column's, under a parent" : "holds a unit coarser than the column's, under a parent";
            case (Time32Type or Time64Type, Time32Type or Time64Type) when nested && TimeUnitOf(received) != TimeUnitOf(announced):
                return Finer(TimeUnitOf(received), TimeUnitOf(announced)) ? "holds a unit finer than the column's, under a parent" : null;
            default:
                return null;
        }
    }

    private static TimeUnit TimeUnitOf(Field field) => field.DataType switch
    {
        Time32Type t => t.Unit,
        Time64Type t => t.Unit,
        _ => throw new InvalidOperationException()
    };

    private static bool Finer(TimeUnit a, TimeUnit b) => a > b;

    private static ColumnTypeRefusedException Refused(Field received, Field announced, string why)
        => new("parquet", [new ColumnTypeRefusal(received, [announced.DataType], why)],
            $"Parquet cannot write column '{received.Name}' ({ArrowTypeMap.Spell(received.DataType)}) into the column announced as " +
            $"{ArrowTypeMap.Spell(announced.DataType)}: it {why}.");

    // At the first level, a time or a moment goes into a coarser unit only where every count is a whole number of it:
    // the appender cuts what lies below.
    private static Action<IArrowArray>? JudgeUnits(Field received, Field announced)
    {
        var (from, to) = (UnitOf(received.DataType), UnitOf(announced.DataType));
        if (from is not { } source || to is not { } column || source == column) return null;

        return array =>
        {
            for (var row = 0; row < array.Length; row++)
            {
                if (array.IsNull(row)) continue;
                var count = array switch
                {
                    TimestampArray moments => moments.Values[row],
                    Time32Array times => times.Values[row],
                    Time64Array times => times.Values[row],
                    _ => 0L
                };
                if (!TemporalUnits.Holds(count, source, column))
                    throw new ArrowValueException(received.Name, announced.DataType, "a unit finer than the column's");
            }
        };
    }

    private static TimeUnit? UnitOf(IArrowType type) => type switch
    {
        TimestampType t => t.Unit,
        Time32Type t => t.Unit,
        Time64Type t => t.Unit,
        _ => null
    };
}
