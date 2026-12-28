using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Shared.Infrastructure;

/// <summary>
/// The batches of a run read as its target's columns, one per column the target has a place for. A column whose cells are
/// the target's type as they are is its array; any other is read cell by cell through the writers' conversion
/// (<see cref="ColumnConverterFactory"/>), which refuses, naming the record and the column, what the target would not keep.
/// </summary>
/// <remarks>
/// It gives a reading and builds no array: a driver takes values, so an array between the two is written to be read back.
/// A column is judged by the field its batch brings, never by the one announced: a branch of a merge can bring a decimal
/// of another scale. The choice is kept while the batches bring the same schema.
/// </remarks>
public sealed class TargetConversion(IReadOnlyList<TargetConversion.Column> columns) : IBatchConversion
{
    /// <summary>One column of the target and the column of the source that fills it.</summary>
    /// <param name="Ordinal">The ordinal of the source's column.</param>
    /// <param name="SourceName">The name a refusal quotes, as the source spells it.</param>
    /// <param name="Target">What the column holds.</param>
    /// <param name="Keep">
    /// What the engine does to a value of the column's type that the type does not say: it gives the value back, or refuses it
    /// with a <see cref="ValueNotKeptException"/>. Null for a column that keeps every value of its type.
    /// </param>
    /// <param name="Convert">
    /// The conversion of a value of a CLR type into the column's, for an engine whose types the writers' own does not reach (an
    /// enumeration, the elements of a list): it judges every value, so <paramref name="Keep"/> is not asked. Null for the
    /// writers' own.
    /// </param>
    public sealed record Column(
        int Ordinal, string SourceName, TargetColumnInfo Target, Func<object, object>? Keep = null, Func<Type, Func<object, object>>? Convert = null)
    {
        /// <summary>The CLR types <see cref="Keep"/> may refuse a value of, where it leaves some alone; null when it may of any.</summary>
        public Func<Type, bool>? KeepJudges { get; init; }
    }

    /// <summary>Refuses a table that has a place for none of the source's columns, where a record would be written of nulls.</summary>
    public static void RequireAColumn(string table, IReadOnlyCollection<Column> placed, IEnumerable<string> sourceNames)
    {
        if (placed.Count > 0) return;
        throw new InvalidOperationException(
            $"Table {table} has none of the source's columns ({string.Join(", ", sourceNames)}): nothing of a record would be written.");
    }

    private readonly Func<IArrowArray, Field, long, Func<int, object?>>?[] _convert = new Func<IArrowArray, Field, long, Func<int, object?>>?[columns.Count];
    private Schema? _schema;
    private long _records;

    /// <summary>The columns, in the order <see cref="Read"/> gives their cells.</summary>
    public IReadOnlyList<Column> Columns => columns;

    public IReadOnlyList<TargetCells> Read(RecordBatch batch)
    {
        if (!ReferenceEquals(batch.Schema, _schema))
        {
            for (var i = 0; i < _convert.Length; i++) _convert[i] = Reading(batch.Schema.GetFieldByIndex(columns[i].Ordinal), columns[i]);
            _schema = batch.Schema;
        }

        var cells = new TargetCells[_convert.Length];
        for (var i = 0; i < cells.Length; i++)
        {
            var array = batch.Column(columns[i].Ordinal);
            var field = batch.Schema.GetFieldByIndex(columns[i].Ordinal);
            cells[i] = new TargetCells(array, field, _convert[i]?.Invoke(array, field, _records));
        }
        _records += batch.Length;
        return cells;
    }

    /// <summary>
    /// Whether the cells of <paramref name="sent"/> are the column's as they are: the same type and extension, a decimal the
    /// column's width holds whatever its value, and no digit of a second the column would cut. A target that names no type
    /// takes a value as it comes.
    /// </summary>
    private static bool Passes(Field sent, TargetColumnInfo target)
    {
        if (target.Field is not { } held) return true;
        if (IsDecimal(sent) && IsDecimal(held))
        {
            if (ArrowTypeMap.IsUndeclaredDecimal(held)) return true;
            var (from, into) = (DecimalWidth.OfColumn(sent), DecimalWidth.OfColumn(held));
            return from.Scale <= into.Scale && from.Precision - from.Scale <= into.Precision - into.Scale;
        }

        return ArrowTypeEquality.Same(sent, held, ArrowTypeFacets.ZoneName)
            && !ColumnConverterFactory.JudgesValues(ArrowTypeMapper.GetClrTypeFromField(sent), ArrowTypeMapper.GetClrTypeFromField(held), KeepsOf(target, held));
    }

    /// <summary>
    /// The reading of the cells of an array sent as <paramref name="sent"/> in the type of <paramref name="column"/>, given the
    /// array, its field and the records of the run before it; null when they are of that type as they are.
    /// </summary>
    public static Func<IArrowArray, Field, long, Func<int, object?>>? Reading(Field sent, Column column)
    {
        var spelling = ColumnSpelling.Of(column.Target.NativeType.ToLowerInvariant(), sent);
        if (column.Convert is { } own)
        {
            var into = own(ArrowTypeMapper.GetClrTypeFromField(sent));
            return Cells(v => v is null || v == DBNull.Value ? null : into(v), column.SourceName, spelling);
        }

        if (!column.Target.TakesValues) return Cells(Refusing(column.SourceName, spelling), column.SourceName, spelling);

        var kept = Kept(column);
        if (Passes(sent, column.Target))
            return kept is { } keep ? Cells(v => v is null || v == DBNull.Value ? null : keep(v), column.SourceName, spelling) : null;

        var held = column.Target.Field!;
        var type = ArrowTypeMapper.GetClrTypeFromField(held);
        Func<object?, object?> convert = IsJson(sent, type)
            ? static v => v is null ? null : CompositeCellJson.Render(v)
            : ColumnConverterFactory.Build(ArrowTypeMapper.GetClrTypeFromField(sent), type, column.SourceName, KeepsOf(column.Target, held), spelling);
        return Cells(kept is null ? convert : v => convert(v) is { } value && value != DBNull.Value ? kept(value) : null, column.SourceName, spelling);
    }

    /// <summary>
    /// What <see cref="Reading"/> makes of the cells of <paramref name="sent"/> in <paramref name="column"/>, for a column the
    /// writers' own conversion fills.
    /// </summary>
    public static ColumnConversion Judge(Field sent, Column column)
    {
        if (!column.Target.TakesValues) return ColumnConversion.None;

        var from = ArrowTypeMapper.GetClrTypeFromField(sent);
        var conversion = ColumnConversion.Whole;
        if (!Passes(sent, column.Target))
        {
            var held = column.Target.Field!;
            var type = ArrowTypeMapper.GetClrTypeFromField(held);
            if (!IsJson(sent, type)) conversion = ColumnConverterFactory.ConversionOf(from, type, KeepsOf(column.Target, held));
        }
        var judged = column.Target.Decimals is not null || column.Keep is not null && (column.KeepJudges?.Invoke(from) ?? true);
        return conversion == ColumnConversion.Whole && judged ? ColumnConversion.ByValue : conversion;
    }

    // A list or a struct is written to a text column as its JSON.
    private static bool IsJson(Field sent, Type into) => into == typeof(string) && CompositeCellJson.IsCompositeField(sent);

    // What the column does to a value of its type: the decimals it keeps, which every engine rounds to without a word, then
    // what its own engine does.
    private static Func<object, object>? Kept(Column column)
    {
        if (column.Target.Decimals is not { } decimals) return column.Keep;
        var step = decimals >= 0 ? 0m : decimals < -28 ? decimal.MaxValue : (decimal)BigInteger.Pow(10, -decimals);
        var (kept, sent) = decimals < 0 ? ($"multiples of {step}", "between two") : ($"{decimals} decimals", "with more");
        return v => (v switch
        {
            decimal number when decimals < 0 => number % step == 0,
            float number when decimals >= 0 => (float)Math.Round(number, decimals) == number,
            double number when decimals >= 0 => Math.Round(number, decimals) == number,
            _ => true
        })
            ? column.Keep?.Invoke(v) ?? v
            : throw new ValueNotKeptException(
                $"Column '{column.SourceName}' is {column.Target.NativeType}, which keeps {kept}, and the source sends a number {sent}, " +
                "which the writer does not round: round it in the query.");
    }

    // The reading of an array's cells through a conversion. A fault of the array's own reading is not the conversion's: it
    // names the column, where the reading names the element of a list and .NET's own fault quotes the value.
    private static Func<IArrowArray, Field, long, Func<int, object?>> Cells(Func<object?, object?> convert, string column, ColumnSpelling spelling)
        => (array, field, before) =>
        {
            var read = ArrowTypeMap.CompileValueReader(array, field);
            return row =>
            {
                object? cell;
                try { cell = read(row); }
                catch (ArrowValueException fault) { throw new ArrowValueException(column, fault.ArrowType, fault.CauseTypeName); }
                catch (Exception fault) when (ArrowValueException.IsValueFault(fault)) { throw new ArrowValueException(column, field.DataType, fault.GetType().Name); }

                try { return convert(cell) is { } value && value != DBNull.Value ? value : null; }
                catch (Exception refusal) when (refusal is OverflowException or InvalidOperationException)
                {
                    throw new ColumnValueRefusedException($"Record {before + row + 1}", column, spelling.SourceType!, refusal.Message);
                }
            };
        };

    private static ColumnKeeps KeepsOf(TargetColumnInfo target, Field held)
    {
        if (!IsDecimal(held)) return new ColumnKeeps(FractionDigits: target.FractionDigits);
        if (ArrowTypeMap.IsUndeclaredDecimal(held)) return default;
        var width = DecimalWidth.OfColumn(held);
        return new ColumnKeeps(width.Precision, width.Scale);
    }

    private static bool IsDecimal(Field field) => ArrowTypeMap.DecimalShape(field.DataType) is not null;

    // The conversion of a column that takes no value: a null goes through, as it does before every other refusal.
    private static Func<object?, object?> Refusing(string column, ColumnSpelling spelling)
        => v => v is null || v == DBNull.Value
            ? DBNull.Value
            : throw new InvalidOperationException(
                $"Column '{column}' is {spelling.NativeType} and the source sends {spelling.SourceType}, " +
                "which the writer does not convert: write it to a text column and cast it in the database.");
}
