using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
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
    public sealed record Column(int Ordinal, string SourceName, TargetColumnInfo Target, Func<object, object>? Keep = null);

    private readonly Func<IArrowArray, Field, long, Func<int, object?>>?[] _convert = new Func<IArrowArray, Field, long, Func<int, object?>>?[columns.Count];
    private Schema? _schema;
    private long _records;

    /// <summary>The columns, in the order <see cref="Read"/> gives their cells.</summary>
    public IReadOnlyList<Column> Columns => columns;

    public IReadOnlyList<TargetCells> Read(RecordBatch batch)
    {
        if (!ReferenceEquals(batch.Schema, _schema))
        {
            for (var i = 0; i < _convert.Length; i++) _convert[i] = Conversion(batch.Schema.GetFieldByIndex(columns[i].Ordinal), columns[i]);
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

    private static Func<IArrowArray, Field, long, Func<int, object?>>? Conversion(Field sent, Column column)
    {
        var spelling = ColumnSpelling.Of(column.Target.NativeType.ToLowerInvariant(), sent);
        if (!column.Target.TakesValues) return Cells(Refusing(column.SourceName, spelling), column.SourceName, spelling);

        if (Passes(sent, column.Target))
            return column.Keep is { } keep ? Cells(v => v is null || v == DBNull.Value ? null : keep(v), column.SourceName, spelling) : null;

        var held = column.Target.Field!;
        var type = ArrowTypeMapper.GetClrTypeFromField(held);
        Func<object?, object?> convert = type == typeof(string) && CompositeCellJson.IsCompositeField(sent)
            ? static v => v is null ? null : CompositeCellJson.Render(v)
            : ColumnConverterFactory.Build(ArrowTypeMapper.GetClrTypeFromField(sent), type, column.SourceName, KeepsOf(column.Target, held), spelling);
        return Cells(column.Keep is { } kept ? v => convert(v) is { } value && value != DBNull.Value ? kept(value) : null : convert, column.SourceName, spelling);
    }

    // The reading of an array's cells through a conversion. A fault of the array's own reading is not the conversion's: it
    // goes through as it is.
    private static Func<IArrowArray, Field, long, Func<int, object?>> Cells(Func<object?, object?> convert, string column, ColumnSpelling spelling)
        => (array, field, before) =>
        {
            var read = ArrowTypeMap.CompileValueReader(array, field);
            return row =>
            {
                var cell = read(row);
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

    private static bool IsDecimal(Field field) => field.DataType is Decimal128Type or Decimal256Type;

    // The conversion of a column that takes no value: a null goes through, as it does before every other refusal.
    private static Func<object?, object?> Refusing(string column, ColumnSpelling spelling)
        => v => v is null || v == DBNull.Value
            ? DBNull.Value
            : throw new InvalidOperationException(
                $"Column '{column}' is {spelling.NativeType} and the source sends {spelling.SourceType}, " +
                "which the writer does not convert: write it to a text column and cast it in the database.");
}
