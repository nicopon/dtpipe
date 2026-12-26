using System.Globalization;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Models;

namespace DtPipe.Core.Abstractions;

/// <summary>How a dialect spells a fixed-point column and how wide it lets one be.</summary>
/// <param name="Keyword">The type name taking <c>(precision, scale)</c>.</param>
/// <param name="MaxPrecision">Widest precision the engine accepts.</param>
/// <param name="MaxScale">Largest scale the engine accepts, never above the precision.</param>
/// <param name="BareIsExact">Whether the keyword alone is an exact type of no fixed width.</param>
public sealed partial record DecimalSpelling(string Keyword, int MaxPrecision, int MaxScale, bool BareIsExact = false)
{
    /// <summary>
    /// The declaration for a column that declares no width. It holds every value such a column carries:
    /// the keyword alone where that is exact, else the width the value travels at. An engine's own
    /// default is no answer: a scale narrower than the value's rounds it, with no word of its own.
    /// </summary>
    public string Undeclared => BareIsExact
        ? Keyword
        : $"{Keyword}({ArrowTypeMap.DefaultDecimalType.Precision},{ArrowTypeMap.DefaultDecimalType.Scale})";

    /// <summary>
    /// The declaration for a column that declares <paramref name="precision"/> and
    /// <paramref name="scale"/>, or null when it declares none or the engine cannot hold it.
    /// </summary>
    public string? Spell(int? precision, int? scale)
        => precision is int p && scale is int s
           && p >= 1 && p <= MaxPrecision && s >= 0 && s <= p && s <= MaxScale
            ? $"{Keyword}({p},{s})"
            : null;

    /// <summary>The declaration for a column of <paramref name="field"/>, or null when it is no decimal or <see cref="Spell(int?, int?)"/> has none for it.</summary>
    public string? Spell(Field field)
    {
        var column = new PipeColumnInfo(field);
        return (Nullable.GetUnderlyingType(column.ClrType) ?? column.ClrType) == typeof(decimal) ? Spell(column.Precision, column.Scale) : null;
    }

    /// <summary>The precision and scale a declaration such as <c>DECIMAL(10,2)</c> spells, or null when it spells none.</summary>
    public static (int Precision, int Scale)? WidthOf(string nativeType)
        => DeclaredWidth().Match(nativeType) is { Success: true } width
            ? (int.Parse(width.Groups[1].ValueSpan, CultureInfo.InvariantCulture), int.Parse(width.Groups[2].ValueSpan, CultureInfo.InvariantCulture))
            : null;

    [GeneratedRegex(@"\(\s*(\d+)\s*,\s*(\d+)\s*\)\s*$")]
    private static partial Regex DeclaredWidth();
}

/// <summary>How a dialect's column types and dtpipe's fields answer each other. Each SQL adapter has its own table of them.</summary>
public interface ITypeMapper
{
    /// <summary>
    /// The native type a <c>CREATE TABLE</c> or an <c>ADD COLUMN</c> gives a column of <paramref name="field"/>. A decimal
    /// that declares a width keeps it within the dialect's limits (<see cref="DecimalSpelling.Spell(Field)"/>); anything else
    /// takes the type the dialect gives its CLR type.
    /// </summary>
    string NativeTypeOf(Field field);

    /// <summary>
    /// What a cell of the column <paramref name="name"/> of the native type <paramref name="nativeType"/> is, with the width
    /// its catalog reports. A type the dialect's table does not name is taken for text.
    /// </summary>
    Field FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable);
}
