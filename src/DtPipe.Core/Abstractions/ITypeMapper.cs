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

    /// <summary>The precision and scale a declaration such as <c>DECIMAL(10,2)</c> spells, or null when it spells none.</summary>
    public static (int Precision, int Scale)? WidthOf(string nativeType)
        => DeclaredWidth().Match(nativeType) is { Success: true } width
            ? (int.Parse(width.Groups[1].ValueSpan, CultureInfo.InvariantCulture), int.Parse(width.Groups[2].ValueSpan, CultureInfo.InvariantCulture))
            : null;

    [GeneratedRegex(@"\(\s*(\d+)\s*,\s*(\d+)\s*\)\s*$")]
    private static partial Regex DeclaredWidth();
}

/// <summary>
/// Interface for bidirectional type mapping between CLR types and database-specific types.
/// Each database adapter implements this with its own mapping logic.
/// </summary>
public interface ITypeMapper
{
    /// <summary>
    /// Maps a CLR type to the corresponding provider-specific type string.
    /// Used when generating CREATE TABLE statements from source column metadata.
    /// Example: typeof(DateTime) → "TIMESTAMP" (Oracle), "TIMESTAMP" (PG), "DATETIME2" (SQL Server)
    /// </summary>
    string MapToProviderType(Type clrType);

    /// <summary>
    /// How this dialect spells a declared decimal, or null when it has no fixed-point type to
    /// honour one with (SQLite stores a float whatever is declared).
    /// </summary>
    DecimalSpelling? DecimalType => null;

    /// <summary>
    /// Maps a source column. The CLR type fixes the native type except for a decimal the source
    /// declared a precision and scale for, which keeps them within the dialect's limits; anything
    /// undeclared or out of range takes the type of the CLR type, <see cref="DecimalSpelling.Undeclared"/>
    /// for a decimal. This is the single place that decision is made, for CREATE TABLE and for ADD
    /// COLUMN alike.
    /// </summary>
    string MapToProviderType(PipeColumnInfo column)
    {
        var underlying = Nullable.GetUnderlyingType(column.ClrType) ?? column.ClrType;
        return (underlying == typeof(decimal) ? DecimalType?.Spell(column.Precision, column.Scale) : null)
               ?? MapToProviderType(column.ClrType);
    }

    /// <summary>
    /// Maps a provider-specific type string to the corresponding CLR type.
    /// Used when introspecting target schema to determine what CLR type a column expects.
    /// Example: "TIMESTAMP" → typeof(DateTime), "VARCHAR2" → typeof(string)
    /// </summary>
    Type MapFromProviderType(string providerType);

    /// <summary>The native type a <c>CREATE TABLE</c> or an <c>ADD COLUMN</c> gives a column of <paramref name="field"/>.</summary>
    string NativeTypeOf(Field field) => MapToProviderType(new PipeColumnInfo(field));

    /// <summary>
    /// What a cell of the column <paramref name="name"/> of the native type <paramref name="nativeType"/> is, or null for a
    /// type the dialect's table does not name.
    /// </summary>
    Field? FieldOf(string name, string nativeType, int? precision, int? scale, bool nullable) => null;

    /// <summary>
    /// Builds the full native type string from schema parameters.
    /// Used when generating CREATE TABLE from introspected schema (BuildCreateTableFromIntrospection).
    /// Example: ("VARCHAR2", length=100) → "VARCHAR2(100)", ("NUMBER", precision=10, scale=2) → "NUMBER(10,2)"
    /// If the adapter doesn't need this level of detail, return dataType unchanged.
    /// </summary>
    string BuildNativeType(string dataType, int? dataLength, int? precision, int? scale, int? charLength);
}
