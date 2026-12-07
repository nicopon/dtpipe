using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// A partition column's value for the rows of one file, read from the text the protocol serializes it as
/// (<c>PROTOCOL.md</c>, "Partition Value Serialization"): an empty text and a missing value are null.
/// </summary>
/// <remarks>
/// A text is read in the one form the protocol gives each type, never through a culture: <c>1,5</c> is no number. A
/// <c>timestamp</c> written without a zone stands in the zone of the engine that wrote it, which the log does not
/// record, so it is refused rather than read in a zone guessed here. A refusal never quotes the value.
/// </remarks>
internal static class DeltaPartitionValues
{
    private const NumberStyles Integer = NumberStyles.AllowLeadingSign;
    private const NumberStyles Fraction = NumberStyles.AllowLeadingSign | NumberStyles.AllowDecimalPoint | NumberStyles.AllowExponent;

    private const string Remedy =
        "Read the table with the engine that wrote it, or through DuckDB's delta extension (delta_scan), and cast the column there.";

    /// <summary>
    /// The column of <paramref name="length"/> rows that all hold <paramref name="text"/> read as the column's type;
    /// <paramref name="where"/> names the file the value is read for, in a refusal.
    /// </summary>
    /// <exception cref="ColumnValueRefusedException">The text is not a value of the type as the protocol writes one.</exception>
    /// <exception cref="NotSupportedException">The type is one no partition value is read as.</exception>
    public static IArrowArray Repeat(DeltaStructField column, string? text, int length, string where)
    {
        var field = DeltaColumns.ToArrowField(column);
        var value = Parse(column, field, text, where);
        var builder = ArrowTypeMapper.CreateBuilder(field.DataType);
        for (var i = 0; i < length; i++)
            ArrowTypeMapper.AppendValue(builder, value);
        return ArrowTypeMapper.BuildArray(builder);
    }

    private static object? Parse(DeltaStructField column, Field field, string? text, string where)
    {
        if (string.IsNullOrEmpty(text)) return null;

        var culture = CultureInfo.InvariantCulture;
        try
        {
            switch (column.Type)
            {
                case DeltaPrimitiveType { Name: "string" }: return text;
                case DeltaPrimitiveType { Name: "boolean" }: return text switch { "true" => true, "false" => false, _ => throw new FormatException() };
                case DeltaPrimitiveType { Name: "byte" }: return sbyte.Parse(text, Integer, culture);
                case DeltaPrimitiveType { Name: "short" }: return short.Parse(text, Integer, culture);
                case DeltaPrimitiveType { Name: "integer" }: return int.Parse(text, Integer, culture);
                case DeltaPrimitiveType { Name: "long" }: return long.Parse(text, Integer, culture);
                case DeltaPrimitiveType { Name: "float" }: return float.Parse(text, Fraction, culture);
                case DeltaPrimitiveType { Name: "double" }: return double.Parse(text, Fraction, culture);
                case DeltaDecimalType:
                    return DecimalWidth.Of(field).TryRead(decimal.Parse(text, Fraction, culture), out var read)
                        ? read
                        : throw new FormatException();
                case DeltaPrimitiveType { Name: "binary" }: return Bytes(text);
                case DeltaPrimitiveType { Name: "date" }: return DateOnly.ParseExact(text, "yyyy-MM-dd", culture);
                case DeltaPrimitiveType { Name: "timestamp" } when !text.EndsWith('Z'):
                    throw new ColumnValueRefusedException(where, column.Name, column.Type.Spell(),
                        "has a partition value with no time zone, which stands in the zone of the engine that wrote the table: dtpipe cannot tell which",
                        Remedy);
                case DeltaPrimitiveType { Name: "timestamp" }:
                    return DateTimeOffset.ParseExact(text, ["yyyy-MM-ddTHH:mm:ss.FFFFFFK", "yyyy-MM-ddTHH:mm:ssK"], culture, DateTimeStyles.AdjustToUniversal);
                case DeltaPrimitiveType { Name: "timestamp_ntz" }:
                    return DateTime.SpecifyKind(
                        DateTime.ParseExact(text, ["yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd HH:mm:ss.FFFFFF"], culture, DateTimeStyles.None),
                        DateTimeKind.Unspecified);
            }
        }
        catch (Exception ex) when (ex is FormatException or OverflowException)
        {
            throw new ColumnValueRefusedException(where, column.Name, column.Type.Spell(),
                "has a partition value that is not one of its type as the Delta protocol writes it", Remedy);
        }

        throw new NotSupportedException($"Column '{column.Name}' is a partition column of type {column.Type.Spell()}, which dtpipe reads no partition value of.");
    }

    /// <summary>A binary value: each character of the text, escaped in the log's JSON, is one byte.</summary>
    private static byte[] Bytes(string text)
    {
        var bytes = new byte[text.Length];
        for (var i = 0; i < text.Length; i++)
            bytes[i] = text[i] <= 0xFF ? (byte)text[i] : throw new FormatException();
        return bytes;
    }
}
