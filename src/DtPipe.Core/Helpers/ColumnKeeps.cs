namespace DtPipe.Core.Helpers;

/// <summary>
/// What a target column keeps of a value beyond its CLR type, which <see cref="ColumnConverterFactory"/> judges a
/// converted value against: the digits and the decimals of an exact number, the digits of a second a time keeps. A
/// null member says nothing more than the type: a <c>NUMERIC</c> with no width, a column whose inspector reports none.
/// </summary>
/// <param name="Precision">The digits an exact number keeps, decimals included.</param>
/// <param name="Scale">The decimals an exact number keeps.</param>
/// <param name="FractionDigits">The digits of a second a time, a timestamp or an instant keeps, from 0 to 7.</param>
public readonly record struct ColumnKeeps(int? Precision = null, int? Scale = null, int? FractionDigits = null)
{
    /// <summary>
    /// What a column of <paramref name="clrType"/> keeps, read off what its inspector reports: a precision and a scale
    /// for an exact number, the digits of a second for a time, reported as its precision. A width a decimal cannot
    /// express (no precision, a negative scale) says nothing.
    /// </summary>
    public static ColumnKeeps Of(Type clrType, int? precision, int? scale)
    {
        var type = Nullable.GetUnderlyingType(clrType) ?? clrType;
        if (type == typeof(decimal))
            return precision is > 0 && scale is >= 0 && scale <= precision ? new ColumnKeeps(precision, scale) : default;
        if (type == typeof(DateTime) || type == typeof(DateTimeOffset) || type == typeof(TimeOnly) || type == typeof(TimeSpan))
            return precision is >= 0 and <= 7 ? new ColumnKeeps(FractionDigits: precision) : default;
        return default;
    }
}

/// <summary>
/// A value its target column would keep only in part, rounded or cut, which the writers' converter refuses naming the
/// column rather than let a driver or a server round it in code 0. <see cref="Read"/> is the value as the converter read
/// it, for a writer that words the refusal of a timestamp itself; the message never quotes a text.
/// </summary>
public sealed class ValueNotKeptException(string message, object? read = null) : InvalidOperationException(message)
{
    public object? Read { get; } = read;
}
