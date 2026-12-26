namespace DtPipe.Core.Helpers;

/// <summary>
/// What a target column keeps of a value beyond its CLR type, which <see cref="ColumnConverterFactory"/> judges a
/// converted value against: the digits and the decimals of an exact number, the digits of a second a time keeps. A
/// null member says nothing more than the type: a <c>NUMERIC</c> with no width, a column whose inspector reports none.
/// </summary>
/// <param name="Precision">The digits an exact number keeps, decimals included.</param>
/// <param name="Scale">The decimals an exact number keeps.</param>
/// <param name="FractionDigits">The digits of a second a time, a timestamp or an instant keeps, from 0 to 7.</param>
public readonly record struct ColumnKeeps(int? Precision = null, int? Scale = null, int? FractionDigits = null);

/// <summary>
/// A value its target column would keep only in part, rounded or cut, which the writers' converter refuses naming the
/// column rather than let a driver or a server round it in code 0. The message never quotes a text.
/// </summary>
public sealed class ValueNotKeptException(string message) : InvalidOperationException(message);
