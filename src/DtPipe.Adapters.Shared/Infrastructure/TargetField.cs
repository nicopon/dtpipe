using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Adapters.Shared.Infrastructure;

/// <summary>The field of a target's column, from the CLR type its dialect's table reads and the width its catalog reports.</summary>
public static class TargetField
{
    // The digits a Decimal256 holds: half of them on each side of the point is past what a decimal has there.
    private const int WidestPrecision = 76;

    /// <summary>
    /// What a cell of the column <paramref name="name"/> is. A decimal's width is read as the engine reads it: a scale with no
    /// precision leaves the widest, one past the precision keeps as many decimals, and a negative one keeps none and as many
    /// more digits before the point. A decimal past the digits a Decimal128 holds is a Decimal256 of the same scale, which
    /// says as much of any <see cref="decimal"/>.
    /// </summary>
    public static Field Of(string name, Type clr, int? precision, int? scale, bool nullable)
    {
        if (clr != typeof(decimal) || scale is not { } decimals) return ArrowTypeMapper.GetField(name, clr, nullable, precision, scale);

        var widest = ArrowTypeMap.DefaultDecimalType.Precision;
        var digits = decimals < 0 ? (precision ?? widest) - decimals : Math.Max(precision ?? widest, decimals);
        decimals = Math.Max(decimals, 0);
        return digits > widest
            ? new Field(name, new Decimal256Type(WidestPrecision, Math.Min(decimals, WidestPrecision / 2)), nullable)
            : ArrowTypeMapper.GetField(name, clr, nullable, digits, decimals);
    }

    /// <summary>
    /// The decimals a column of <paramref name="field"/> keeps, from the scale its catalog reports, or null when the field says
    /// them: a decimal's is said unless it is negative, a binary float's never is. A double has no digit past the fifteenth to
    /// round at.
    /// </summary>
    public static int? DecimalsOf(Field? field, int? scale) => field?.DataType switch
    {
        Decimal128Type or Decimal256Type => scale < 0 ? scale : null,
        FloatType or DoubleType => scale is >= 0 and <= 15 ? scale : null,
        _ => null
    };
}
