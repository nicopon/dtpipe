using System;
using System.Collections.Generic;
using Apache.Arrow.Types;

namespace Apache.Arrow.Serialization.Mapping;

/// <summary>
/// The rule <see cref="ArrowAppender"/> applies value by value, read once per pair of types: a type widens to
/// another when every value of the first enters the second unchanged. A numeric column takes the integers
/// that fit it, a floating-point column the integers a <see cref="double"/> holds exactly, and a decimal any
/// integer its precision holds; a <see cref="double"/> toward a <see cref="float"/> or a decimal, and a
/// 64-bit integer toward a <see cref="double"/>, enter only value by value, so they do not widen.
/// </summary>
/// <remarks>
/// Every judgment of a type change (a target table, a contract) consults this rule, never a table of its own:
/// two orders disagreed about whether one change was breaking. <c>CompileAppenderTests</c> checks the table
/// against the appender.
/// </remarks>
public static class ArrowWidening
{
    // Each target with the numeric CLR types whose every value it takes, itself included.
    private static readonly Dictionary<Type, Type[]> Sources = new()
    {
        [typeof(sbyte)] = [typeof(sbyte)],
        [typeof(short)] = [typeof(short), typeof(sbyte), typeof(byte)],
        [typeof(int)] = [typeof(int), typeof(short), typeof(sbyte), typeof(byte), typeof(ushort)],
        [typeof(long)] = [typeof(long), typeof(int), typeof(short), typeof(sbyte), typeof(byte), typeof(ushort), typeof(uint)],
        [typeof(byte)] = [typeof(byte)],
        [typeof(ushort)] = [typeof(ushort), typeof(byte)],
        [typeof(uint)] = [typeof(uint), typeof(ushort), typeof(byte)],
        [typeof(ulong)] = [typeof(ulong), typeof(uint), typeof(ushort), typeof(byte)],
        [typeof(float)] = [typeof(float)],
        [typeof(double)] = [typeof(double), typeof(float), typeof(int), typeof(short), typeof(sbyte), typeof(byte), typeof(ushort), typeof(uint)],
        [typeof(decimal)] =
        [
            typeof(decimal), typeof(long), typeof(int), typeof(short), typeof(sbyte),
            typeof(ulong), typeof(uint), typeof(ushort), typeof(byte)
        ],
    };

    /// <summary>
    /// Whether every value of <paramref name="source"/> enters <paramref name="target"/> unchanged, both
    /// numeric CLR types; a decimal is taken with no precision, which <see cref="Widens(IArrowType, IArrowType)"/> judges.
    /// </summary>
    public static bool Widens(Type source, Type target)
        => Sources.TryGetValue(target, out var accepted) && System.Array.IndexOf(accepted, source) >= 0;

    /// <summary>
    /// Whether every value of the Arrow type <paramref name="source"/> enters <paramref name="target"/>
    /// unchanged: <see cref="Widens(Type, Type)"/> over their CLR types, and an integer into a decimal only
    /// where the decimal's integer digits (precision less scale) hold the integer's widest value.
    /// </summary>
    public static bool Widens(IArrowType source, IArrowType target)
    {
        var digits = IntegerDigits(source);
        if (digits is not null && DecimalShape(target) is var (precision, scale))
            return precision - scale >= digits;

        if (!IsNumeric(source) || !IsNumeric(target)) return false;
        return Widens(ArrowTypeMap.GetClrType(source), ArrowTypeMap.GetClrType(target));
    }

    private static (int Precision, int Scale)? DecimalShape(IArrowType type) => type switch
    {
        Decimal128Type d => (d.Precision, d.Scale),
        Decimal256Type d => (d.Precision, d.Scale),
        _ => null
    };

    private static bool IsNumeric(IArrowType type) => type.TypeId is
        ArrowTypeId.Int8 or ArrowTypeId.Int16 or ArrowTypeId.Int32 or ArrowTypeId.Int64
        or ArrowTypeId.UInt8 or ArrowTypeId.UInt16 or ArrowTypeId.UInt32 or ArrowTypeId.UInt64
        or ArrowTypeId.Float or ArrowTypeId.Double;

    // The digits of the widest value of an integer type, null for any other type.
    private static int? IntegerDigits(IArrowType type) => type.TypeId switch
    {
        ArrowTypeId.Int8 or ArrowTypeId.UInt8 => 3,
        ArrowTypeId.Int16 or ArrowTypeId.UInt16 => 5,
        ArrowTypeId.Int32 or ArrowTypeId.UInt32 => 10,
        ArrowTypeId.Int64 => 19,
        ArrowTypeId.UInt64 => 20,
        _ => null
    };
}
