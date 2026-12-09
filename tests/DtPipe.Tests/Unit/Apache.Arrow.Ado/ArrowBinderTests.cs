using System;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using Apache.Arrow;
using Apache.Arrow.Ado;
using Apache.Arrow.Ado.Binder;
using Apache.Arrow.Serialization;
using Apache.Arrow.Types;
using DtPipe.Tests.Unit.Conformance;
using Xunit;

namespace DtPipe.Tests.Unit.ApacheArrowAdo;

/// <summary>
/// A binder from <see cref="ArrowBinderFactory"/> describes the column it is made for, binds a cell as the
/// canonical reading reads it and a null as <see cref="DBNull"/>, and refuses a cell that reading refuses,
/// naming the parameter.
/// </summary>
public class ArrowBinderTests
{
    private static readonly DateTime WallClock = new(2024, 1, 2, 3, 4, 5, 678, DateTimeKind.Unspecified);
    private static readonly DateTimeOffset Instant = new(2024, 1, 2, 3, 4, 5, 678, TimeSpan.Zero);

    public static TheoryData<string> Cases() => new(Columns.Select(c => c.Name));

    private sealed record Column(string Name, Func<IArrowArray> Build, string Value, DbType DbType);

    private static readonly Column[] Columns =
    [
        new("bool", () => new BooleanArray.Builder().Append(true).AppendNull().Build(), "Boolean True", DbType.Boolean),
        new("int8", () => new Int8Array.Builder().Append(-5).AppendNull().Build(), "SByte -5", DbType.SByte),
        new("int16", () => new Int16Array.Builder().Append(-300).AppendNull().Build(), "Int16 -300", DbType.Int16),
        new("int32", () => new Int32Array.Builder().Append(-70000).AppendNull().Build(), "Int32 -70000", DbType.Int32),
        new("int64", () => new Int64Array.Builder().Append(-5_000_000_000).AppendNull().Build(), "Int64 -5000000000", DbType.Int64),
        new("uint8", () => new UInt8Array.Builder().Append(200).AppendNull().Build(), "Byte 200", DbType.Byte),
        new("uint16", () => new UInt16Array.Builder().Append(60000).AppendNull().Build(), "UInt16 60000", DbType.UInt16),
        new("uint32", () => new UInt32Array.Builder().Append(4_000_000_000).AppendNull().Build(), "UInt32 4000000000", DbType.UInt32),
        new("uint64", () => new UInt64Array.Builder().Append(18_000_000_000_000_000_000).AppendNull().Build(), "UInt64 18000000000000000000", DbType.UInt64),
        new("float", () => new FloatArray.Builder().Append(1.5f).AppendNull().Build(), "Single 1.5", DbType.Single),
        new("double", () => new DoubleArray.Builder().Append(1.5).AppendNull().Build(), "Double 1.5", DbType.Double),
        new("utf8", () => new StringArray.Builder().Append("héllo").AppendNull().Build(), "String héllo", DbType.String),
        new("binary", () => new BinaryArray.Builder().Append([1, 2, 3]).AppendNull().Build(), "Byte[] 010203", DbType.Binary),
        new("date32", () => new Date32Array.Builder().Append(new DateOnly(2024, 1, 2)).AppendNull().Build(), $"DateTime {new DateTime(2024, 1, 2).Ticks} Unspecified", DbType.Date),
        new("date64", () => new Date64Array.Builder().Append(new DateOnly(2024, 1, 2)).AppendNull().Build(), $"DateTime {new DateTime(2024, 1, 2).Ticks} Unspecified", DbType.DateTime),
        // A zone-less timestamp is a wall clock, bound as one; a zoned one is an instant.
        new("timestamp[us]", () => new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, (string?)null)).Append(new DateTimeOffset(WallClock, TimeSpan.Zero)).AppendNull().Build(),
            $"DateTime {WallClock.Ticks} Unspecified", DbType.DateTime2),
        new("timestamp[s]", () => new TimestampArray.Builder(new TimestampType(TimeUnit.Second, (string?)null)).Append(new DateTimeOffset(WallClock, TimeSpan.Zero)).AppendNull().Build(),
            $"DateTime {new DateTime(2024, 1, 2, 3, 4, 5).Ticks} Unspecified", DbType.DateTime2),
        new("timestamp[ms, Asia/Tokyo]", () => new TimestampArray.Builder(new TimestampType(TimeUnit.Millisecond, "Asia/Tokyo")).Append(Instant).AppendNull().Build(),
            $"DateTimeOffset {Instant.UtcTicks} 00:00:00", DbType.DateTimeOffset),
        // A duration in the unit of its field, bound as the span it measures.
        new("duration[us]", () => new DurationArray.Builder(DurationType.Microsecond).Append(1_500).AppendNull().Build(), "TimeSpan 00:00:00.0015000", DbType.Time),
        new("duration[s]", () => new DurationArray.Builder(DurationType.Second).Append(90).AppendNull().Build(), "TimeSpan 00:01:30", DbType.Time),
        new("decimal128(10,2)", () => new Decimal128Array.Builder(new Decimal128Type(10, 2)).Append(4.29m).AppendNull().Build(), "Decimal 4.29", DbType.Decimal),
        new("decimal256(50,10)", () => new Decimal256Array.Builder(new Decimal256Type(50, 10)).Append(4.2m).AppendNull().Build(), "Decimal 4.2000000000", DbType.Decimal),
    ];

    [Theory]
    [MemberData(nameof(Cases))]
    public void A_Binder_Binds_A_Value_And_A_Null_Of_The_Column_It_Describes(string name)
    {
        var column = Columns.Single(c => c.Name == name);
        var array = column.Build();
        using var binder = ArrowBinderFactory.Create(array.Data.DataType);
        var value = new TestParameter { ParameterName = "@p" };
        var none = new TestParameter { ParameterName = "@p", Value = "stale" };

        binder.Bind(array, 0, value);
        binder.Bind(array, 1, none);

        Assert.Equal(column.Value, Describe(value.Value));
        Assert.Same(DBNull.Value, none.Value);
        Assert.Equal(Describe(array.Data.DataType), Describe(binder.ArrowType));
        Assert.Equal(column.DbType, (DbType)binder.DbType);
    }

    /// <summary>A null overrides the type a parameter is bound with; a value goes to the binder it wraps.</summary>
    [Fact]
    public void A_Nullable_Binder_Types_A_Null_And_Hands_A_Value_On()
    {
        var array = new Int32Array.Builder().Append(7).AppendNull().Build();
        using var binder = new NullableArrowBinder(ArrowBinderFactory.Create(Int32Type.Default), (int)DbType.Int64);
        var value = new TestParameter();
        var none = new TestParameter();

        binder.Bind(array, 0, value);
        binder.Bind(array, 1, none);

        Assert.Equal("Int32 7", Describe(value.Value));
        Assert.Same(DBNull.Value, none.Value);
        Assert.Equal(DbType.Int64, none.DbType);
    }

    /// <summary>Apache.Arrow's own reading of a decimal past 28 digits rounds it: a binder refuses it naming the parameter.</summary>
    [Theory]
    [InlineData("30 digits in decimal(38,18)")]
    [InlineData("1e-30 in decimal(38,30)")]
    [InlineData("1e-30 in decimal256(60,40)")]
    [InlineData("1e45 in decimal256(50,4)")]
    public void A_Decimal_No_Decimal_Holds_Is_Refused_Naming_The_Parameter(string name)
    {
        var array = ArrowTypeCases.Unheld.Single(c => c.Name == name).Build();
        using var binder = ArrowBinderFactory.Create(array.Data.DataType);
        var held = new TestParameter { ParameterName = "@amount" };
        var unheld = new TestParameter { ParameterName = "@amount" };

        binder.Bind(array, 0, held);
        var refusal = Assert.Throws<ArrowValueException>(() => binder.Bind(array, 1, unheld));

        Assert.IsType<decimal>(held.Value);
        Assert.Equal("@amount", refusal.Column);
        Assert.Null(unheld.Value);
    }

    /// <summary>A type, with the parameters that change what its value means.</summary>
    private static string Describe(IArrowType type) => type switch
    {
        TimestampType t => $"timestamp[{t.Unit}, {t.Timezone ?? "none"}]",
        DurationType t => $"duration[{t.Unit}]",
        Decimal128Type t => $"decimal128({t.Precision}, {t.Scale})",
        Decimal256Type t => $"decimal256({t.Precision}, {t.Scale})",
        _ => type.Name,
    };

    /// <summary>A value as text that tells apart what Equals does not: a runtime type, a DateTime's kind, an array's bytes.</summary>
    private static string Describe(object? value) => value switch
    {
        null => "null",
        byte[] bytes => $"Byte[] {Convert.ToHexString(bytes)}",
        DateTime d => $"DateTime {d.Ticks} {d.Kind}",
        DateTimeOffset o => $"DateTimeOffset {o.UtcTicks} {o.Offset}",
        IFormattable f => $"{value.GetType().Name} {f.ToString(null, CultureInfo.InvariantCulture)}",
        _ => $"{value.GetType().Name} {value}",
    };

    /// <summary>A parameter that holds what it is given: no database behind it.</summary>
    private sealed class TestParameter : DbParameter
    {
        public override DbType DbType { get; set; }
        public override ParameterDirection Direction { get; set; } = ParameterDirection.Input;
        public override bool IsNullable { get; set; }
        [System.Diagnostics.CodeAnalysis.AllowNull]
        public override string ParameterName { get; set; } = string.Empty;
        public override int Size { get; set; }
        [System.Diagnostics.CodeAnalysis.AllowNull]
        public override string SourceColumn { get; set; } = string.Empty;
        public override bool SourceColumnNullMapping { get; set; }
        public override object? Value { get; set; }
        public override void ResetDbType() => DbType = DbType.String;
    }
}
