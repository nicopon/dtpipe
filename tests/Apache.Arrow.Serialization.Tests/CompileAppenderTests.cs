using System.Collections;
using System.Dynamic;
using System.Globalization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Tests.Shared;
using DtPipe.Tests.Unit.Conformance;
using Xunit;

namespace Apache.Arrow.Serialization.Tests;

/// <summary>
/// A cell is written alike wherever it is written: <see cref="ArrowTypeMap.CompileAppender"/> takes back what
/// <see cref="ArrowTypeMap.CompileValueReader"/> reads from a column of each type of the conformance catalogue,
/// takes a value that widens to the column without loss, and refuses any other naming the column, never
/// writing it as null. The dynamic mode of <see cref="ArrowSerializer"/> writes through the same appender.
/// </summary>
public class CompileAppenderTests
{
    private static readonly Guid Uuid = Guid.Parse("6f9619ff-8b86-d011-b42d-00c04fc964ff");

    public static TheoryData<string> CatalogueCases()
    {
        var names = new TheoryData<string>();
        foreach (var @case in ArrowTypeCases.All) names.Add(@case.Name);
        return names;
    }

    public static TheoryData<string> AppendableCases()
    {
        var names = new TheoryData<string>();
        foreach (var @case in ArrowTypeCases.All)
            if (ArrowTypeMap.HasAppender(@case.Field.DataType)) names.Add(@case.Name);
        return names;
    }

    [Theory]
    [MemberData(nameof(AppendableCases))]
    public void A_Value_Read_From_A_Column_Appends_Back_To_The_Same_Value(string name)
    {
        var @case = ArrowTypeCases.Named(name);
        var values = Read(@case.Build(), @case.Field);

        var appender = ArrowTypeMap.CompileAppender(@case.Field);
        foreach (var value in values) appender.Append(value);
        using var batch = Batch(@case.Field, appender.Build());

        ArrowBatchAssert.AssertBatchMatchesSchema(batch);
        Assert.Equal(values.Select(Describe), Read(batch.Column(0), @case.Field).Select(Describe));
    }

    [Theory]
    [MemberData(nameof(AppendableCases))]
    public async Task The_Dynamic_Serializer_Writes_A_Value_Back_To_The_Same_Value(string name)
    {
        var @case = ArrowTypeCases.Named(name);
        var values = Read(@case.Build(), @case.Field);
        var rows = values.Select(v => new Dictionary<string, object?> { [@case.Field.Name] = v }).ToArray();

        using var batch = await ArrowSerializer.SerializeAsync(rows, new Schema([@case.Field], null));

        ArrowBatchAssert.AssertBatchMatchesSchema(batch);
        Assert.Equal(values.Select(Describe), Read(batch.Column(0), @case.Field).Select(Describe));
    }

    /// <summary>A type with no appender is refused when the column is compiled, never at its first value or as nulls.</summary>
    [Theory]
    [MemberData(nameof(CatalogueCases))]
    public void A_Type_Has_An_Appender_Exactly_When_It_Compiles(string name)
    {
        var field = ArrowTypeCases.Named(name).Field;

        var compiled = Record.Exception(() => ArrowTypeMap.CompileAppender(field));

        if (ArrowTypeMap.HasAppender(field.DataType)) Assert.Null(compiled);
        else Assert.IsType<NotSupportedException>(compiled);
    }

    [Theory]
    [InlineData("map")]
    [InlineData("decimal32")]
    [InlineData("decimal64")]
    public void A_Map_And_A_Narrow_Decimal_Have_No_Appender(string name)
        => Assert.False(ArrowTypeMap.HasAppender(ArrowTypeCases.Named(name).Field.DataType));

    public static TheoryData<string, Field, object, string> Widenings() => new()
    {
        { "an integer to a wider one", F(Int64Type.Default), 7, "Int64 7" },
        { "an unsigned integer to a wider signed one", F(Int32Type.Default), (ushort)65535, "Int32 65535" },
        { "an integer to a decimal", F(new Decimal128Type(10, 2)), 7, "Decimal 7.00" },
        { "an integer a double holds", F(DoubleType.Default), 9007199254740992L, "Double 9007199254740992" },
        { "a float to a double", F(DoubleType.Default), 1.5f, "Double 1.5" },
        { "a double to a float, at the nearest", F(FloatType.Default), 0.1, "Single 0.1" },
        { "a decimal with trailing zeros past the scale", F(new Decimal128Type(10, 2)), 1.500m, "Decimal 1.50" },
        { "20 integer digits under an undeclared decimal", ArrowTypeMap.GetField("v", ArrowTypeMap.DefaultDecimal), -99999999999999999999.5m, "Decimal -99999999999999999999.5" },
        { "decimal.MaxValue under decimal(38,0)", F(new Decimal128Type(38, 0)), decimal.MaxValue, "Decimal 79228162514264337593543950335" },
        { "a span from midnight to a time of day", F(new Time64Type(TimeUnit.Microsecond)), TimeSpan.FromHours(10.5), "TimeOnly 10:30" },
        { "a span to a duration", F(DurationType.Microsecond), TimeSpan.FromMilliseconds(1.5), "TimeSpan 00:00:00.0015000" },
        { "a date to a Date64", F(Date64Type.Default), new DateOnly(2024, 1, 2), $"DateTime {new DateTime(2024, 1, 2).Ticks} Unspecified" },
        { "what lies under the unit, toward zero", F(new TimestampType(TimeUnit.Second, (string?)null)), new DateTime(2024, 1, 2, 3, 4, 5, 999), $"DateTime {new DateTime(2024, 1, 2, 3, 4, 5).Ticks} Unspecified" },
        { "an instant to a zone-less timestamp", F(new TimestampType(TimeUnit.Microsecond, (string?)null)), new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.FromHours(2)), $"DateTime {new DateTime(2024, 1, 2, 1, 4, 5).Ticks} Unspecified" },
        { "a Guid to a uuid", ArrowTypeMap.GetField("v", ArrowTypeMap.GetLogicalType(typeof(Guid))), Uuid, $"Guid {Uuid}" },
    };

    [Theory]
    [MemberData(nameof(Widenings))]
    public void A_Value_That_Widens_Without_Loss_Is_Written(string rule, Field field, object value, string expected)
    {
        _ = rule;
        var appender = ArrowTypeMap.CompileAppender(field);
        appender.Append(value);
        using var batch = Batch(field, appender.Build());

        Assert.Equal(expected, Describe(Read(batch.Column(0), field)[0]));
    }

    public static TheoryData<string, Field, object> Refusals() => new()
    {
        { "a UUID's text: a step reads it, never Core", ArrowTypeMap.GetField("v", ArrowTypeMap.GetLogicalType(typeof(Guid))), "6f9619ff-8b86-d011-b42d-00c04fc964ff" },
        { "a Guid in a sixteen-byte field that names no UUID", F(new FixedSizeBinaryType(16)), Uuid },
        { "bytes of another width", F(new FixedSizeBinaryType(16)), new byte[20] },
        { "a number's text", F(DoubleType.Default), "1,5" },
        { "a fraction under an integer", F(Int32Type.Default), 2.5 },
        { "a narrower integer's wider value", F(Int32Type.Default), 5_000_000_000L },
        { "a signed integer under an unsigned one", F(UInt32Type.Default), -1 },
        { "a boolean under an integer", F(Int32Type.Default), true },
        { "an integer a double does not hold", F(DoubleType.Default), 9007199254740993L },
        { "a finite double past a float's range", F(FloatType.Default), 1e300 },
        { "a decimal past the column's precision", F(new Decimal128Type(5, 2)), 1234.5m },
        { "a decimal past the column's scale", F(new Decimal128Type(10, 2)), 1.234m },
        { "a decimal past a Decimal256's precision", F(new Decimal256Type(30, 2)), 1e28m },
        { "21 integer digits under an undeclared decimal", ArrowTypeMap.GetField("v", ArrowTypeMap.DefaultDecimal), 1e20m },
        { "21 integer digits under decimal(38,18)", F(new Decimal128Type(38, 18)), -1e20m },
        { "27 integer digits under decimal(30,5)", F(new Decimal128Type(30, 5)), 1e26m },
        { "a span over a day under a time of day", F(new Time64Type(TimeUnit.Microsecond)), TimeSpan.FromHours(25) },
        { "an instant under a date", F(Date32Type.Default), new DateTimeOffset(2024, 1, 2, 0, 0, 0, TimeSpan.Zero) },
        { "a number under a text", F(StringType.Default), 1.5 },
        { "a text under a list", F(new ListType(Int32Type.Default)), "x" },
        { "an object that is no dictionary under a struct", F(new StructType([new Field("a", Int32Type.Default, true)])), new object() },
    };

    [Theory]
    [MemberData(nameof(Refusals))]
    public void Any_Other_Value_Is_Refused_Naming_The_Column(string rule, Field field, object value)
    {
        _ = rule;
        var appender = ArrowTypeMap.CompileAppender(field);

        var refusal = Assert.Throws<ArrowValueException>(() => appender.Append(value));

        Assert.Equal("v", refusal.Column);
        Assert.Equal(0, appender.Length);
    }

    /// <summary>A struct takes a dictionary of its children, an ExpandoObject's included, and names a refused child under it.</summary>
    [Fact]
    public void A_Struct_Takes_A_Dictionary_And_Names_A_Child_It_Refuses()
    {
        var field = F(new StructType([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]));
        dynamic expando = new ExpandoObject();
        expando.a = 1;
        expando.b = "x";

        var appender = ArrowTypeMap.CompileAppender(field);
        appender.Append((object)expando);
        appender.Append(new Dictionary<string, object?> { ["a"] = 2 });
        var refusal = Assert.Throws<ArrowValueException>(() => appender.Append(new Dictionary<string, object?> { ["a"] = "3" }));
        using var batch = Batch(field, appender.Build());

        Assert.Equal("v.a", refusal.Column);
        ArrowBatchAssert.AssertBatchMatchesSchema(batch);
        Assert.Equal(
            ["Dictionary`2 {String a: Int32 1, String b: String x}", "Dictionary`2 {String a: Int32 2, String b: null}"],
            Read(batch.Column(0), field).Select(Describe));
    }

    /// <summary>The dynamic serializer names the column a value is refused in once, and a struct's child under the struct.</summary>
    [Fact]
    public async Task The_Dynamic_Serializer_Names_A_Refused_Column_And_A_Refused_Child()
    {
        var uuid = ArrowTypeMap.GetField("u", ArrowTypeMap.GetLogicalType(typeof(Guid)));
        var nested = new Field("s", new StructType([new Field("a", Int32Type.Default, true)]), true);

        var top = await Assert.ThrowsAsync<ArrowValueException>(() => ArrowSerializer.SerializeAsync(
            new[] { new Dictionary<string, object?> { ["u"] = Uuid.ToString() } }, new Schema([uuid], null)));
        var child = await Assert.ThrowsAsync<ArrowValueException>(() => ArrowSerializer.SerializeAsync(
            new[] { new Dictionary<string, object?> { ["s"] = new Dictionary<string, object?> { ["a"] = 1.5 } } }, new Schema([nested], null)));

        Assert.Equal("u", top.Column);
        Assert.Equal("s.a", child.Column);
    }

    private static Field F(IArrowType type) => new("v", type, true);

    private static RecordBatch Batch(Field field, IArrowArray column) => new(new Schema([field], null), [column], column.Length);

    [Theory]
    [MemberData(nameof(AppendableCases))]
    public void A_Column_Reserved_For_Fewer_Cells_Than_It_Takes_Still_Writes_Them_All(string name)
    {
        var @case = ArrowTypeCases.Named(name);
        var values = Read(@case.Build(), @case.Field);

        var appender = ArrowTypeMap.CompileAppender(@case.Field);
        appender.Reserve(1);
        foreach (var value in values) appender.Append(value);
        using var batch = Batch(@case.Field, appender.Build());

        ArrowBatchAssert.AssertBatchMatchesSchema(batch);
        Assert.Equal(values.Select(Describe), Read(batch.Column(0), @case.Field).Select(Describe));
    }

    private static List<object?> Read(IArrowArray column, Field field)
    {
        var read = ArrowTypeMap.CompileValueReader(column, field);
        return Enumerable.Range(0, column.Length).Select(i => read(i)).ToList();
    }

    /// <summary>A value as text that tells apart what Equals does not: a runtime type, a DateTime's kind, an array's bytes.</summary>
    private static string Describe(object? value) => value switch
    {
        null => "null",
        byte[] bytes => $"byte[] {Convert.ToHexString(bytes)}",
        DateTime dateTime => $"DateTime {dateTime.Ticks} {dateTime.Kind}",
        DateTimeOffset instant => $"DateTimeOffset {instant.Ticks} {instant.Offset}",
        string text => $"String {text}",
        IDictionary map => $"{map.GetType().Name} {{{string.Join(", ", map.Keys.Cast<object>().Select(k => $"{Describe(k)}: {Describe(map[k])}"))}}}",
        IEnumerable items => $"{items.GetType().Name} [{string.Join(", ", items.Cast<object?>().Select(Describe))}]",
        IFormattable f => $"{value.GetType().Name} {f.ToString(null, CultureInfo.InvariantCulture)}",
        _ => $"{value.GetType().Name} {value}"
    };
}
