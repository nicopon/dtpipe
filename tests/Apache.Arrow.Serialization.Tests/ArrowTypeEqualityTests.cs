using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using Xunit;

namespace Apache.Arrow.Serialization.Tests;

/// <summary>
/// Two types are one or differ, the same alone as nested in every parent, and a facet a caller leaves out takes that
/// difference and no other.
/// </summary>
public class ArrowTypeEqualityTests
{
    private const ArrowTypeFacets All = ArrowTypeFacets.DecimalPrecision | ArrowTypeFacets.ZoneName | ArrowTypeFacets.Extension;

    private static readonly Dictionary<string, (Field A, Field B, ArrowTypeFacets TakenBy)> Pairs = new()
    {
        ["decimal precision"] = (V(new Decimal128Type(10, 2)), V(new Decimal128Type(38, 2)), ArrowTypeFacets.DecimalPrecision),
        ["narrow decimal precision"] = (V(new Decimal32Type(8, 2)), V(new Decimal32Type(9, 2)), ArrowTypeFacets.DecimalPrecision),
        ["decimal scale"] = (V(new Decimal128Type(10, 2)), V(new Decimal128Type(10, 3)), ArrowTypeFacets.None),
        ["narrow decimal scale"] = (V(new Decimal32Type(9, 2)), V(new Decimal32Type(9, 3)), ArrowTypeFacets.None),
        ["decimal storage"] = (V(new Decimal32Type(9, 2)), V(new Decimal64Type(9, 2)), ArrowTypeFacets.None),
        ["decimal and binary of its width"] = (V(new Decimal32Type(9, 2)), V(new FixedSizeBinaryType(4)), ArrowTypeFacets.None),
        ["fixed width"] = (V(new FixedSizeBinaryType(16)), V(new FixedSizeBinaryType(8)), ArrowTypeFacets.None),
        ["zone name"] = (V(Moment(TimeUnit.Microsecond, "UTC")), V(Moment(TimeUnit.Microsecond, "Europe/Paris")), ArrowTypeFacets.ZoneName),
        ["zone or none"] = (V(Moment(TimeUnit.Microsecond, "UTC")), V(Moment(TimeUnit.Microsecond, null)), ArrowTypeFacets.None),
        ["timestamp unit"] = (V(Moment(TimeUnit.Millisecond, null)), V(Moment(TimeUnit.Microsecond, null)), ArrowTypeFacets.None),
        ["time unit"] = (V(new Time32Type(TimeUnit.Second)), V(new Time32Type(TimeUnit.Millisecond)), ArrowTypeFacets.None),
        ["duration unit"] = (V(DurationType.Second), V(DurationType.Millisecond), ArrowTypeFacets.None),
        ["interval unit"] = (V(IntervalType.YearMonth), V(IntervalType.DayTime), ArrowTypeFacets.None),
        ["integer width"] = (V(Int32Type.Default), V(Int64Type.Default), ArrowTypeFacets.None),
        ["struct field name"] = (V(new StructType([V(Int32Type.Default)])), V(new StructType([new Field("w", Int32Type.Default, true)])), ArrowTypeFacets.None),
        ["struct field count"] = (V(new StructType([V(Int32Type.Default)])), V(new StructType([V(Int32Type.Default), new Field("w", Int32Type.Default, true)])), ArrowTypeFacets.None),
        ["fixed list size"] = (V(new FixedSizeListType(Int32Type.Default, 2)), V(new FixedSizeListType(Int32Type.Default, 3)), ArrowTypeFacets.None),
        ["dictionary index"] = (V(new DictionaryType(Int8Type.Default, StringType.Default, false)), V(new DictionaryType(Int32Type.Default, StringType.Default, false)), ArrowTypeFacets.None),
        ["uuid"] = (Tagged(new FixedSizeBinaryType(16), "arrow.uuid"), V(new FixedSizeBinaryType(16)), ArrowTypeFacets.Extension),
        ["bool8"] = (Tagged(Int8Type.Default, "arrow.bool8"), V(Int8Type.Default), ArrowTypeFacets.Extension),
    };

    private static readonly Dictionary<string, Func<Field, IArrowType>> Parents = new()
    {
        ["list"] = f => new ListType(f),
        ["large list"] = f => new LargeListType(f),
        ["fixed size list"] = f => new FixedSizeListType(f, 2),
        ["struct"] = f => new StructType([f]),
        ["map value"] = f => new MapType(new Field("key", StringType.Default, false), f),
    };

    public static TheoryData<string> Names => new(Pairs.Keys);

    [Theory]
    [MemberData(nameof(Names))]
    public void A_Difference_Counts_At_Every_Depth_Unless_Its_Facet_Is_Left_Out(string name)
    {
        var (a, b, takenBy) = Pairs[name];
        Check(a, b, takenBy);
        foreach (var (_, parent) in Parents) Check(V(parent(a)), V(parent(b)), takenBy);
    }

    private static void Check(Field a, Field b, ArrowTypeFacets takenBy)
    {
        Assert.True(ArrowTypeEquality.Same(a, new Field("other", a.DataType, false, a.HasMetadata ? a.Metadata : null)));
        Assert.False(ArrowTypeEquality.Same(a, b));
        Assert.False(ArrowTypeEquality.Same(b, a));
        Assert.False(ArrowTypeEquality.Same(a, b, All & ~takenBy));
        Assert.Equal(takenBy != ArrowTypeFacets.None, ArrowTypeEquality.Same(a, b, takenBy));
        Assert.Equal(takenBy != ArrowTypeFacets.None, ArrowTypeEquality.Same(a, b, All));
    }

    [Fact]
    public void Nullability_And_The_Name_Of_A_List_Child_Are_No_Part_Of_A_Type()
        => Assert.True(ArrowTypeEquality.Same(
            new ListType(new Field("item", Int32Type.Default, true)), new ListType(new Field("element", Int32Type.Default, false))));

    private static Field V(IArrowType type) => new("v", type, true);

    private static Field Tagged(IArrowType type, string extension)
        => new("v", type, true, new Dictionary<string, string> { [ArrowExtensionInfo.NameKey] = extension });

    private static TimestampType Moment(TimeUnit unit, string? zone) => new(unit, zone);
}
