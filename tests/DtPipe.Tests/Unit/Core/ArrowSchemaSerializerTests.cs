using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Tests.Unit.Conformance;
using Xunit;

namespace DtPipe.Tests.Unit.Core;

/// <summary>
/// The schema text is what a contract hashes and a schema file keeps: a type it cannot spell must
/// refuse, and a type it spells must read back whole.
/// </summary>
public class ArrowSchemaSerializerTests
{
    private static Schema One(Field field) => new([field], null);

    private static Field RoundTrip(Field field)
        => ArrowSchemaSerializer.Deserialize(ArrowSchemaSerializer.SerializeCompact(One(field))).FieldsList[0];

    private static Field Uuid(string name) => ArrowTypeMap.GetField(name, ArrowTypeMap.GetLogicalType(typeof(Guid)));

    public static IEnumerable<object[]> Catalogue() => ArrowTypeCases.All.Select(c => new object[] { c.Name });

    // ── The catalogue ────────────────────────────────────────────────────────

    [Theory]
    [MemberData(nameof(Catalogue))]
    public void Every_Catalogue_Type_Reads_Back_Whole(string name)
    {
        var field = ArrowTypeCases.Named(name).Field;

        AssertSame(field, RoundTrip(field));
    }

    // ── What the form lost ───────────────────────────────────────────────────

    [Fact]
    public void A_List_Keeps_The_Whole_Field_Of_Its_Element()
    {
        var element = new Field("elem", Int32Type.Default, false, new Dictionary<string, string> { ["k"] = "v" });
        foreach (var type in new IArrowType[] { new ListType(element), new LargeListType(element), new FixedSizeListType(element, 3) })
            AssertSame(new Field("c", type, true), RoundTrip(new Field("c", type, true)));
    }

    [Fact]
    public void A_List_Of_Uuid_Keeps_The_Uuid_Mark_On_Its_Element()
    {
        var read = RoundTrip(new Field("c", new ListType(Uuid("item")), true));

        var element = ((ListType)read.DataType).ValueField;
        Assert.Equal("arrow.uuid", element.Metadata["ARROW:extension:name"]);
    }

    [Fact]
    public void Decimal32_And_Decimal64_Are_Not_Spelled_As_Fixed_Size_Binary()
    {
        Assert.Equal(new Decimal32Type(9, 2).Precision, ((Decimal32Type)RoundTrip(new Field("c", new Decimal32Type(9, 2), true)).DataType).Precision);
        Assert.Equal(new Decimal64Type(18, 3).Scale, ((Decimal64Type)RoundTrip(new Field("c", new Decimal64Type(18, 3), true)).DataType).Scale);
    }

    [Fact]
    public void A_Map_Keeps_Whether_Its_Keys_Are_Sorted()
    {
        var sorted = new MapType(StringType.Default, Int32Type.Default, true, keySorted: true);

        var read = (MapType)RoundTrip(new Field("c", sorted, true)).DataType;

        Assert.True(read.KeySorted);
    }

    [Fact]
    public void A_Dictionary_Keeps_Its_Index_Its_Values_And_Its_Order()
    {
        var type = new DictionaryType(Int16Type.Default, new ListType(Int32Type.Default), true);

        var read = (DictionaryType)RoundTrip(new Field("c", type, true)).DataType;

        Assert.IsType<Int16Type>(read.IndexType);
        Assert.IsType<ListType>(read.ValueType);
        Assert.True(read.Ordered);
    }

    [Fact]
    public void A_Type_The_Form_Cannot_Spell_Is_Refused_By_Name()
    {
        var unknown = new Field("odd", new UnknownType(), true);

        var column = Assert.Throws<NotSupportedException>(() => ArrowSchemaSerializer.SerializeCompact(One(unknown)));
        var nested = Assert.Throws<NotSupportedException>(
            () => ArrowSchemaSerializer.SerializeCompact(One(new Field("outer", new ListType(unknown), true))));

        Assert.Contains("odd", column.Message);
        Assert.Contains("unknown_for_test", column.Message);
        Assert.Contains("outer.odd", nested.Message);
    }

    [Theory]
    [InlineData("""{"fields":[{"name":"c","nullable":true,"type":"decimal512:1:1"}]}""", "decimal512:1:1")]
    [InlineData("""{"fields":[{"name":"c","nullable":true,"type":"varchar"}]}""", "varchar")]
    [InlineData("""{"fields":[{"name":"c","nullable":true,"type":"timestamp:fortnight"}]}""", "fortnight")]
    [InlineData("""{"fields":[{"name":"c","nullable":true,"type":"duration:fortnight"}]}""", "fortnight")]
    [InlineData("""{"fields":[{"name":"c","nullable":true,"type":"list","children":[{"name":"item","type":"varchar"}]}]}""", "c.item")]
    [InlineData("""{"fields":[{"name":"c","nullable":true}]}""", "no type")]
    [InlineData("""{"fields":[{"name":"c","nullable":true,"type":"list"}]}""", "element")]
    public void A_Name_The_Form_Does_Not_Know_Is_Refused_On_Reading(string json, string expected)
    {
        var ex = Assert.Throws<InvalidOperationException>(() => ArrowSchemaSerializer.Deserialize(json));

        Assert.Contains(expected, ex.Message);
        Assert.Contains("'c", ex.Message);
    }

    // ── The forms already written ────────────────────────────────────────────

    [Fact]
    public void A_List_Of_Plain_Element_Is_Written_As_It_Always_Was()
    {
        var text = ArrowSchemaSerializer.SerializeCompact(One(new Field("plain", new ListType(Int32Type.Default), true)));
        var large = ArrowSchemaSerializer.SerializeCompact(One(new Field("plain", new LargeListType(Int32Type.Default), true)));

        Assert.Equal("""{"fields":[{"name":"plain","nullable":true,"type":"list","children":[{"name":"item","nullable":true,"type":"int32"}]}]}""", text);
        Assert.Equal("""{"fields":[{"name":"plain","nullable":true,"type":"largelist","children":[{"name":"item","nullable":true,"type":"int32"}]}]}""", large);
    }

    [Fact]
    public void A_Map_Of_Unsorted_Keys_Is_Written_As_It_Always_Was()
    {
        var text = ArrowSchemaSerializer.SerializeCompact(
            One(new Field("map", new MapType(StringType.Default, Int32Type.Default), true)));

        Assert.Equal("""{"fields":[{"name":"map","nullable":true,"type":"map","children":[{"name":"key","nullable":false,"type":"utf8"},{"name":"value","nullable":true,"type":"int32"}]}]}""", text);
    }

    [Fact]
    public void A_List_Of_Uuid_Written_By_The_Published_Version_Reads_As_It_Did()
    {
        var read = Read("""{"fields":[{"name":"lu","nullable":true,"type":"list","children":[{"name":"item","nullable":true,"type":"fixedsizebinary:16"}]}]}""");

        var element = Assert.IsType<ListType>(read.DataType).ValueField;
        Assert.Equal(16, Assert.IsType<FixedSizeBinaryType>(element.DataType).ByteWidth);
        Assert.Null(element.Metadata);
    }

    [Fact]
    public void A_Decimal32_Written_By_The_Published_Version_Reads_As_Fixed_Size_Binary()
    {
        var narrow = Read("""{"fields":[{"name":"d32","nullable":true,"type":"fixedsizebinary:4"}]}""");
        var wide = Read("""{"fields":[{"name":"d64","nullable":true,"type":"fixedsizebinary:8"}]}""");

        Assert.Equal(4, Assert.IsType<FixedSizeBinaryType>(narrow.DataType).ByteWidth);
        Assert.Equal(8, Assert.IsType<FixedSizeBinaryType>(wide.DataType).ByteWidth);
    }

    [Fact]
    public void A_Map_Written_By_The_Published_Version_Reads_With_Unsorted_Keys()
    {
        var read = Read("""{"fields":[{"name":"map","nullable":true,"type":"map","children":[{"name":"key","nullable":false,"type":"utf8"},{"name":"value","nullable":true,"type":"int32"}]}]}""");

        var map = Assert.IsType<MapType>(read.DataType);
        Assert.False(map.KeySorted);
        Assert.IsType<Int32Type>(map.ValueField.DataType);
    }

    [Fact]
    public void A_Column_The_Published_Version_Wrote_As_Utf8_For_A_Type_It_Could_Not_Spell_Reads_As_Utf8()
    {
        // A dictionary, a fixed-size list and an interval, all of which the published version wrote this way.
        var read = Read("""{"fields":[{"name":"dict","nullable":true,"type":"utf8"}]}""");

        Assert.IsType<StringType>(read.DataType);
    }

    private static Field Read(string json) => ArrowSchemaSerializer.Deserialize(json).FieldsList[0];

    // ── Equality of two fields, type by type ─────────────────────────────────

    private static void AssertSame(Field expected, Field actual, string path = "")
    {
        path = path.Length == 0 ? expected.Name : path + "." + expected.Name;
        Assert.True(expected.Name == actual.Name, $"{path}: name {actual.Name}");
        Assert.True(expected.IsNullable == actual.IsNullable, $"{path}: nullable");
        Assert.True(
            Meta(expected).SequenceEqual(Meta(actual)),
            $"{path}: metadata {string.Join(",", Meta(actual))}");
        AssertSame(expected.DataType, actual.DataType, path);
    }

    private static IEnumerable<string> Meta(Field f)
        => (f.Metadata ?? new Dictionary<string, string>()).OrderBy(k => k.Key, StringComparer.Ordinal).Select(k => $"{k.Key}={k.Value}");

    private static void AssertSame(IArrowType expected, IArrowType actual, string path)
    {
        Assert.True(expected.GetType() == actual.GetType(), $"{path}: type {actual} ({actual.GetType().Name}) for {expected} ({expected.GetType().Name})");
        switch (expected)
        {
            case Decimal32Type d: Assert.Equal((d.Precision, d.Scale), ((Decimal32Type)actual).Let(a => (a.Precision, a.Scale))); break;
            case Decimal64Type d: Assert.Equal((d.Precision, d.Scale), ((Decimal64Type)actual).Let(a => (a.Precision, a.Scale))); break;
            case Decimal128Type d: Assert.Equal((d.Precision, d.Scale), ((Decimal128Type)actual).Let(a => (a.Precision, a.Scale))); break;
            case Decimal256Type d: Assert.Equal((d.Precision, d.Scale), ((Decimal256Type)actual).Let(a => (a.Precision, a.Scale))); break;
            case FixedSizeBinaryType b: Assert.Equal(b.ByteWidth, ((FixedSizeBinaryType)actual).ByteWidth); break;
            case TimestampType t:
                Assert.Equal((t.Unit, t.Timezone), ((TimestampType)actual).Let(a => (a.Unit, a.Timezone)));
                break;
            case Time32Type t: Assert.Equal(t.Unit, ((Time32Type)actual).Unit); break;
            case Time64Type t: Assert.Equal(t.Unit, ((Time64Type)actual).Unit); break;
            case DurationType t: Assert.Equal(t.Unit, ((DurationType)actual).Unit); break;
            case IntervalType t: Assert.Equal(t.Unit, ((IntervalType)actual).Unit); break;
            case DictionaryType d:
                var dictionary = (DictionaryType)actual;
                Assert.Equal(d.Ordered, dictionary.Ordered);
                AssertSame(d.IndexType, dictionary.IndexType, path + ".index");
                AssertSame(d.ValueType, dictionary.ValueType, path + ".values");
                break;
            case FixedSizeListType l: Assert.Equal(l.ListSize, ((FixedSizeListType)actual).ListSize); break;
            case MapType m: Assert.Equal(m.KeySorted, ((MapType)actual).KeySorted); break;
            case UnionType u:
                Assert.Equal(u.Mode, ((UnionType)actual).Mode);
                Assert.Equal(u.TypeIds.ToArray(), ((UnionType)actual).TypeIds.ToArray());
                break;
            case RunEndEncodedType r:
                AssertSame(r.RunEndsDataType, ((RunEndEncodedType)actual).RunEndsDataType, path + ".run_ends");
                AssertSame(r.ValuesDataType, ((RunEndEncodedType)actual).ValuesDataType, path + ".values");
                break;
        }

        if (expected is NestedType nested)
        {
            var other = (NestedType)actual;
            Assert.Equal(nested.Fields.Count, other.Fields.Count);
            for (var i = 0; i < nested.Fields.Count; i++)
                AssertSame(nested.Fields[i], other.Fields[i], path);
        }
    }

    /// <summary>A type no form spells.</summary>
    private sealed class UnknownType : ArrowType
    {
        public override ArrowTypeId TypeId => (ArrowTypeId)9999;
        public override string Name => "unknown_for_test";
        public override void Accept(IArrowTypeVisitor visitor) { }
    }
}

internal static class LetExtensions
{
    public static TResult Let<T, TResult>(this T value, Func<T, TResult> map) => map(value);
}
