using System.Collections;
using System.Globalization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Tests.Unit.Conformance;
using Xunit;

namespace Apache.Arrow.Serialization.Tests;

/// <summary>
/// A column read through <see cref="ArrowTypeMap.CompileValueReader"/> gives, cell by cell, what
/// <see cref="ArrowTypeMap.GetValue"/> gives: the same value of the same type, null for a null, the same
/// exception where it throws. The conformance table's catalogue holds one case per Arrow type, so a type
/// added there is read here too; the cases below add what only a field's metadata tells apart.
/// </summary>
public class CompileValueReaderTests
{
    private const string Extension = ArrowExtensionInfo.NameKey;
    private static readonly Guid Uuid = Guid.Parse("6f9619ff-8b86-d011-b42d-00c04fc964ff");

    public static TheoryData<string> CatalogueCases()
    {
        var names = new TheoryData<string>();
        foreach (var @case in ArrowTypeCases.All) names.Add(@case.Name);
        return names;
    }

    [Theory]
    [MemberData(nameof(CatalogueCases))]
    public void A_Column_Reads_As_GetValue_Reads_It(string name)
    {
        var @case = ArrowTypeCases.Named(name);
        AssertSameReading(@case.Build(), @case.Field);
    }

    /// <summary>A slice starts its values and its validity at an offset that a reader must apply to both.</summary>
    [Theory]
    [MemberData(nameof(CatalogueCases))]
    public void A_Slice_Reads_As_GetValue_Reads_It(string name)
    {
        var @case = ArrowTypeCases.Named(name);
        var column = @case.Build();
        AssertSameReading(ArrowArrayFactory.Slice(column, 1, column.Length - 1), @case.Field);
    }

    public static TheoryData<string> ReadingCases()
    {
        var names = new TheoryData<string>();
        foreach (var reading in ArrowTypeCases.Readings) names.Add(reading.Name);
        return names;
    }

    /// <summary>
    /// A nested, sliced or dictionary-encoded column reads as the value written out for it, through
    /// <c>GetValue</c> and through the compiled reader: the two share the code of a nested type, so
    /// comparing one to the other would pass when both are wrong.
    /// </summary>
    [Theory]
    [MemberData(nameof(ReadingCases))]
    public void A_Column_Reads_As_Its_Expected_Value(string name)
    {
        var reading = ArrowTypeCases.Readings.Single(r => r.Name == name);
        var column = reading.Column();
        Assert.Equal(reading.Expected.Length, column.Length);

        var cells = Enumerable.Range(0, column.Length).Select(i => ConformanceValue.Of(ArrowTypeMap.GetValue(column, i, reading.Field)));
        Assert.Equal(reading.Expected, cells);

        if (reading.Field is null) return;
        var read = ArrowTypeMap.CompileValueReader(column, reading.Field);
        Assert.Equal(reading.Expected, Enumerable.Range(0, column.Length).Select(i => ConformanceValue.Of(read(i))));
    }

    public static TheoryData<string> UnheldCases()
    {
        var names = new TheoryData<string>();
        foreach (var @case in ArrowTypeCases.Unheld) names.Add(@case.Name);
        return names;
    }

    /// <summary>
    /// A decimal cell no <see cref="decimal"/> reads without loss, or past its column's precision, is
    /// refused naming the column by both readings, never rounded, truncated or read whole; the cell before
    /// it reads. A slice reads the refused cell at its own offset.
    /// </summary>
    [Theory]
    [MemberData(nameof(UnheldCases))]
    public void A_Decimal_No_Decimal_Holds_Is_Refused_Whole_And_Sliced(string name)
    {
        var @case = ArrowTypeCases.Unheld.Single(c => c.Name == name);
        var column = @case.Build();

        foreach (var (array, index) in new[] { (column, 1), (ArrowArrayFactory.Slice(column, 1, column.Length - 1), 0) })
        {
            var read = ArrowTypeMap.CompileValueReader(array, @case.Field);
            foreach (var cell in new Func<object?>[] { () => ArrowTypeMap.GetValue(array, index, @case.Field), () => read(index) })
            {
                var refusal = Assert.Throws<ArrowValueException>(cell);
                Assert.Equal("v", refusal.Column);
                Assert.Equal(nameof(OverflowException), refusal.CauseTypeName);
            }
            Assert.Null(read(index + 1));
            AssertSameReading(array, @case.Field);
        }

        Assert.IsType<decimal>(ArrowTypeMap.CompileValueReader(column, @case.Field)(0));
    }

    public static TheoryData<string> OutsideADayCases()
    {
        var names = new TheoryData<string>();
        foreach (var @case in ArrowTypeCases.OutsideADay) names.Add(@case.Name);
        return names;
    }

    /// <summary>
    /// A time of day outside a day, from 0 to 24 hours excluded in the field's unit, is refused naming the
    /// column by both readings, never read as midnight or left to <see cref="TimeOnly"/>'s own fault; the cell
    /// before it reads. A slice reads the refused cell at its own offset.
    /// </summary>
    [Theory]
    [MemberData(nameof(OutsideADayCases))]
    public void A_Time_Outside_A_Day_Is_Refused_Whole_And_Sliced(string name)
    {
        var @case = ArrowTypeCases.OutsideADay.Single(c => c.Name == name);
        var column = @case.Build();

        foreach (var (array, index) in new[] { (column, 1), (ArrowArrayFactory.Slice(column, 1, column.Length - 1), 0) })
        {
            var read = ArrowTypeMap.CompileValueReader(array, @case.Field);
            foreach (var cell in new Func<object?>[] { () => ArrowTypeMap.GetValue(array, index, @case.Field), () => read(index) })
            {
                var refusal = Assert.Throws<ArrowValueException>(cell);
                Assert.Equal("v", refusal.Column);
                Assert.Equal(@case.Field.DataType, refusal.ArrowType);
            }
            Assert.Null(read(index + 1));
            AssertSameReading(array, @case.Field);
        }

        Assert.Equal(TimeOnly.FromTimeSpan(TimeSpan.FromHours(1)), ArrowTypeMap.CompileValueReader(column, @case.Field)(0));
    }

    /// <summary>
    /// A struct reads as a dictionary a script reaches by any casing (<c>row.payload.Severity</c>), so two
    /// fields whose names match, case ignored, would leave one of them unread: the struct is refused, naming both.
    /// </summary>
    [Fact]
    public void A_Struct_Whose_Fields_Differ_Only_By_Case_Is_Refused_Naming_Both()
    {
        var column = ArrowTypeCases.BuildCaseCollision();
        var field = new Field("payload", ArrowTypeCases.CaseCollision, true);
        var read = ArrowTypeMap.CompileValueReader(column, field);

        foreach (var cell in new Func<object?>[] { () => ArrowTypeMap.GetValue(column, 0, field), () => read(0) })
        {
            var refusal = Assert.Throws<ArrowValueException>(cell);
            Assert.Contains("'a'", refusal.Message);
            Assert.Contains("'A'", refusal.Message);
            Assert.Equal("payload", refusal.Column);
        }

        Assert.Null(ArrowTypeMap.GetValue(column, 1, field));
        Assert.Null(read(1));
    }

    /// <summary>
    /// Such a struct has no reading, so a gate refuses it from the schema, rows or none, wherever it is nested,
    /// with the cause a reading of one of its rows gives.
    /// </summary>
    [Fact]
    public void A_Struct_Whose_Fields_Differ_Only_By_Case_Has_No_Reading_Wherever_It_Is_Nested()
    {
        const string cause = "fields 'a' and 'A' have the same name, case ignored";
        var collision = ArrowTypeCases.CaseCollision;
        IArrowType[] holders =
        [
            collision,
            new ListType(new Field("item", collision, true)),
            new StructType([new Field("inner", collision, true)]),
            new MapType(new Field("key", StringType.Default, false), new Field("value", collision, true)),
            new DictionaryType(Int32Type.Default, collision, false),
        ];

        foreach (var holder in holders)
        {
            Assert.False(ArrowTypeMap.HasValueReading(holder), holder.Name);
            Assert.Equal(cause, ArrowTypeMap.SameNameFields(holder));
        }

        var distinct = new StructType([new Field("a", Int32Type.Default, true), new Field("b", Int32Type.Default, true)]);
        Assert.True(ArrowTypeMap.HasValueReading(distinct));
        Assert.Null(ArrowTypeMap.SameNameFields(distinct));
    }

    [Fact]
    public void A_Struct_Is_Read_By_Any_Casing_Of_A_Field_Name()
    {
        var @case = ArrowTypeCases.Named("struct");
        var row = Assert.IsAssignableFrom<IDictionary<string, object?>>(ArrowTypeMap.GetValue(@case.Build(), 0, @case.Field));
        Assert.Equal(1, row["A"]);
        Assert.Equal("x", row["B"]);
    }

    private static readonly Dictionary<string, (Field Field, Func<IArrowArray> Build)> Metadata = new()
    {
        ["opaque int128 over variable binary"] = (
            Logical(BinaryType.Default, typeof(Int128)),
            () => new BinaryArray.Builder().Append(ArrowOpaqueCodec.Encode(Int128.MaxValue)).AppendNull().Append("abc"u8).Build()),
        ["opaque of a vendor the codec does not know"] = (
            F(new FixedSizeBinaryType(4), (Extension, "arrow.opaque"), (ArrowExtensionInfo.MetadataKey, "{\"type_name\":\"x\",\"vendor_name\":\"Other\"}")),
            () => Fixed(4, [1, 2, 3, 4])),
        ["opaque over int8"] = (
            Logical(Int8Type.Default, typeof(Int128)),
            () => new Int8Array.Builder().Append(3).AppendNull().Build()),
        ["uuid over variable binary"] = (
            F(BinaryType.Default, (Extension, "arrow.uuid")),
            () => new BinaryArray.Builder().Append(ArrowTypeMap.ToArrowUuidBytes(Uuid)).AppendNull().Build()),
        ["uuid over sixteen bytes"] = (
            F(new FixedSizeBinaryType(16), (Extension, "arrow.uuid")),
            () => Fixed(16, ArrowTypeMap.ToArrowUuidBytes(Uuid))),
        ["uuid over eight bytes"] = (
            F(new FixedSizeBinaryType(8), (Extension, "arrow.uuid")),
            () => Fixed(8, [1, 2, 3, 4, 5, 6, 7, 8])),
        ["bool8 over int16"] = (
            F(Int16Type.Default, (Extension, "arrow.bool8")),
            () => new Int16Array.Builder().Append(1).AppendNull().Build()),
        ["bool8 of zero and a negative"] = (
            F(Int8Type.Default, (Extension, "arrow.bool8")),
            () => new Int8Array.Builder().Append(0).Append(-1).AppendNull().Build()),
        ["an extension with an empty name"] = (
            F(new FixedSizeBinaryType(16), (Extension, "")),
            () => Fixed(16, ArrowTypeMap.ToArrowUuidBytes(Uuid))),
        ["metadata that names no extension"] = (
            F(Int32Type.Default, ("comment", "x")),
            () => new Int32Array.Builder().Append(7).AppendNull().Build()),
        ["undeclared decimal256"] = (
            new Field("v", new Decimal256Type(38, 18), true, ArrowTypeMap.DefaultDecimal.Metadata),
            () => new Decimal256Array.Builder(new Decimal256Type(38, 18)).Append(4.29m).AppendNull().Build()),
        ["a column with no null"] = (
            F(Int32Type.Default),
            () => new Int32Array.Builder().Append(1).Append(2).Build()),
    };

    public static TheoryData<string> MetadataCases()
    {
        var names = new TheoryData<string>();
        foreach (var name in Metadata.Keys) names.Add(name);
        return names;
    }

    [Theory]
    [MemberData(nameof(MetadataCases))]
    public void A_Field_Reads_As_GetValue_Reads_It(string name)
    {
        var (field, build) = Metadata[name];
        AssertSameReading(build(), field);
    }

    [Theory]
    [InlineData("bool8 of zero and a negative", typeof(bool))]
    [InlineData("bool8 over int16", typeof(short))]
    [InlineData("uuid over sixteen bytes", typeof(Guid))]
    [InlineData("uuid over eight bytes", typeof(byte[]))]
    [InlineData("uuid over variable binary", typeof(byte[]))]
    public void An_Extension_Tag_Names_The_Type_Its_Cells_Read_As(string name, Type expected)
    {
        var (field, build) = Metadata[name];
        Assert.Equal(expected, ArrowTypeMap.GetClrTypeFromField(field));
        Assert.IsType(expected, ArrowTypeMap.GetValue(build(), 0, field));
    }

    private static void AssertSameReading(IArrowArray array, Field field)
    {
        var reader = ArrowTypeMap.CompileValueReader(array, field);
        for (var i = 0; i < array.Length; i++)
        {
            var index = i;
            Assert.Equal(Describe(() => ArrowTypeMap.GetValue(array, index, field)), Describe(() => reader(index)));
        }
    }

    /// <summary>A reading as text that tells apart what Equals does not: a runtime type, a DateTime's kind, an array's bytes.</summary>
    private static string Describe(Func<object?> read)
    {
        try { return Describe(read()); }
        catch (Exception e) { return $"throws {e.GetType().Name}: {e.Message}"; }
    }

    private static string Describe(object? value) => value switch
    {
        null => "null",
        byte[] bytes => $"byte[] {Convert.ToHexString(bytes)}",
        DateTime dateTime => $"DateTime {dateTime.Ticks} {dateTime.Kind}",
        DateTimeOffset instant => $"DateTimeOffset {instant.Ticks} {instant.Offset}",
        string text => $"String {text}",
        IDictionary map => $"{map.GetType().Name} {{{string.Join(", ", map.Keys.Cast<object>().Select(k => $"{Describe(k)}: {Describe(map[k])}"))}}}",
        IEnumerable items => $"{items.GetType().Name} [{string.Join(", ", items.Cast<object?>().Select(Describe))}]",
        _ => $"{value.GetType().Name} {Convert.ToString(value, CultureInfo.InvariantCulture)}"
    };

    private static Field F(IArrowType type, params (string Key, string Value)[] metadata)
        => new("v", type, true, metadata.Length == 0 ? null : metadata.Select(m => KeyValuePair.Create(m.Key, m.Value)));

    /// <summary>The metadata a CLR type's logical form carries, over another storage.</summary>
    private static Field Logical(IArrowType storage, Type clrType)
        => new("v", storage, true, ArrowTypeMap.GetLogicalType(clrType).Metadata);

    private static IArrowArray Fixed(int width, byte[] value)
    {
        var builder = new Reflection.FixedSizeBinaryArrayBuilder(width);
        builder.Append(value);
        builder.AppendNull();
        return builder.Build();
    }
}
