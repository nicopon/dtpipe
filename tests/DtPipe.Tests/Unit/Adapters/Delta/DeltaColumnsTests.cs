using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using AwesomeAssertions;
using DeltaLake;
using DeltaLake.Tests;
using DtPipe.Adapters.Delta;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// A Delta schema read and written as the engines spell it, and the correspondence between its column types and
/// dtpipe's: exact in both directions, or refused naming the column and the way out.
/// </summary>
public sealed class DeltaColumnsTests
{
    public static TheoryData<string> Tables => new(Directory.GetDirectories(DeltaFixtures.PathOf("")).Select(Path.GetFileName)!);

    [Theory]
    [MemberData(nameof(Tables))]
    public void An_Engine_Written_Schema_Reads_And_Writes_Back_Unchanged(string table)
    {
        var schemaString = FirstMetadata(table).SchemaString;

        var written = DeltaSchema.Write(DeltaSchema.Parse(schemaString));

        JsonNode.DeepEquals(JsonNode.Parse(written), JsonNode.Parse(schemaString)).Should().BeTrue(written);
    }

    [Fact]
    public async Task A_Table_Of_Every_Accepted_Type_Gives_The_Columns_That_Hold_It()
    {
        var snapshot = await DeltaFixtures.ReplayAsync("simple");

        var columns = DeltaColumns.ToPipeColumns(snapshot.Schema);

        columns.Select(c => (c.Name, c.ClrType, c.IsNullable)).Should().Equal(
            ("flag", typeof(bool), true),
            ("tiny", typeof(sbyte), true),
            ("small", typeof(short), true),
            ("id", typeof(int), true),
            ("big", typeof(long), true),
            ("ratio", typeof(float), true),
            ("measure", typeof(double), true),
            ("amount", typeof(decimal), true),
            ("label", typeof(string), true),
            ("payload", typeof(byte[]), true),
            ("day", typeof(DateOnly), true),
            ("at", typeof(DateTimeOffset), true),
            ("scores", typeof(List<int>), true));
        columns.Single(c => c.Name == "amount").Should().Match<PipeColumnInfo>(c => c.Precision == 10 && c.Scale == 2);
    }

    [Fact]
    public async Task A_Timestamp_Without_Zone_Is_A_Wall_Clock()
    {
        var snapshot = await DeltaFixtures.ReplayAsync("timestamp_ntz");

        DeltaColumns.ToPipeColumns(snapshot.Schema).Should().Contain(c => c.ClrType == typeof(DateTime));
        DeltaColumns.ToArrowSchema(snapshot.Schema).FieldsList.Select(f => f.DataType).OfType<TimestampType>()
            .Should().ContainSingle().Which.Timezone.Should().BeNullOrEmpty();
    }

    [Fact]
    public async Task A_Table_Of_Every_Accepted_Type_Writes_Back_The_Same_Schema()
    {
        var schema = (await DeltaFixtures.ReplayAsync("simple")).Schema;

        var again = DeltaColumns.FromPipeColumns(DeltaColumns.ToPipeColumns(schema));

        again.Fields.Select(f => (f.Name, f.Type, f.Nullable)).Should().Equal(schema.Fields.Select(f => (f.Name, f.Type, f.Nullable)));
    }

    [Theory]
    [InlineData("""{"type":"struct","fields":[{"name":"s","type":"integer","nullable":true}]}""", "struct")]
    [InlineData("""{"type":"map","keyType":"string","valueType":"long","valueContainsNull":true}""", "map<string,long>")]
    [InlineData("""{"type":"array","elementType":{"type":"array","elementType":"integer","containsNull":true},"containsNull":true}""", "array of array<integer>")]
    [InlineData("\"variant\"", "variant")]
    [InlineData("\"void\"", "void")]
    [InlineData("\"interval\"", "interval")]
    [InlineData("\"decimal(39,2)\"", "decimal(39,2)")]
    public void A_Delta_Type_Without_A_Column_Type_Is_Refused_Naming_The_Column(string type, string spelled)
    {
        var schema = DeltaSchema.Parse($$$"""{"type":"struct","fields":[{"name":"odd col","type":{{{type}}},"nullable":true,"metadata":{}}]}""");

        var map = () => DeltaColumns.ToPipeColumns(schema);

        map.Should().Throw<NotSupportedException>().WithMessage($"Delta column 'odd col' is of type {spelled},*");
    }

    [Theory]
    [InlineData("decimal", 10, 0)]
    [InlineData("decimal(38, 18)", 38, 18)]
    [InlineData("decimal(5,5)", 5, 5)]
    public void A_Decimal_Reads_At_Its_Declared_Width(string type, int precision, int scale)
        => DeltaSchema.Parse($$$"""{"type":"struct","fields":[{"name":"d","type":"{{{type}}}","nullable":true,"metadata":{}}]}""")
            .Fields[0].Type.Should().Be(new DeltaDecimalType(precision, scale));

    [Theory]
    [InlineData("""{"type":"array"}""")]
    [InlineData("""[1]""")]
    [InlineData("""{"type":"struct","fields":[{"name":"d","type":"decimal(99999999999,1)","nullable":true}]}""")]
    [InlineData("not json")]
    public void A_Schema_The_Protocol_Does_Not_Define_Is_Refused(string schemaString)
    {
        var parse = () => DeltaSchema.Parse(schemaString);

        parse.Should().Throw<InvalidDataException>();
    }

    public static TheoryData<Field, string> AcceptedArrowFields => new()
    {
        { new Field("c", BooleanType.Default, true), "boolean" },
        { new Field("c", Int8Type.Default, true), "byte" },
        { new Field("c", Int16Type.Default, true), "short" },
        { new Field("c", Int32Type.Default, true), "integer" },
        { new Field("c", Int64Type.Default, true), "long" },
        { new Field("c", FloatType.Default, true), "float" },
        { new Field("c", DoubleType.Default, true), "double" },
        { new Field("c", new Decimal128Type(12, 3), true), "decimal(12,3)" },
        { new Field("c", new Decimal256Type(38, 0), true), "decimal(38,0)" },
        { new Field("c", StringType.Default, true), "string" },
        { new Field("c", LargeStringType.Default, true), "string" },
        { new Field("c", BinaryType.Default, true), "binary" },
        { new Field("c", new FixedSizeBinaryType(4), true), "binary" },
        { new Field("c", Date32Type.Default, true), "date" },
        { new Field("c", new TimestampType(TimeUnit.Microsecond, "UTC"), true), "timestamp" },
        { new Field("c", new TimestampType(TimeUnit.Millisecond, "Europe/Paris"), true), "timestamp" },
        { new Field("c", new TimestampType(TimeUnit.Microsecond, (string?)null), true), "timestamp_ntz" },
        { new Field("c", new ListType(new Field("item", Int32Type.Default, true)), true), "array<integer>" },
        { Extension("arrow.bool8", Int8Type.Default), "boolean" },
    };

    [Theory]
    [MemberData(nameof(AcceptedArrowFields))]
    public void An_Arrow_Type_Becomes_The_Delta_Type_That_Holds_It(Field field, string spelled)
        => DeltaColumns.FromArrowSchema(new Schema([field], null)).Fields[0].Type.Spell().Should().Be(spelled);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_List_Keeps_Whether_Its_Elements_Can_Be_Null(bool nullable)
    {
        var field = new Field("c", new ListType(new Field("item", Int64Type.Default, nullable)), false);

        var column = DeltaColumns.FromArrowSchema(new Schema([field], null)).Fields[0];

        column.Nullable.Should().BeFalse();
        column.Type.Should().Be(new DeltaArrayType(new DeltaPrimitiveType("long"), nullable));
    }

    public static TheoryData<Field, string> RefusedArrowFields => new()
    {
        { new Field("c", UInt32Type.Default, true), "*unsigned integer*CAST(… AS BIGINT)*" },
        { Extension("arrow.uuid", new FixedSizeBinaryType(16)), "*a UUID*CAST(… AS VARCHAR)*" },
        { Extension("arrow.opaque", BinaryType.Default), "*arrow.opaque*" },
        { new Field("c", new Time64Type(TimeUnit.Microsecond), true), "*time of day*CAST(… AS VARCHAR)*" },
        { new Field("c", new TimestampType(TimeUnit.Nanosecond, "UTC"), true), "*nanoseconds*microsecond*" },
        { new Field("c", new Decimal256Type(50, 2), true), "*decimal(50, 2)*38 digits*" },
        { new Field("c", new StructType([new Field("x", Int32Type.Default, true)]), true), "*Delta has no type for it here*" },
        { new Field("c", new ListType(new Field("item", new ListType(new Field("item", Int32Type.Default, true)), true)), true), "*a list of*" },
        { new Field("c", Date64Type.Default, true), "*Delta has no type for it here*" },
    };

    [Theory]
    [MemberData(nameof(RefusedArrowFields))]
    public void An_Arrow_Type_Delta_Cannot_Hold_Is_Refused_With_Its_Way_Out(Field field, string message)
    {
        var map = () => DeltaColumns.FromArrowSchema(new Schema([field], null));

        map.Should().Throw<NotSupportedException>().WithMessage("Column 'c' is *, which a Delta table cannot hold.*")
            .And.Message.Should().Match(message);
    }

    [Theory]
    [InlineData("two words")]
    [InlineData("a,b")]
    [InlineData("a;b")]
    [InlineData("a=b")]
    [InlineData("f(x)")]
    [InlineData("tab\there")]
    [InlineData("")]
    public void A_Name_Delta_Cannot_Hold_Without_Column_Mapping_Is_Refused(string name)
    {
        var map = () => DeltaColumns.FromArrowSchema(new Schema([new Field(name, Int32Type.Default, true)], null));

        map.Should().Throw<NotSupportedException>().WithMessage($"Column '{name}' cannot be a Delta column name*");
    }

    [Fact]
    public void Names_That_Differ_Only_By_Case_Are_Refused()
    {
        var map = () => DeltaColumns.FromArrowSchema(new Schema(
            [new Field("Id", Int32Type.Default, true), new Field("id", Int32Type.Default, true)], null));

        map.Should().Throw<NotSupportedException>().WithMessage("Column 'id' differs from 'Id' only by case*");
    }

    private static Field Extension(string name, IArrowType storage)
        => new("c", storage, true, [new KeyValuePair<string, string>(ArrowExtensionInfo.NameKey, name)]);

    private static DeltaMetadata FirstMetadata(string table)
    {
        var commit = File.ReadAllBytes(Path.Combine(DeltaFixtures.PathOf(table), "_delta_log", "00000000000000000000.json"));
        return DeltaLogJson.ReadActions(commit, table).Select(a => a.Metadata).OfType<DeltaMetadata>().Single();
    }
}
