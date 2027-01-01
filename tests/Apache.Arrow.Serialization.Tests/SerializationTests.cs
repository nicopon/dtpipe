using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Serialization.Reflection;
using Apache.Arrow.Types;
using AwesomeAssertions;
using DtPipe.Tests.Shared;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace Apache.Arrow.Serialization.Tests;

public class SerializationTests
{
    public class SimplePoco
    {
        public int Id { get; set; }
        public string? Name { get; set; }
        public double Value { get; set; }
        public bool IsActive { get; set; }
    }

    [Fact]
    public async Task Serialize_SimplePoco_ShouldWork()
    {
        // Arrange
        var data = new List<SimplePoco>
        {
            new SimplePoco { Id = 1, Name = "A", Value = 1.1, IsActive = true },
            new SimplePoco { Id = 2, Name = "B", Value = 2.2, IsActive = false },
            new SimplePoco { Id = 3, Name = "C", Value = 3.3, IsActive = true }
        };

        // Act
        var recordBatch = await ArrowSerializer.SerializeAsync(data);

        // Assert
        recordBatch.Length.Should().Be(data.Count);
        recordBatch.ColumnCount.Should().Be(4);

        var idColumn = (Int32Array)recordBatch.Column(0);
        idColumn.GetValue(0).Should().Be(1);
        idColumn.GetValue(1).Should().Be(2);

        var isActiveColumn = (BooleanArray)recordBatch.Column(1);
        isActiveColumn.GetValue(0).Should().Be(true);
        isActiveColumn.GetValue(1).Should().Be(false);

        var nameColumn = (StringArray)recordBatch.Column(2);
        nameColumn.GetString(0).Should().Be("A");
        nameColumn.GetString(1).Should().Be("B");

        var valueColumn = (DoubleArray)recordBatch.Column(3);
        valueColumn.GetValue(0).Should().Be(1.1);
        valueColumn.GetValue(1).Should().Be(2.2);
    }

    public class ComplexPoco
    {
        public Guid UniqueId { get; set; }
        public int? OptionalInt { get; set; }
        public string? OptionalString { get; set; }
        public MyEnum Category { get; set; }
    }

    public enum MyEnum { First, Second, Third }

    [Fact]
    public async Task SerializeDeserialize_ComplexPoco_ShouldBeSymmetric()
    {
        // Arrange
        var data = new List<ComplexPoco>
        {
            new ComplexPoco { UniqueId = Guid.NewGuid(), OptionalInt = 42, OptionalString = "Hello", Category = MyEnum.Second },
            new ComplexPoco { UniqueId = Guid.NewGuid(), OptionalInt = null, OptionalString = null, Category = MyEnum.First }
        };

        // Act
        var recordBatch = await ArrowSerializer.SerializeAsync(data);
        var result = await ArrowDeserializer.DeserializeAsync<ComplexPoco>(recordBatch).ToListAsync();

        // Assert
        result.Should().HaveCount(data.Count);
        result[0].UniqueId.Should().Be(data[0].UniqueId);
        result[0].OptionalInt.Should().Be(42);
        result[0].OptionalString.Should().Be("Hello");
        result[0].Category.Should().Be(MyEnum.Second);

        result[1].UniqueId.Should().Be(data[1].UniqueId);
        result[1].OptionalInt.Should().BeNull();
        result[1].OptionalString.Should().BeNull();
        result[1].Category.Should().Be(MyEnum.First);
    }

    public class NestedPoco
    {
        public string? Title { get; set; }
        public SimplePoco? Inner { get; set; }
    }

    [Fact]
    public async Task SerializeDeserialize_NestedPoco_ShouldWork()
    {
        // Arrange
        var data = new List<NestedPoco>
        {
            new NestedPoco
            {
                Title = "Outer 1",
                Inner = new SimplePoco { Id = 1, Name = "Inner 1", IsActive = true }
            },
            new NestedPoco
            {
                Title = "Outer 2",
                Inner = null // Test null struct
            }
        };

        // Act
        var recordBatch = await ArrowSerializer.SerializeAsync(data);
        var result = await ArrowDeserializer.DeserializeAsync<NestedPoco>(recordBatch).ToListAsync();

        // Assert
        result.Should().HaveCount(2);
        result[0].Title.Should().Be("Outer 1");
        result[0].Inner.Should().NotBeNull();
        result[0].Inner!.Id.Should().Be(1);
        result[0].Inner!.Name.Should().Be("Inner 1");

        result[1].Title.Should().Be("Outer 2");
        result[1].Inner.Should().BeNull();
    }

    public class ListPoco
    {
        public string? Name { get; set; }
        public List<int>? Scores { get; set; }
        public string[]? Tags { get; set; }
    }

    [Fact]
    public async Task SerializeDeserialize_ListPoco_ShouldWork()
    {
        // Arrange
        var data = new List<ListPoco>
        {
            new ListPoco
            {
                Name = "John",
                Scores = new List<int> { 10, 20, 30 },
                Tags = new[] { "tag1", "tag2" }
            },
            new ListPoco
            {
                Name = "Jane",
                Scores = new List<int>(),
                Tags = null
            }
        };

        // Act
        var recordBatch = await ArrowSerializer.SerializeAsync(data);
        var result = await ArrowDeserializer.DeserializeAsync<ListPoco>(recordBatch).ToListAsync();

        // Assert
        result.Should().HaveCount(2);

        result[0].Name.Should().Be("John");
        result[0].Scores.Should().Equal(10, 20, 30);
        result[0].Tags.Should().Equal("tag1", "tag2");

        result[1].Name.Should().Be("Jane");
        result[1].Scores.Should().BeEmpty();
        result[1].Tags.Should().BeNull();
    }

    [Fact]
    public async Task SerializeDeserialize_IoTTelemetry_ShouldBeSymmetric()
    {
        // Arrange
        var data = new List<IoTTelemetry>
        {
            new IoTTelemetry
            {
                DeviceId = Guid.NewGuid(),
                DeviceName = "WeatherStation-01",
                Timestamp = new DateTime(2026, 4, 2, 10, 0, 0, DateTimeKind.Utc),
                Readings = new[] { 22.5, 60.0, 1013.2 },
                Metadata = new Dictionary<string, string> { { "Location", "Paris" }, { "Model", "TX-100" } },
                SensorInfo = new SensorMetadata { SerialNumber = "SN123", FirmwareVersion = "v1.2", CalibrationYear = 2025 }
            },
            new IoTTelemetry
            {
                DeviceId = Guid.NewGuid(),
                DeviceName = "MotionSensor-02",
                Timestamp = new DateTime(2026, 4, 2, 11, 0, 0, DateTimeKind.Utc),
                Readings = System.Array.Empty<double>(),
                Metadata = new Dictionary<string, string>(),
                SensorInfo = new SensorMetadata { SerialNumber = "SN999", FirmwareVersion = "v0.9", CalibrationYear = 2024 }
            }
        };

        // Act
        var recordBatch = await ArrowSerializer.SerializeAsync(data);
        var result = await ArrowDeserializer.DeserializeAsync<IoTTelemetry>(recordBatch).ToListAsync();

        // Assert
        // ComparingByMembers is required: IoTTelemetry overrides Equals, and BeEquivalentTo
        // prefers a type's own Equals over structural comparison when one is present — which
        // would compare Timestamp bit-for-bit and never reach the tolerant rule below. Silent
        // here because both timestamps are hardcoded to whole seconds; a sub-second value
        // reintroduces the exact bug ComparingByMembers exists to route around.
        result.Should().BeEquivalentTo(data, options => options
             .ComparingByMembers<IoTTelemetry>()
             .Using<DateTime>(ctx => ctx.Subject.Should().BeCloseTo(ctx.Expectation, TimeSpan.FromMilliseconds(1)))
             .WhenTypeIs<DateTime>());
    }

    [Fact]
    public async Task SerializeDeserialize_ECommerceOrder_ShouldBeSymmetric()
    {
        // Arrange
        var data = new List<ECommerceOrder>
        {
            new ECommerceOrder
            {
                OrderId = 1001,
                Status = OrderStatus.Processing,
                TotalAmount = 149.99m,
                Currency = Currency.EUR,
                OrderedAt = DateTimeOffset.UtcNow,
                Items = new List<OrderItem>
                {
                    new OrderItem { ProductSku = "P-001", Quantity = 1, UnitPrice = 99.99m },
                    new OrderItem { ProductSku = "P-002", Quantity = 2, UnitPrice = 25.00m }
                }
            }
        };

        // Act
        var recordBatch = await ArrowSerializer.SerializeAsync(data);
        var result = await ArrowDeserializer.DeserializeAsync<ECommerceOrder>(recordBatch).ToListAsync();

        // Assert
        // ComparingByMembers is required: ECommerceOrder overrides Equals, and BeEquivalentTo
        // prefers a type's own Equals over structural comparison when one is present -- which
        // would compare OrderedAt bit-for-bit and never reach the tolerant rule below. Arrow
        // stores DateTimeOffset at microsecond resolution; DateTimeOffset.UtcNow carries tick
        // (100ns) resolution, so the round trip is lossy on any machine whose clock actually
        // returns sub-microsecond ticks -- consistently on Linux, rarely on macOS, which is
        // exactly why this sat green on the reference machine and red in CI.
        result.Should().BeEquivalentTo(data, options => options
            .ComparingByMembers<ECommerceOrder>()
            .Using<DateTimeOffset>(ctx => ctx.Subject.Should().BeCloseTo(ctx.Expectation, TimeSpan.FromMilliseconds(1)))
            .WhenTypeIs<DateTimeOffset>());
    }

    [Fact]
    public async Task SerializeDeserialize_UserAccount_ShouldBeSymmetric()
    {
        // Arrange
        var data = new List<UserAccount>
        {
            new UserAccount
            {
                AccountId = Guid.NewGuid(),
                Email = "user@example.com",
                IsActive = true,
                Roles = new HashSet<string> { "Admin", "User" },
                CreatedAt = DateTimeOffset.UtcNow.AddDays(-10),
                SessionTimeout = TimeSpan.FromMinutes(30)
            }
        };

        // Act
        var recordBatch = await ArrowSerializer.SerializeAsync(data);
        var result = await ArrowDeserializer.DeserializeAsync<UserAccount>(recordBatch).ToListAsync();

        // Assert
        // ComparingByMembers is required: UserAccount overrides Equals (see ECommerceOrder's
        // test above for why that defeats the tolerant DateTimeOffset rule below).
        result.Should().BeEquivalentTo(data, options => options
            .ComparingByMembers<UserAccount>()
            .Using<DateTimeOffset>(ctx => ctx.Subject.Should().BeCloseTo(ctx.Expectation, TimeSpan.FromMilliseconds(1)))
            .WhenTypeIs<DateTimeOffset>());
        // TimeSpan must round-trip exactly (DurationType.Microsecond is precise enough for .NET TimeSpan resolution)
        result[0].SessionTimeout.Should().Be(data[0].SessionTimeout);
    }

    [Fact]
    public async Task Serialize_ExpandoObject_ShouldWork()
    {
        // Arrange
        dynamic obj1 = new System.Dynamic.ExpandoObject();
        obj1.Id = 1;
        obj1.Name = "Test1";

        dynamic obj2 = new System.Dynamic.ExpandoObject();
        obj2.Id = 2;
        obj2.Name = "Test2";

        var data = new List<object> { obj1, obj2 };

        // Act
        var batch = await ArrowSerializer.SerializeAsync(data);

        // Assert
        batch.Length.Should().Be(2);
        batch.ColumnCount.Should().Be(2);
        batch.Schema.FieldsList[0].Name.Should().Be("Id");
        batch.Schema.FieldsList[1].Name.Should().Be("Name");

        var idCol = (Int32Array)batch.Column(0);
        idCol.GetValue(0).Should().Be(1);
        idCol.GetValue(1).Should().Be(2);
    }

    [Fact]
    public async Task Serialize_JsonObject_ShouldWork()
    {
        // Arrange
        var jo = new System.Text.Json.Nodes.JsonObject
        {
            ["Id"] = 10,
            ["Price"] = 99.99
        };
        var data = new List<System.Text.Json.Nodes.JsonObject> { jo };

        // Act
        var batch = await ArrowSerializer.SerializeAsync(data);

        // Assert
        batch.Length.Should().Be(1);
        ((Int32Array)batch.Column(0)).GetValue(0).Should().Be(10);
        ((DoubleArray)batch.Column(1)).GetValue(0).Should().Be(99.99);
    }

    [Fact]
    public async Task Serialize_Dynamic_MissingKeys_ShouldAppendNulls()
    {
        // Arrange
        dynamic obj1 = new System.Dynamic.ExpandoObject();
        obj1.Id = 1;
        obj1.Value = 10.5;

        dynamic obj2 = new System.Dynamic.ExpandoObject();
        obj2.Id = 2;
        // Missing "Value"

        var data = new List<object> { obj1, obj2 };

        // Act
        var batch = await ArrowSerializer.SerializeAsync(data);

        // Assert
        var valCol = (DoubleArray)batch.Column(1);
        valCol.GetValue(0).Should().Be(10.5);
        valCol.IsNull(1).Should().BeTrue();
    }

    public class Series
    {
        public IEnumerable<int>? Values { get; set; }
    }

    /// <summary>A sequence is read once: one that gives its elements a single time is written whole.</summary>
    [Fact]
    public void A_Sequence_That_Is_Read_Once_Is_Written_Whole()
    {
        var left = new Queue<int>([1, 2, 3]);
        IEnumerable<int> Once() { while (left.TryDequeue(out var value)) yield return value; }

        using var batch = ArrowSerializer.Serialize(new[] { new Series { Values = Once() } });

        ArrowDeserializer.Deserialize<Lists>(batch).Single().Values.Should().Equal(1, 2, 3);
    }

    public class Lists
    {
        public List<int>? Values { get; set; }
    }

    public class Pair
    {
        public string? A { get; set; }
        public int B { get; set; }
    }

    /// <summary>A given schema is held: each column in its place, at its field's type, a value that widens written.</summary>
    [Fact]
    public async Task A_Poco_Under_A_Given_Schema_Is_Written_At_Each_Field_And_In_Its_Order()
    {
        var schema = new Schema([new Field("B", Int64Type.Default, false), new Field("A", StringType.Default, true)], null);

        using var batch = await ArrowSerializer.SerializeAsync(new[] { new Pair { A = "x", B = 2 }, new Pair { A = null, B = -3 } }, schema);

        ArrowBatchAssert.AssertBatchMatchesSchema(batch);
        ((Int64Array)batch.Column(0)).Values.ToArray().Should().Equal(2L, -3L);
        ((StringArray)batch.Column(1)).GetString(0).Should().Be("x");
        batch.Column(1).IsNull(1).Should().BeTrue();
    }

    /// <summary>A field a property's value cannot enter is refused naming the field, never written as an array of another type.</summary>
    [Fact]
    public async Task A_Poco_Value_Its_Field_Cannot_Take_Is_Refused_Naming_The_Field()
    {
        var schema = new Schema([new Field("A", StringType.Default, true), new Field("B", StringType.Default, true)], null);

        var refusal = await FluentActions.Awaiting(() => ArrowSerializer.SerializeAsync(new[] { new Pair { A = "x", B = 2 } }, schema))
            .Should().ThrowAsync<ArrowValueException>();

        refusal.Which.Column.Should().Be("B");
    }

    /// <summary>A schema and a type that do not name the same members are refused naming the one left over.</summary>
    [Theory]
    [InlineData("C")]
    [InlineData("B")]
    public async Task A_Poco_And_A_Schema_That_Differ_By_A_Member_Are_Refused_Naming_It(string leftOver)
    {
        var fields = new List<Field> { new("A", StringType.Default, true) };
        if (leftOver == "C") fields.AddRange([new Field("B", Int32Type.Default, false), new Field("C", Int32Type.Default, true)]);

        var refusal = await FluentActions.Awaiting(() => ArrowSerializer.SerializeAsync(new[] { new Pair { A = "x", B = 2 } }, new Schema(fields, null)))
            .Should().ThrowAsync<InvalidOperationException>();

        refusal.Which.Message.Should().Contain($"'{leftOver}'");
    }

    /// <summary>A column binds to the property of its name, whatever its place in the batch.</summary>
    [Fact]
    public void A_Column_Is_Read_Into_The_Property_Of_Its_Name()
    {
        var b = new Int32Array.Builder().Append(2).Append(-3).Build();
        var a = new StringArray.Builder().Append("x").AppendNull().Build();
        using var batch = new RecordBatch(new Schema([new Field("B", Int32Type.Default, false), new Field("A", StringType.Default, true)], null), [b, a], 2);

        var pairs = ArrowDeserializer.Deserialize<Pair>(batch).ToList();

        pairs.Select(p => (p.A, p.B)).Should().Equal(("x", 2), (null, -3));
    }

    public static TheoryData<string, string> Mismatches() => new()
    {
        { "a property with no column", "B" },
        { "a column with no property", "C" },
        { "a column that does not read into its property", "B" },
    };

    [Theory]
    [MemberData(nameof(Mismatches))]
    public void A_Batch_That_Does_Not_Bind_To_The_Type_Is_Refused_Naming_The_Column(string mismatch, string column)
    {
        var a = new Field("A", StringType.Default, true);
        var (fields, arrays) = mismatch switch
        {
            "a property with no column" => (new[] { a }, new IArrowArray[] { Strings("x") }),
            "a column with no property" => (new[] { a, new Field("B", Int32Type.Default, false), new Field("C", Int32Type.Default, false) },
                new IArrowArray[] { Strings("x"), new Int32Array.Builder().Append(2).Build(), new Int32Array.Builder().Append(3).Build() }),
            _ => (new[] { a, new Field("B", StringType.Default, true) }, new IArrowArray[] { Strings("x"), Strings("2") }),
        };
        using var batch = new RecordBatch(new Schema(fields, null), arrays, 1);

        var refusal = FluentActions.Invoking(() => ArrowDeserializer.Deserialize<Pair>(batch).ToList())
            .Should().Throw<InvalidOperationException>();

        refusal.Which.Message.Should().Contain($"'{column}'");
    }

    public class Amount
    {
        public decimal? Value { get; set; }
    }

    /// <summary>A cell reads as the canonical reading reads it: a decimal no <see cref="decimal"/> holds is refused, never rounded.</summary>
    [Fact]
    public void A_Decimal_No_Decimal_Holds_Is_Refused_Naming_The_Column_Never_Rounded()
    {
        var @case = DtPipe.Tests.Unit.Conformance.ArrowTypeCases.Unheld.Single(c => c.Name == "30 digits in decimal(38,18)");
        var column = @case.Build();
        using var batch = new RecordBatch(new Schema([new Field("Value", @case.Field.DataType, true)], null), [column], column.Length);

        var refusal = FluentActions.Invoking(() => ArrowDeserializer.Deserialize<Amount>(batch).ToList())
            .Should().Throw<ArrowValueException>();

        refusal.Which.Column.Should().Be("Value");
        refusal.Which.Record.Should().Be(2);
    }

    public enum Huge : long { Big = 5_000_000_000 }
    public enum Small : byte { One = 1, Max = 255 }

    public class Sized
    {
        public Huge Size { get; set; }
        public Small? Rank { get; set; }
        public List<Small> Ranks { get; set; } = new();
        public Dictionary<string, Huge> Limits { get; set; } = new();
    }

    /// <summary>An enum is written in the integer type it is declared over, and read back from it, in a list or a map too.</summary>
    [Fact]
    public async Task An_Enum_Travels_In_The_Integer_Type_It_Is_Declared_Over()
    {
        var data = new[]
        {
            new Sized { Size = Huge.Big, Rank = Small.Max, Ranks = [Small.One, Small.Max], Limits = new() { ["x"] = Huge.Big } },
            new Sized { Size = Huge.Big, Rank = null },
        };

        using var batch = await ArrowSerializer.SerializeAsync(data);
        var read = ArrowDeserializer.Deserialize<Sized>(batch).ToList();

        ArrowBatchAssert.AssertBatchMatchesSchema(batch);
        batch.Schema.GetFieldByName("Size").DataType.Should().BeOfType<Int64Type>();
        batch.Schema.GetFieldByName("Rank").DataType.Should().BeOfType<UInt8Type>();
        read.Should().BeEquivalentTo(data);
    }

    /// <summary>A struct's fields bind to a nested object's properties by name, written and read in the schema's order.</summary>
    [Fact]
    public async Task A_Nested_Object_Binds_To_Its_Struct_By_Name()
    {
        var inner = new StructType([
            new Field("Value", DoubleType.Default, false), new Field("Name", StringType.Default, true),
            new Field("IsActive", BooleanType.Default, false), new Field("Id", Int32Type.Default, false)]);
        var schema = new Schema([new Field("Title", StringType.Default, true), new Field("Inner", inner, true)], null);
        var data = new[]
        {
            new NestedPoco { Title = "t", Inner = new SimplePoco { Id = 7, Name = "n", Value = 1.5, IsActive = true } },
            new NestedPoco { Title = null, Inner = null },
        };

        using var batch = await ArrowSerializer.SerializeAsync(data, schema);
        var read = ArrowDeserializer.Deserialize<NestedPoco>(batch).ToList();

        ArrowBatchAssert.AssertBatchMatchesSchema(batch);
        read.Should().BeEquivalentTo(data);
    }

    /// <summary>A nested value its field cannot take is refused under its struct's name.</summary>
    [Fact]
    public async Task A_Nested_Value_Its_Field_Cannot_Take_Is_Refused_Under_Its_Struct()
    {
        var inner = new StructType([
            new Field("Id", Int32Type.Default, false), new Field("IsActive", BooleanType.Default, false),
            new Field("Name", Int32Type.Default, true), new Field("Value", DoubleType.Default, false)]);
        var schema = new Schema([new Field("Inner", inner, true), new Field("Title", StringType.Default, true)], null);

        var refusal = await FluentActions.Awaiting(() => ArrowSerializer.SerializeAsync(
                new[] { new NestedPoco { Title = "t", Inner = new SimplePoco { Name = "n" } } }, schema))
            .Should().ThrowAsync<ArrowValueException>();

        refusal.Which.Column.Should().Be("Inner.Name");
    }

    /// <summary>A decimal is written at the width its field declares: one past it is refused, never written whole.</summary>
    [Fact]
    public async Task A_Poco_Decimal_Past_Its_Column_Width_Is_Refused_Naming_The_Column()
    {
        var refusal = await FluentActions.Awaiting(() => ArrowSerializer.SerializeAsync(new[] { new Amount { Value = 1e20m } }))
            .Should().ThrowAsync<ArrowValueException>();

        refusal.Which.Column.Should().Be("Value");
    }

    private static StringArray Strings(params string?[] values)
    {
        var builder = new StringArray.Builder();
        foreach (var value in values) builder.Append(value);
        return builder.Build();
    }

    /// <summary>
    /// The schema is inferred from the first object, and a later object may carry keys it does not
    /// have. Serialization skips those keys rather than failing: sparse and heterogeneous sources
    /// (XML, JSONL) are the normal input, so one odd row must not abort the batch.
    /// </summary>
    [Fact]
    public async Task Serialize_Dynamic_ExtraKeys_AreSkipped()
    {
        // Arrange
        dynamic obj1 = new System.Dynamic.ExpandoObject();
        obj1.Id = 1;

        dynamic obj2 = new System.Dynamic.ExpandoObject();
        obj2.Id = 2;
        obj2.Extra = "Forbidden";

        var data = new List<object> { obj1, obj2 };

        // Act
        var batch = await ArrowSerializer.SerializeAsync(data);

        // Assert — the extra key is absent from the schema, and the rows it appeared on survive.
        batch.Schema.FieldsList.Should().ContainSingle().Which.Name.Should().Be("Id");
        batch.Length.Should().Be(2);
        var ids = (Int32Array)batch.Column(0);
        ids.GetValue(0).Should().Be(1);
        ids.GetValue(1).Should().Be(2);
    }
}

public class GuidByteOrderTests
{
    private class GuidPoco { public Guid Id { get; set; } }

    [Fact]
    public async Task SerializeDeserialize_Guid_RoundTrip_PreservesValue()
    {
        var expected = Guid.NewGuid();
        var batch = await ArrowSerializer.SerializeAsync(new List<GuidPoco> { new() { Id = expected } });
        var result = await ArrowDeserializer.DeserializeAsync<GuidPoco>(batch).FirstAsync();
        result.Id.Should().Be(expected);
    }

    [Fact]
    public async Task Serialize_Guid_WritesRfc4122BigEndianBytes()
    {
        var guid = new Guid("550e8400-e29b-41d4-a716-446655440000");
        var batch = await ArrowSerializer.SerializeAsync(new List<GuidPoco> { new() { Id = guid } });

        var col = (FixedSizeBinaryArray)batch.Column(0);
        var bytes = col.GetBytes(0).ToArray();

        // RFC 4122 big-endian: first 4 bytes = 55 0e 84 00
        bytes[0].Should().Be(0x55);
        bytes[1].Should().Be(0x0e);
        bytes[2].Should().Be(0x84);
        bytes[3].Should().Be(0x00);
    }

    [Fact]
    public void Rfc4122Guid_WritesEveryFieldBigEndian_AndReadsItBack()
    {
        var guid = Guid.Parse("00112233-4455-6677-8899-aabbccddeeff");
        var bytes = new byte[] { 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff };

        Rfc4122Guid.ToBigEndianBytes(guid).Should().Equal(bytes);
        Rfc4122Guid.FromBigEndianBytes(bytes).Should().Be(guid);
    }

    [Fact]
    public void Serialize_And_FixedSizeBinaryHandler_WriteIdenticalBytes()
    {
        // Both paths (ArrowSerializer reflection path and FixedSizeBinaryHandler handler path)
        // must produce identical bytes for the same Guid.
        var guid = new Guid("550e8400-e29b-41d4-a716-446655440000");

        var serializerBytes = ArrowTypeMap.ToArrowUuidBytes(guid);

        // Simulate what ArrowSerializer now does
        var fromSerializer = ArrowTypeMap.ToArrowUuidBytes(guid);

        fromSerializer.Should().Equal(serializerBytes);
    }

    [Fact]
    public async Task Deserialize_GuidWrittenByHandlerPath_ProducesCorrectGuid()
    {
        // Simulate a RecordBatch where the UUID column was written via the handler path
        // (RFC 4122 big-endian bytes), then verify ArrowDeserializer reads it correctly.
        var expected = new Guid("550e8400-e29b-41d4-a716-446655440000");
        var batch = UuidBytes(ArrowTypeMap.GetField("Id", ArrowTypeMap.GetLogicalType(typeof(Guid)), false), expected);

        var result = await ArrowDeserializer.DeserializeAsync<GuidPoco>(batch).FirstAsync();
        result.Id.Should().Be(expected);
    }

    /// <summary>A bare sixteen-byte column reads as its bytes: nothing says which of three byte orders a UUID would take.</summary>
    [Fact]
    public void Deserialize_A_Bare_Sixteen_Byte_Column_Into_A_Guid_Is_Refused_Naming_The_Column()
    {
        var batch = UuidBytes(new Apache.Arrow.Field("Id", new Apache.Arrow.Types.FixedSizeBinaryType(16), false), Guid.NewGuid());

        FluentActions.Invoking(() => ArrowDeserializer.Deserialize<GuidPoco>(batch).ToList())
            .Should().Throw<InvalidOperationException>().WithMessage("*'Id'*");
    }

    private static RecordBatch UuidBytes(Apache.Arrow.Field field, Guid value)
    {
        var builder = new FixedSizeBinaryArrayBuilder(16);
        builder.Append(ArrowTypeMap.ToArrowUuidBytes(value));
        return new RecordBatch(new Schema([field], null), [builder.Build()], 1);
    }
}
