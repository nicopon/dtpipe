using System;
using System.Data.Common;
using System.IO;
using Apache.Arrow;
using Apache.Arrow.Ado;
using Apache.Arrow.Ado.Consumer;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.ApacheArrowAdo;

/// <summary>
/// A temporal consumer reads a column whose driver declares its temporal type through the typed accessor,
/// never <see cref="DbDataReader.GetValue"/>, and any other column through <see cref="DbDataReader.GetValue"/>:
/// both land on the same cell, refusals included.
/// </summary>
public class TemporalReadTests
{
    public static TheoryData<DateTime> WallClocks =>
    [
        new DateTime(2024, 2, 29, 23, 59, 59, DateTimeKind.Unspecified).AddTicks(1_234_560),
        new DateTime(1900, 1, 1, 0, 0, 0, DateTimeKind.Utc),
        new DateTime(2024, 7, 14, 12, 0, 0, DateTimeKind.Local),
    ];

    [Theory]
    [MemberData(nameof(WallClocks))]
    public void A_DateTime_Reads_Alike_Through_GetDateTime_And_GetValue(DateTime value)
    {
        var type = new TimestampType(TimeUnit.Microsecond, (string?)null);
        var typed = Declaring(typeof(DateTime));
        typed.Setup(r => r.GetDateTime(0)).Returns(value);

        Assert.Equal(
            Cell(new TimestampConsumer(0, type), Boxed(value)),
            Cell(new TimestampConsumer(0, type), typed.Object));
    }

    [Fact]
    public void A_DateTimeOffset_Reads_Alike_Through_GetFieldValue_And_GetValue()
    {
        var value = new DateTimeOffset(2024, 3, 31, 1, 30, 0, TimeSpan.FromHours(-9.5)).AddTicks(40);
        var type = new TimestampType(TimeUnit.Microsecond, "UTC");
        var typed = Declaring(typeof(DateTimeOffset));
        typed.Setup(r => r.GetFieldValue<DateTimeOffset>(0)).Returns(value);

        Assert.Equal(
            Cell(new TimestampConsumer(0, type), Boxed(value)),
            Cell(new TimestampConsumer(0, type), typed.Object));
    }

    [Fact]
    public void A_Moment_Finer_Than_The_Unit_Of_Its_Column_Is_Refused()
    {
        var type = new TimestampType(TimeUnit.Microsecond, "UTC");
        var moment = new DateTimeOffset(2024, 3, 31, 1, 30, 0, TimeSpan.Zero).AddTicks(42);

        foreach (var value in new object[] { moment, moment.UtcDateTime })
            Assert.Throws<FinerThanUnitException>(() => Cell(new TimestampConsumer(0, type), Boxed(value)));
    }

    [Fact]
    public void A_Time_Of_Day_Or_A_Duration_Finer_Than_The_Unit_Of_Its_Column_Is_Refused()
    {
        foreach (var type in new IArrowType[] { DurationType.Microsecond, new Time32Type(TimeUnit.Millisecond), new Time64Type(TimeUnit.Microsecond) })
            Assert.Throws<FinerThanUnitException>(() => Cell(AdoConsumerFactory.Create(type, 0), Boxed(TimeSpan.FromTicks(7))));
    }

    [Fact]
    public void A_TimeSpan_Reads_Alike_Through_GetFieldValue_And_GetValue()
    {
        var value = new TimeSpan(0, 23, 59, 59, 999);

        foreach (var type in new IArrowType[]
                 { DurationType.Microsecond, new Time32Type(TimeUnit.Millisecond), new Time64Type(TimeUnit.Microsecond) })
        {
            var typed = Declaring(typeof(TimeSpan));
            typed.Setup(r => r.GetFieldValue<TimeSpan>(0)).Returns(value);

            Assert.Equal(
                Cell(AdoConsumerFactory.Create(type, 0), Boxed(value)),
                Cell(AdoConsumerFactory.Create(type, 0), typed.Object));
        }
    }

    [Fact]
    public void A_Time_Of_Day_Out_Of_Range_Is_Refused_By_Name_Through_The_Typed_Accessor()
    {
        var typed = Declaring(typeof(TimeSpan));
        typed.Setup(r => r.GetFieldValue<TimeSpan>(0)).Returns(TimeSpan.FromHours(25));
        typed.Setup(r => r.GetName(0)).Returns("opens_at");

        var error = Assert.Throws<InvalidDataException>(() => new Time64Consumer(0, new Time64Type(TimeUnit.Microsecond)).Consume(typed.Object));

        Assert.Contains("'opens_at'", error.Message);
    }

    [Fact]
    public void A_Column_Declared_As_Another_Type_Is_Read_Through_GetValue()
    {
        // SQLite declares the storage class of the current cell, a text for a date it stores as text.
        var reader = new Mock<DbDataReader>(MockBehavior.Strict);
        reader.Setup(r => r.IsDBNull(0)).Returns(false);
        reader.Setup(r => r.GetFieldType(0)).Returns(typeof(string));
        var value = new DateTime(2024, 1, 2, 3, 4, 5, DateTimeKind.Unspecified);
        reader.Setup(r => r.GetValue(0)).Returns(value);

        var consumer = new TimestampConsumer(0, new TimestampType(TimeUnit.Microsecond, (string?)null));
        consumer.Consume(reader.Object);
        var array = (TimestampArray)consumer.BuildArray();

        Assert.Equal(TemporalNormalization.ToOffset(value), array.GetTimestamp(0));
    }

    /// <summary>A strict reader declaring <paramref name="type"/>: a call to GetValue, which boxes, fails the test.</summary>
    private static Mock<DbDataReader> Declaring(Type type)
    {
        var reader = new Mock<DbDataReader>(MockBehavior.Strict);
        reader.Setup(r => r.IsDBNull(0)).Returns(false);
        reader.Setup(r => r.GetFieldType(0)).Returns(type);
        return reader;
    }

    /// <summary>A reader that answers GetValue only, as a driver that declares no field type.</summary>
    private static DbDataReader Boxed(object value)
    {
        var reader = new Mock<DbDataReader>();
        reader.Setup(r => r.IsDBNull(0)).Returns(false);
        reader.Setup(r => r.GetValue(0)).Returns(value);
        reader.Setup(r => r.GetName(0)).Returns("opens_at");
        return reader.Object;
    }

    /// <summary>The cell the consumer builds from the reader's one value, as the map reads it.</summary>
    private static object? Cell(IAdoConsumer consumer, DbDataReader reader)
    {
        consumer.Consume(reader);
        var array = consumer.BuildArray();
        Assert.Equal(consumer.ArrowType.TypeId, array.Data.DataType.TypeId);
        return ArrowTypeMap.GetValue(array, 0);
    }
}
