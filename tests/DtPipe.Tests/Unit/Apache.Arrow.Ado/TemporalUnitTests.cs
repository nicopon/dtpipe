using System;
using System.Data;
using System.Data.Common;
using System.IO;
using Apache.Arrow;
using Apache.Arrow.Ado;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.ApacheArrowAdo;

/// <summary>
/// A temporal column is built in the unit its field declares, so the array and its schema agree; a value the
/// unit or the type cannot hold is refused by its column and record, never written as another value or a null.
/// </summary>
public class TemporalUnitTests
{
    /// <summary>1.2345678 seconds: one digit past each unit down to the tick.</summary>
    private static readonly TimeSpan Elapsed = TimeSpan.FromTicks(12_345_678);

    /// <summary>23:59:59.1234567.</summary>
    private static readonly TimeSpan ClockReading = new TimeSpan(23, 59, 59) + TimeSpan.FromTicks(1_234_567);

    public static TheoryData<IArrowType, TimeSpan, long> Units => new()
    {
        { DurationType.Second, Elapsed, 1 },
        { DurationType.Millisecond, Elapsed, 1_234 },
        { DurationType.Microsecond, Elapsed, 1_234_567 },
        { DurationType.Nanosecond, Elapsed, 1_234_567_800 },
        { new Time32Type(TimeUnit.Second), ClockReading, 86_399 },
        { new Time32Type(TimeUnit.Millisecond), ClockReading, 86_399_123 },
        { new Time64Type(TimeUnit.Microsecond), ClockReading, 86_399_123_456 },
        { new Time64Type(TimeUnit.Nanosecond), ClockReading, 86_399_123_456_700 },
    };

    [Theory]
    [MemberData(nameof(Units))]
    public void A_Temporal_Column_Is_Built_In_The_Unit_Its_Field_Declares(IArrowType type, TimeSpan value, long expected)
    {
        var consumer = AdoConsumerFactory.Create(type, 0);
        consumer.Consume(Reader(value));
        var array = consumer.BuildArray();

        Assert.Equal(KindOf(type), KindOf(array.Data.DataType));
        Assert.Equal(KindOf(type), KindOf(consumer.ArrowType));
        Assert.Equal(expected, array switch
        {
            DurationArray d => d.GetValue(0),
            Time32Array t => t.GetValue(0),
            Time64Array t => t.GetValue(0),
            _ => throw new InvalidOperationException(array.GetType().Name),
        });
    }

    [Fact]
    public void A_Duration_Past_What_Nanoseconds_Hold_Is_Refused_Not_Wrapped()
    {
        var fault = Assert.Throws<ArrowValueException>(() => Read(DurationType.Nanosecond, typeof(TimeSpan), TimeSpan.FromDays(1), TimeSpan.FromDays(300 * 365)));

        Assert.Equal("v", fault.Column);
        Assert.Equal(2, fault.Record);
        Assert.Equal(nameof(OverflowException), fault.CauseTypeName);
    }

    [Theory]
    [InlineData(24, 0, 0)]
    [InlineData(-1, 0, 0)]
    [InlineData(838, 59, 59)]
    public void A_Time32_Outside_One_Day_Is_Refused_By_Column_Name(int hours, int minutes, int seconds)
    {
        var reader = new Mock<DbDataReader>();
        reader.Setup(r => r.GetValue(0)).Returns(new TimeSpan(hours, minutes, seconds));
        reader.Setup(r => r.GetName(0)).Returns("opens_at");

        var error = Assert.Throws<InvalidDataException>(
            () => AdoConsumerFactory.Create(new Time32Type(TimeUnit.Millisecond), 0).Consume(reader.Object));

        Assert.Contains("'opens_at'", error.Message);
    }

    public static TheoryData<IArrowType> TemporalTypes =>
    [
        new TimestampType(TimeUnit.Microsecond, (string?)null),
        new TimestampType(TimeUnit.Microsecond, "UTC"),
        DurationType.Microsecond,
        new Time32Type(TimeUnit.Millisecond),
        new Time64Type(TimeUnit.Microsecond),
    ];

    [Theory]
    [MemberData(nameof(TemporalTypes))]
    public void A_Value_Of_Another_Type_Is_Refused_By_Column_And_Record_Never_Read_As_A_Null(IArrowType type)
    {
        var fault = Assert.Throws<ArrowValueException>(() => Read(type, typeof(string), "01:02:03", "2024-01-02"));

        Assert.Equal("v", fault.Column);
        Assert.Equal(1, fault.Record);
        Assert.Equal(nameof(InvalidCastException), fault.CauseTypeName);
        Assert.Null(fault.InnerException);
    }

    private static (ArrowTypeId, TimeUnit) KindOf(IArrowType type) => type switch
    {
        DurationType d => (d.TypeId, d.Unit),
        TimeType t => (t.TypeId, t.Unit),
        _ => throw new InvalidOperationException(type.Name),
    };

    private static DbDataReader Reader(TimeSpan value)
    {
        var reader = new Mock<DbDataReader>();
        reader.Setup(r => r.GetValue(0)).Returns(value);
        return reader.Object;
    }

    private static void Read(IArrowType type, Type columnType, params object[] values)
    {
        using var table = new DataTable();
        table.Columns.Add("v", columnType);
        foreach (var value in values) table.Rows.Add(value);

        var config = new AdoToArrowConfigBuilder().SetTypeResolver(_ => new ArrowTypeResult(type)).Build();
        using var reader = table.CreateDataReader();
        foreach (var batch in AdoToArrow.ReadToArrowBatches(reader, config)) batch.Dispose();
    }
}
