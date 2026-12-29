using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Helpers;

public class ColumnConverterFactoryTests
{
    [Fact]
    public void A_Text_With_An_Offset_Under_A_DateTime_Column_Is_Its_UTC_Reading()
    {
        var convert = ColumnConverterFactory.Build(typeof(string), typeof(DateTime), "n");

        var value = Assert.IsType<DateTime>(convert("2024-01-02T03:04:05+02:00"));

        Assert.Equal(new DateTime(2024, 1, 2, 1, 4, 5, DateTimeKind.Unspecified), value);
        Assert.Equal(DateTimeKind.Unspecified, value.Kind);
    }

    [Theory]
    [InlineData(typeof(int), "abc")]
    [InlineData(typeof(int), " ")]
    [InlineData(typeof(long), "abc")]
    [InlineData(typeof(short), "abc")]
    [InlineData(typeof(double), "abc")]
    [InlineData(typeof(float), "abc")]
    [InlineData(typeof(decimal), "abc")]
    [InlineData(typeof(bool), "abc")]
    [InlineData(typeof(DateTime), "abc")]
    [InlineData(typeof(DateTimeOffset), "abc")]
    [InlineData(typeof(Guid), "abc")]
    public void Text_That_Does_Not_Read_As_The_Target_Is_Refused_Naming_Column_And_Type(Type target, string text)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), target, "n");

        var ex = Assert.Throws<InvalidOperationException>(() => convert(text));

        Assert.Contains("Column 'n'", ex.Message);
        Assert.Contains(target.Name, ex.Message);
        Assert.DoesNotContain("abc", ex.Message);
    }

    [Theory]
    [InlineData(typeof(decimal), "1,5")]
    [InlineData(typeof(decimal), "1,000")]
    [InlineData(typeof(double), "1,5")]
    [InlineData(typeof(float), "1,5")]
    [InlineData(typeof(double), "1e400")]
    [InlineData(typeof(float), "1e50")]
    public void A_Number_With_A_Comma_Or_Past_The_Range_Is_Refused(Type target, string text)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), target, "n");

        Assert.Throws<InvalidOperationException>(() => convert(text));
    }

    [Theory]
    [InlineData(typeof(int), "42")]
    [InlineData(typeof(long), "42")]
    [InlineData(typeof(short), "42")]
    [InlineData(typeof(double), "1.5")]
    [InlineData(typeof(float), "1.5")]
    [InlineData(typeof(decimal), "1.5")]
    [InlineData(typeof(bool), "true")]
    [InlineData(typeof(DateTime), "2024-01-02T13:45:00")]
    [InlineData(typeof(DateTimeOffset), "2024-01-02T13:45:00+01:00")]
    [InlineData(typeof(Guid), "0f8fad5b-d9cb-469f-a165-70867728950e")]
    public void Text_That_Reads_As_The_Target_Is_Converted(Type target, string text)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), target, "n");

        Assert.IsType(target, convert(text));
    }

    [Theory]
    [InlineData(typeof(int), null)]
    [InlineData(typeof(int), "")]
    [InlineData(typeof(Guid), "")]
    public void Null_Or_Empty_Text_Is_Written_As_DBNull(Type target, string? text)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), target, "n");

        Assert.Same(DBNull.Value, convert(text));
    }

    [Theory]
    [InlineData("12.345", 10, 2)]
    [InlineData("0.001", 18, 2)]
    [InlineData("1.23456", 18, 3)]
    public void A_Text_With_More_Decimals_Than_The_Column_Keeps_Is_Refused_Naming_The_Column(string text, int precision, int scale)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), typeof(decimal), "n", new ColumnKeeps(precision, scale));

        var ex = Assert.Throws<ValueNotKeptException>(() => convert(text));

        Assert.Contains("Column 'n'", ex.Message);
        Assert.DoesNotContain(text, ex.Message);
    }

    [Theory]
    [InlineData("4.29", 10, 2, "4.29")]
    [InlineData("4.290", 10, 2, "4.290")]
    [InlineData("12", 10, 2, "12")]
    [InlineData("-99999999.99", 10, 2, "-99999999.99")]
    public void A_Text_The_Column_Keeps_Whole_Is_Its_Decimal(string text, int precision, int scale, string expected)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), typeof(decimal), "n", new ColumnKeeps(precision, scale));

        Assert.Equal(decimal.Parse(expected, System.Globalization.CultureInfo.InvariantCulture), Assert.IsType<decimal>(convert(text)));
    }

    [Fact]
    public void A_Text_With_More_Whole_Digits_Than_The_Column_Keeps_Is_Out_Of_Its_Range()
    {
        var convert = ColumnConverterFactory.Build(typeof(string), typeof(decimal), "n", new ColumnKeeps(10, 2));

        var ex = Assert.Throws<OverflowException>(() => convert("123456789.5"));

        Assert.Contains("Column 'n'", ex.Message);
    }

    [Fact]
    public void A_Text_Past_What_A_Decimal_Holds_Is_Refused_Rather_Than_Rounded()
    {
        var convert = ColumnConverterFactory.Build(typeof(string), typeof(decimal), "n");

        Assert.Throws<ValueNotKeptException>(() => convert("0.1234567890123456789012345678901"));
    }

    [Theory]
    [InlineData(typeof(double), "0.12345678901234567890")]
    [InlineData(typeof(double), "9007199254740993")]
    [InlineData(typeof(float), "1.23456789")]
    [InlineData(typeof(float), "16777217")]
    public void A_Text_A_Binary_Number_Does_Not_Give_Back_Is_Refused(Type target, string text)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), target, "n");

        var ex = Assert.Throws<ValueNotKeptException>(() => convert(text));

        Assert.Contains("Column 'n'", ex.Message);
    }

    [Theory]
    [InlineData(typeof(double), "0.1", 0.1)]
    [InlineData(typeof(double), "0.30000000000000004", 0.30000000000000004)]
    [InlineData(typeof(double), "1.50", 1.5)]
    [InlineData(typeof(float), "0.1", 0.1f)]
    public void A_Text_A_Binary_Number_Gives_Back_Is_Written(Type target, string text, object expected)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), target, "n");

        Assert.Equal(expected, convert(text));
    }

    [Theory]
    [InlineData(typeof(sbyte), "300")]
    [InlineData(typeof(int), "3000000000")]
    [InlineData(typeof(ulong), "-1")]
    public void A_Whole_Number_Past_The_Range_Of_The_Column_Is_Out_Of_It(Type target, string text)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), target, "n");

        var ex = Assert.Throws<OverflowException>(() => convert(text));

        Assert.Contains("Column 'n'", ex.Message);
        Assert.DoesNotContain(text, ex.Message);
    }

    [Theory]
    [InlineData(typeof(sbyte), "42")]
    [InlineData(typeof(ushort), "42")]
    [InlineData(typeof(Int128), "170141183460469231731687303715884105727")]
    [InlineData(typeof(UInt128), "42")]
    public void A_Whole_Number_Reads_Into_Every_Integer_Column(Type target, string text)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), target, "n");

        Assert.IsType(target, convert(text));
    }

    [Theory]
    [InlineData(typeof(int), "2.5")]
    [InlineData(typeof(int), "2.0")]
    [InlineData(typeof(long), "1,000")]
    public void A_Text_That_Is_No_Whole_Number_Does_Not_Read_Into_An_Integer_Column(Type target, string text)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), target, "n");

        Assert.Throws<InvalidOperationException>(() => convert(text));
    }

    [Theory]
    [InlineData("2024-01-02 03:04:05.1234567", 6)]
    [InlineData("2024-01-02 03:04:05.5", 0)]
    [InlineData("2024-01-02 03:04:05.123", 2)]
    public void A_Timestamp_Text_With_More_Of_A_Second_Than_The_Column_Keeps_Is_Refused(string text, int digits)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), typeof(DateTime), "n", new ColumnKeeps(FractionDigits: digits));

        var ex = Assert.Throws<ValueNotKeptException>(() => convert(text));

        Assert.Contains("Column 'n'", ex.Message);
    }

    [Theory]
    [InlineData("2024-01-02 03:04:05.1234567", 7)]
    [InlineData("2024-01-02 03:04:05.123456", 6)]
    [InlineData("2024-01-02 03:04:05.120", 2)]
    [InlineData("2024-01-02 03:04:05", 0)]
    public void A_Timestamp_Text_The_Column_Keeps_Is_Written(string text, int digits)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), typeof(DateTime), "n", new ColumnKeeps(FractionDigits: digits));

        Assert.IsType<DateTime>(convert(text));
    }

    [Fact]
    public void An_Instant_And_A_Time_Of_Day_Are_Judged_By_The_Digits_Of_A_Second_Too()
    {
        var instant = ColumnConverterFactory.Build(typeof(string), typeof(DateTimeOffset), "n", new ColumnKeeps(FractionDigits: 6));
        var time = ColumnConverterFactory.Build(typeof(string), typeof(TimeOnly), "n", new ColumnKeeps(FractionDigits: 6));

        Assert.Throws<ValueNotKeptException>(() => instant("2024-01-02T03:04:05.1234567+00:00"));
        Assert.Throws<ValueNotKeptException>(() => time("10:11:12.1234567"));
        Assert.Equal(new TimeOnly(10, 11, 12).Add(TimeSpan.FromTicks(1234560)), time("10:11:12.123456"));
    }

    [Theory]
    [InlineData("10:11")]
    [InlineData("25:00:00")]
    [InlineData("1,5")]
    public void A_Text_That_Is_No_Time_Of_Day_Does_Not_Read_Into_A_Time_Column(string text)
    {
        var convert = ColumnConverterFactory.Build(typeof(string), typeof(TimeOnly), "n");

        Assert.Throws<InvalidOperationException>(() => convert(text));
    }

    [Fact]
    public void A_Date_Text_Reads_Into_A_Date_Column_And_A_Time_Of_Day_Is_Refused_Quoting_The_Moment()
    {
        var convert = ColumnConverterFactory.Build(typeof(string), typeof(DateOnly), "n");

        Assert.Equal(new DateOnly(2024, 1, 2), convert("2024-01-02"));
        Assert.Equal(new DateOnly(2024, 1, 2), convert("2024-01-02 00:00:00"));
        var ex = Assert.Throws<ValueNotKeptException>(() => convert("2024-01-02 03:04:05"));
        Assert.Contains("2024-01-02 03:04:05", ex.Message);
        Assert.Contains("CAST(n AS DATE)", ex.Message);
    }

    [Fact]
    public void A_Timestamp_Or_An_Instant_Into_A_Date_Column_Is_Its_Date_At_Midnight_Only()
    {
        var timestamp = ColumnConverterFactory.Build(typeof(DateTime), typeof(DateOnly), "n");
        var instant = ColumnConverterFactory.Build(typeof(DateTimeOffset), typeof(DateOnly), "n");

        Assert.Equal(new DateOnly(2024, 1, 2), timestamp(new DateTime(2024, 1, 2)));
        Assert.Equal(new DateOnly(2024, 1, 2), instant(new DateTimeOffset(2024, 1, 2, 0, 0, 0, TimeSpan.Zero)));
        Assert.Throws<ValueNotKeptException>(() => timestamp(new DateTime(2024, 1, 2, 22, 30, 0)));
        Assert.Throws<ValueNotKeptException>(() => instant(new DateTimeOffset(2024, 1, 2, 0, 0, 0, TimeSpan.FromHours(2))));
    }

    [Fact]
    public void A_Text_Into_A_Binary_Column_Is_Its_Utf8_Bytes()
    {
        var convert = ColumnConverterFactory.Build(typeof(string), typeof(byte[]), "n");

        Assert.Equal("héllo"u8.ToArray(), convert("héllo"));
    }

    [Fact]
    public void A_Text_Into_A_Duration_Column_Does_Not_Read()
    {
        var convert = ColumnConverterFactory.Build(typeof(string), typeof(TimeSpan), "n");

        Assert.Throws<InvalidOperationException>(() => convert("00:01:30"));
    }

    [Theory]
    [InlineData(null)]
    [InlineData(typeof(object))]
    public void A_Source_Of_No_Type_Reads_A_Text_Through_The_Text_Rule(Type? source)
    {
        var convert = ColumnConverterFactory.Build(source, typeof(double), "n");

        Assert.Throws<InvalidOperationException>(() => convert("1,5"));
        Assert.Equal(1.5, convert("1.5"));
        Assert.Equal(2.0, convert(2));
        Assert.Same(DBNull.Value, convert(null));
    }

    public static TheoryData<object, Type, object> Kept => new()
    {
        { 5L, typeof(short), (short)5 },
        { 5.00m, typeof(int), 5 },
        { 1, typeof(bool), true },
        { true, typeof(decimal), 1m },
        { 1.5m, typeof(double), 1.5 },
        { double.NegativeInfinity, typeof(float), float.NegativeInfinity },
        { new DateOnly(2024, 3, 1), typeof(DateTime), new DateTime(2024, 3, 1) },
        { new TimeOnly(10, 11, 12), typeof(TimeSpan), new TimeSpan(10, 11, 12) },
        { 12.50m, typeof(string), "12.50" },
        { new DateOnly(2024, 3, 1), typeof(string), "2024-03-01" },
        { new TimeOnly(10, 11, 12, 500), typeof(string), "10:11:12.5" },
        { new DateTime(2024, 3, 1, 10, 11, 12), typeof(string), "2024-03-01 10:11:12" },
        { new DateTimeOffset(2024, 3, 1, 10, 11, 12, TimeSpan.Zero), typeof(string), "2024-03-01 10:11:12+00:00" },
    };

    [Theory]
    [MemberData(nameof(Kept))]
    public void A_Value_The_Column_Gives_Back_Is_Converted(object value, Type target, object expected)
        => Assert.Equal(expected, ColumnConverterFactory.Build(value.GetType(), target, "n")(value));

    [Theory]
    [InlineData(70000, typeof(short), typeof(OverflowException))]
    [InlineData(5, typeof(bool), typeof(ValueNotKeptException))]
    [InlineData(9007199254740993L, typeof(double), typeof(ValueNotKeptException))]
    [InlineData(1e300, typeof(float), typeof(OverflowException))]
    [InlineData(5, typeof(byte[]), typeof(InvalidOperationException))]
    [InlineData(5, typeof(DateTime), typeof(InvalidOperationException))]
    [InlineData(new byte[] { 1, 2 }, typeof(string), typeof(InvalidOperationException))]
    public void A_Value_The_Column_Does_Not_Give_Back_Is_Refused_Naming_Both_Types(object value, Type target, Type refusal)
    {
        var convert = ColumnConverterFactory.Build(value.GetType(), target, "n", default, new ColumnSpelling("NATIVE", "arrow"));

        var ex = Assert.Throws(refusal, () => convert(value));

        Assert.StartsWith("Column 'n' is NATIVE and ", ex.Message);
        if (refusal == typeof(InvalidOperationException)) Assert.Contains("the source sends arrow, which the writer does not convert", ex.Message);
        Assert.Equal(refusal == typeof(InvalidOperationException) ? ColumnConversion.None : ColumnConversion.ByValue,
            ColumnConverterFactory.ConversionOf(value.GetType(), target));
        Assert.DoesNotContain(value.ToString()!, ex.Message);
        Assert.Same(DBNull.Value, convert(null));
    }

    [Fact]
    public void A_Moment_With_No_Zone_Is_In_Utc_In_A_Column_Of_Instants_Whatever_The_Machine()
    {
        var timestamp = ColumnConverterFactory.Build(typeof(DateTime), typeof(DateTimeOffset), "n");
        var date = ColumnConverterFactory.Build(typeof(DateOnly), typeof(DateTimeOffset), "n");

        Assert.Equal(TimeSpan.Zero, Assert.IsType<DateTimeOffset>(timestamp(new DateTime(2024, 7, 1, 10, 11, 12))).Offset);
        Assert.Equal(TimeSpan.Zero, Assert.IsType<DateTimeOffset>(date(new DateOnly(2024, 7, 1))).Offset);
    }

    [Theory]
    [InlineData(typeof(string), typeof(int), true)]
    [InlineData(typeof(string), typeof(DateOnly), true)]
    [InlineData(typeof(string), typeof(string), false)]
    [InlineData(typeof(DateTime), typeof(DateOnly), true)]
    [InlineData(typeof(DateTimeOffset), typeof(DateOnly), true)]
    [InlineData(typeof(DateTime), typeof(DateTime), false)]
    [InlineData(typeof(int), typeof(long), false)]
    [InlineData(typeof(long), typeof(int), true)]
    [InlineData(typeof(int), typeof(decimal), true)]
    [InlineData(typeof(TimeOnly), typeof(int), true)]
    [InlineData(typeof(decimal), typeof(decimal), false)]
    public void Which_Pairs_Are_Judged_Value_By_Value(Type source, Type target, bool judged)
        => Assert.Equal(judged, ColumnConverterFactory.JudgesValues(source, target));

    [Theory]
    [InlineData(typeof(DateTime), typeof(DateTime))]
    [InlineData(typeof(DateTimeOffset), typeof(DateTimeOffset))]
    [InlineData(typeof(TimeOnly), typeof(TimeOnly))]
    [InlineData(typeof(DateTime), typeof(DateTimeOffset))]
    [InlineData(typeof(DateTimeOffset), typeof(DateTime))]
    [InlineData(typeof(TimeOnly), typeof(TimeSpan))]
    public void A_Column_That_Keeps_Whole_Seconds_Refuses_A_Fraction_Naming_The_Column(Type source, Type target)
    {
        var keeps = new ColumnKeeps(FractionDigits: 0);
        var convert = ColumnConverterFactory.Build(source, target, "seen", keeps);

        Assert.True(ColumnConverterFactory.JudgesValues(source, target, keeps));
        Assert.IsType(target, convert(At(source, 0)));
        Assert.Contains("'seen'", Assert.Throws<ValueNotKeptException>(() => convert(At(source, 500))).Message);

        static object At(Type type, int milliseconds)
        {
            var moment = new DateTime(2024, 3, 1, 10, 11, 12, milliseconds, DateTimeKind.Utc);
            return type == typeof(DateTime) ? moment
                : type == typeof(TimeOnly) ? TimeOnly.FromDateTime(moment)
                : new DateTimeOffset(moment);
        }
    }

    [Fact]
    public void A_Column_That_Keeps_Microseconds_Leaves_A_Timestamp_Of_Its_Type_Unjudged()
        => Assert.False(ColumnConverterFactory.JudgesValues(typeof(DateTime), typeof(DateTime), new ColumnKeeps(FractionDigits: 6)));
}
