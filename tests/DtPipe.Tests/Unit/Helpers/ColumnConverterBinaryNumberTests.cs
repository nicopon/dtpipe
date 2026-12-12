using DtPipe.Core.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Helpers;

/// <summary>
/// A double or a float into an exact column is read at the digits it guarantees (15, 7), or at its shortest spelling
/// when the column keeps every decimal of it, and refused when even those digits exceed the column's scale.
/// </summary>
public class ColumnConverterBinaryNumberTests
{
    [Theory]
    [InlineData(1.23456, 18, 3)]
    [InlineData(2.999, 5, 2)]
    [InlineData(0.001, 18, 2)]
    public void A_Double_With_More_Decimals_Than_The_Column_Keeps_At_Its_15_Digits_Is_Refused(double value, int precision, int scale)
    {
        var convert = ColumnConverterFactory.Build(typeof(double), typeof(decimal), "n", new ColumnKeeps(precision, scale));

        var ex = Assert.Throws<ValueNotKeptException>(() => convert(value));

        Assert.Contains("Column 'n'", ex.Message);
    }

    [Theory]
    [InlineData(0.30000000000000004, 18, 2, "0.3")]
    [InlineData(434.99999999999994, 10, 2, "435")]
    [InlineData(1234567890.123456, 38, 18, "1234567890.123456")]
    [InlineData(4.29, 10, 2, "4.29")]
    [InlineData(1e-5, 38, 18, "0.00001")]
    public void A_Double_The_Column_Keeps_Is_Written_At_Its_Shortest_Spelling_Or_Its_15_Digits(double value, int precision, int scale, string expected)
    {
        var convert = ColumnConverterFactory.Build(typeof(double), typeof(decimal), "n", new ColumnKeeps(precision, scale));

        Assert.Equal(decimal.Parse(expected, System.Globalization.CultureInfo.InvariantCulture), Assert.IsType<decimal>(convert(value)));
    }

    [Fact]
    public void A_Double_Into_A_Decimal_Column_Of_No_Declared_Width_Keeps_Its_Shortest_Spelling()
    {
        var convert = ColumnConverterFactory.Build(typeof(double), typeof(decimal), "n");

        Assert.Equal(0.30000000000000004m, convert(0.30000000000000004));
    }

    [Theory]
    [InlineData(typeof(int), 2.5)]
    [InlineData(typeof(long), -0.5)]
    [InlineData(typeof(short), 1.25)]
    public void A_Double_With_A_Fraction_At_Its_15_Digits_Is_Refused_By_An_Integer_Column(Type target, double value)
    {
        var convert = ColumnConverterFactory.Build(typeof(double), target, "n");

        Assert.Throws<ValueNotKeptException>(() => convert(value));
    }

    [Theory]
    [InlineData(typeof(int), 1998.9999999999998, 1999)]
    [InlineData(typeof(long), 2.0, 2L)]
    [InlineData(typeof(short), -0.0, (short)0)]
    public void A_Double_Whole_At_Its_15_Digits_Is_Written_To_An_Integer_Column(Type target, double value, object expected)
    {
        var convert = ColumnConverterFactory.Build(typeof(double), target, "n");

        Assert.Equal(expected, convert(value));
    }

    [Theory]
    [InlineData(typeof(int), 3e9)]
    [InlineData(typeof(byte), -1.0)]
    [InlineData(typeof(decimal), double.NaN)]
    [InlineData(typeof(decimal), double.PositiveInfinity)]
    [InlineData(typeof(decimal), 1e300)]
    public void A_Double_Past_The_Range_Of_The_Column_Is_Out_Of_It(Type target, double value)
    {
        var convert = ColumnConverterFactory.Build(typeof(double), target, "n");

        var ex = Assert.Throws<OverflowException>(() => convert(value));

        Assert.Contains("Column 'n'", ex.Message);
    }

    [Fact]
    public void A_Float_Is_Read_At_Its_7_Digits()
    {
        var keeps2 = ColumnConverterFactory.Build(typeof(float), typeof(decimal), "n", new ColumnKeeps(18, 2));
        var keeps3 = ColumnConverterFactory.Build(typeof(float), typeof(decimal), "n", new ColumnKeeps(18, 3));

        Assert.Equal(0.1m, keeps2(0.1f));
        Assert.Throws<ValueNotKeptException>(() => keeps2(1.234f));
        Assert.Equal(1.234m, keeps3(1.234f));
    }

    [Theory]
    [InlineData(typeof(double), typeof(decimal))]
    [InlineData(typeof(double), typeof(int))]
    [InlineData(typeof(float), typeof(long))]
    public void A_Binary_Number_Into_An_Exact_Column_Is_Judged_Value_By_Value(Type source, Type target)
        => Assert.True(ColumnConverterFactory.JudgesValues(source, target));

    [Theory]
    [InlineData(typeof(double), typeof(float))]
    [InlineData(typeof(float), typeof(double))]
    public void A_Binary_Number_Into_A_Binary_Column_Is_Not(Type source, Type target)
        => Assert.False(ColumnConverterFactory.JudgesValues(source, target));
}
