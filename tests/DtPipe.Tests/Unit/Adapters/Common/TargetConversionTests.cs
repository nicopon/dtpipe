using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Common;

public class TargetConversionTests
{
    private static TargetConversion Into(string native, Type held, int? fractionDigits = null, Func<object, object>? keep = null)
        => new([new TargetConversion.Column(0, "n",
            new TargetColumnInfo("n", native, held, true, false, false) { Field = TargetField.Of("n", held, null, null, true), FractionDigits = fractionDigits },
            keep)]);

    private static RecordBatch Batch(Type type, params object?[] values)
    {
        var field = ArrowTypeMap.GetField("n", ArrowTypeMap.GetLogicalType(type), true);
        var appender = ArrowTypeMap.CompileAppender(field);
        foreach (var value in values) appender.Append(value);
        return new RecordBatch(new Schema([field], null), [appender.Build()], values.Length);
    }

    private static object?[] Cells(TargetConversion conversion, RecordBatch batch)
    {
        var cell = Assert.Single(conversion.Read(batch)).Reader();
        return Enumerable.Range(0, batch.Length).Select(cell).ToArray();
    }

    [Fact]
    public void A_Timestamp_At_Midnight_Is_The_Day_A_Date_Column_Holds()
    {
        using var batch = Batch(typeof(DateTime), new DateTime(2024, 1, 2), null);

        Assert.Equal([new DateOnly(2024, 1, 2), null], Cells(Into("date", typeof(DateOnly)), batch));
    }

    [Fact]
    public void A_Refusal_Names_The_Record_Of_The_Run_The_Column_And_The_Cast()
    {
        var conversion = Into("date", typeof(DateOnly));
        using var first = Batch(typeof(DateTime), new DateTime(2024, 1, 1), new DateTime(2024, 1, 2));
        using var second = Batch(typeof(DateTime), new DateTime(2024, 1, 3), new DateTime(2024, 1, 4, 13, 45, 0));
        Cells(conversion, first);

        var refusal = Assert.Throws<ColumnValueRefusedException>(() => Cells(conversion, second));

        Assert.StartsWith("Record 4: ", refusal.Message);
        Assert.Contains("'n'", refusal.Message);
        Assert.Contains("CAST(n AS DATE)", refusal.Message);
    }

    // A value of the column's own type meets what the engine does to it too.
    [Fact]
    public void A_Column_Of_The_Same_Type_Still_Refuses_What_Its_Engine_Would_Change()
    {
        using var batch = Batch(typeof(int), 1, 2);
        var conversion = Into("odd", typeof(int), keep: v => (int)v % 2 == 1 ? v : throw new ValueNotKeptException("'n' keeps odd numbers", v));

        var refusal = Assert.Throws<ColumnValueRefusedException>(() => Cells(conversion, batch));

        Assert.StartsWith("Record 2: ", refusal.Message);
    }
}
