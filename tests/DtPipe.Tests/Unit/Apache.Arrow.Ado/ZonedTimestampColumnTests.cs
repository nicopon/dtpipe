using System;
using System.Data.Common;
using Apache.Arrow.Ado;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using Xunit;

namespace DtPipe.Tests.Unit.ApacheArrowAdo;

/// <summary>
/// A driver reads a moment and a wall clock as the same <see cref="DateTime"/>; only the name of the column's type tells them
/// apart, and a resolver that looks at the CLR type would drop the zone without a word.
/// </summary>
public class ZonedTimestampColumnTests
{
    [Theory]
    [InlineData("timestamptz")]
    [InlineData("TIMESTAMP WITH TIME ZONE")]
    [InlineData("timestamp with local time zone")]
    public void A_Column_Named_With_A_Time_Zone_Is_In_Utc_Whatever_The_Resolver_Says(string typeName)
    {
        Assert.Equal("UTC", ZoneOf(typeName, new AdoToArrowConfigBuilder()));
        Assert.Equal("UTC", ZoneOf(typeName, new AdoToArrowConfigBuilder().SetTypeResolver(_ => WallClock)));
    }

    [Theory]
    [InlineData("timestamp")]
    [InlineData("datetime2")]
    [InlineData(null)]
    public void Any_Other_Column_Takes_The_Type_Its_Resolver_Gives(string? typeName)
    {
        Assert.Null(ZoneOf(typeName, new AdoToArrowConfigBuilder()));
        Assert.Equal("Asia/Tokyo", ZoneOf(typeName, new AdoToArrowConfigBuilder().SetTypeResolver(_ => Tokyo)));
    }

    private static readonly ArrowTypeResult WallClock = new(new TimestampType(TimeUnit.Microsecond, (string?)null));
    private static readonly ArrowTypeResult Tokyo = new(new TimestampType(TimeUnit.Microsecond, "Asia/Tokyo"));

    private static string? ZoneOf(string? typeName, AdoToArrowConfigBuilder builder)
        => Assert.IsType<TimestampType>(builder.Build().TypeResolver(new Column(typeName)).ArrowType).Timezone;

    private sealed class Column : DbColumn
    {
        public Column(string? typeName)
        {
            ColumnName = "at";
            DataType = typeof(DateTime);
            DataTypeName = typeName;
        }
    }
}
