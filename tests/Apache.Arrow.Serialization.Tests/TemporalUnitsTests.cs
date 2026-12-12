using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using Xunit;

namespace Apache.Arrow.Serialization.Tests;

/// <summary>
/// <see cref="TemporalUnits.Holds"/> reads a stored count, never a <see cref="System.DateTime"/>, which would have dropped
/// what lies below 100 ns before the question is asked.
/// </summary>
public class TemporalUnitsTests
{
    [Theory]
    [InlineData(1_704_164_645_123_456_789L, TimeUnit.Nanosecond, TimeUnit.Microsecond, false)]
    [InlineData(1_704_164_645_123_456_700L, TimeUnit.Nanosecond, TimeUnit.Microsecond, false)]
    [InlineData(1_704_164_645_123_456_001L, TimeUnit.Nanosecond, TimeUnit.Microsecond, false)]
    [InlineData(1_704_164_645_123_456_000L, TimeUnit.Nanosecond, TimeUnit.Microsecond, true)]
    [InlineData(-1_000L, TimeUnit.Nanosecond, TimeUnit.Microsecond, true)]
    [InlineData(-1L, TimeUnit.Nanosecond, TimeUnit.Microsecond, false)]
    [InlineData(1_704_164_645_123_456L, TimeUnit.Microsecond, TimeUnit.Second, false)]
    [InlineData(1_704_164_645_000_000L, TimeUnit.Microsecond, TimeUnit.Second, true)]
    [InlineData(1_704_164_645_123_456L, TimeUnit.Microsecond, TimeUnit.Nanosecond, true)]
    [InlineData(9_223_372_036_854_775L, TimeUnit.Microsecond, TimeUnit.Nanosecond, true)]
    [InlineData(9_223_372_036_854_776L, TimeUnit.Microsecond, TimeUnit.Nanosecond, false)]
    [InlineData(-9_223_372_036_854_776L, TimeUnit.Microsecond, TimeUnit.Nanosecond, false)]
    [InlineData(253_402_300_799L, TimeUnit.Second, TimeUnit.Microsecond, true)]
    [InlineData(1_704_164_645L, TimeUnit.Second, TimeUnit.Second, true)]
    public void A_Count_Is_Held_When_It_Is_Whole_In_The_Column_s_Unit_And_Within_Its_Range(long stored, TimeUnit unit, TimeUnit column, bool held)
        => Assert.Equal(held, TemporalUnits.Holds(stored, unit, column));
}
