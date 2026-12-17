using DuckDB.NET.Data;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters;

/// <summary>
/// A nanosecond timestamp goes to a <c>duck:</c> or a <c>parquet:</c> column that counts in microseconds only when it has
/// nothing below the microsecond: one that does is refused naming the column, with no file written to the end, and a
/// whole number of microseconds is written as it is.
/// </summary>
[Collection("console-serial")]
public sealed class TimestampNanosecondsWriteTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-ts-ns-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData("duck", "123456789", false)]
    [InlineData("duck", "123456000", true)]
    public async Task A_Nanosecond_Timestamp_Is_Written_Only_When_Nothing_Lies_Below_The_Microsecond(string writer, string fraction, bool written)
    {
        var target = Path.Combine(_dir, writer == "duck" ? "out.duckdb" : "out.parquet");

        var (code, output) = await ConsoleSerialLock.CaptureAsync(() => Program.Main(
            ["-i", "duck::memory:", "-q", $"select TIMESTAMP_NS '2024-01-02 03:04:05.{fraction}' as d",
             "-o", $"{writer}:{target}", .. writer == "duck" ? new[] { "-t", "t" } : [], "--no-stats"]));

        if (!written)
        {
            Assert.Equal(1, code);
            Assert.Contains("column 'd'", output);
            return;
        }

        Assert.Equal(0, code);
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = writer == "duck"
            ? $"ATTACH '{target}' AS o (READ_ONLY); SELECT d::VARCHAR FROM o.t"
            : $"SELECT d::VARCHAR FROM read_parquet('{target}')";
        Assert.Equal("2024-01-02 03:04:05.123456", command.ExecuteScalar());
    }

    [Fact]
    public async Task A_Nanosecond_Timestamp_Is_Written_To_Parquet_To_The_Nanosecond()
    {
        var target = Path.Combine(_dir, "out.parquet");

        var (code, _) = await ConsoleSerialLock.CaptureAsync(() => Program.Main(
            ["-i", "duck::memory:", "-q", "select TIMESTAMP_NS '2024-01-02 03:04:05.123456789' as d", "-o", $"parquet:{target}", "--no-stats"]));

        Assert.Equal(0, code);
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT typeof(d) || ' | ' || d::VARCHAR FROM read_parquet('{target}')";
        Assert.Equal("TIMESTAMP_NS | 2024-01-02 03:04:05.123456789", command.ExecuteScalar());
    }
}
