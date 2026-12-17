using System.Text.RegularExpressions;
using DuckDB.NET.Data;
using Xunit;

namespace DtPipe.Tests.Unit.Services;

/// <summary>
/// A cell no CLR value of its column holds, met where the writer's side reads a batch a source or a SQL
/// step produced, stops the run as the value refusal: the column, its type and the way out, whatever the
/// writer that reads it, never the Arrow library's fault alone. A cell past 28 decimals whose extra digits are
/// zeros is read, and a writer that hands the column on without reading it writes any.
/// </summary>
[Collection("console-serial")]
public sealed class UnfitValueRefusalTests : IDisposable
{
    private const string Refusal =
        "ColumnValueRefusedException: A record: column 'v' (declared decimal(38, 18)) holds a value that does not fit. " +
        "Cast it in the source query or in a SQL step, to a float (approximate) or to text (exact).";

    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-unfit-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData("csv:out.csv")]
    [InlineData("jsonl:out.jsonl")]
    public async Task A_Decimal_Past_A_Decimal_Is_Refused_Naming_The_Column_By_Every_Writer_That_Reads_It(string target)
    {
        var (writer, file) = (target[..target.IndexOf(':')], target[(target.IndexOf(':') + 1)..]);
        var (code, output) = await RunAsync(
            "-i", "duck::memory:", "-q", "select 1 as id, '123456789012.123456789012345678'::decimal(38,18) as v",
            "-o", $"{writer}:{Path.Combine(_dir, file)}", "--no-stats");

        Assert.Equal(1, code);
        Assert.Contains(Refusal, output);
    }

    /// <summary>The duck writer reads the cell only to bring it to a column of another type.</summary>
    [Theory]
    [InlineData("DECIMAL(38,18)", 0, "123456789012.123456789012345678")]
    [InlineData("DECIMAL(38,20)", 1, null)]
    public async Task A_Decimal_Past_A_Decimal_Is_Written_By_The_Duck_Writer_To_A_Column_Of_Its_Type(string column, int expectedCode, string? written)
    {
        var target = Path.Combine(_dir, "out.duckdb");
        using (var duck = new DuckDBConnection($"DataSource={target}"))
        {
            duck.Open();
            using var create = duck.CreateCommand();
            create.CommandText = $"CREATE TABLE t (v {column})";
            create.ExecuteNonQuery();
        }

        var (code, output) = await RunAsync(
            "-i", "duck::memory:", "-q", "select '123456789012.123456789012345678'::decimal(38,18) as v",
            "-o", $"duck:{target}", "-t", "t", "--strategy", "Append", "--no-stats");

        Assert.Equal(expectedCode, code);
        if (expectedCode == 1) Assert.Contains(Refusal, output);
        using var connection = new DuckDBConnection($"DataSource={target}");
        connection.Open();
        using var query = connection.CreateCommand();
        query.CommandText = "SELECT max(v::VARCHAR) FROM t";
        Assert.Equal(written, query.ExecuteScalar() as string);
    }

    [Fact]
    public async Task A_Sum_A_Sql_Step_Carries_Past_A_Decimal_Is_Refused_Naming_The_Column()
    {
        var (code, output) = await RunAsync(
            "-i", "duck::memory:", "-q", "select '1234567890.123456789012345678'::decimal(38,18) as a", "--alias", "src",
            "--from", "src", "--sql", "select a + a * 1000 as v from src", "-o", $"csv:{Path.Combine(_dir, "sum.csv")}", "--no-stats");

        Assert.Equal(1, code);
        Assert.Contains(Refusal, output);
    }

    /// <summary>The Parquet encoder takes the decimal as the source gave it: no <see cref="decimal"/> is in the way.</summary>
    [Fact]
    public async Task A_Decimal_Of_30_Decimals_Is_Written_To_Parquet_As_It_Is()
    {
        var target = Path.Combine(_dir, "half.parquet");

        var (code, _) = await RunAsync(
            "-i", "duck::memory:", "-q", "select '0.5'::decimal(38,30) as v", "-o", $"parquet:{target}", "--no-stats");

        Assert.Equal(0, code);
        Assert.Equal("DECIMAL(38,30) | 0.500000000000000000000000000000", DtPipe.Tests.Unit.Conformance.WriteOutcome.ReadBack("parquet", target));
    }

    [Fact]
    public async Task A_Decimal_Past_28_Decimals_Whose_Extra_Digits_Are_Zeros_Is_Read()
    {
        var target = Path.Combine(_dir, "half.csv");

        var (code, _) = await RunAsync(
            "-i", "duck::memory:", "-q", "select '-0.5'::decimal(38,30) as v", "-o", $"csv:{target}", "--no-stats");

        Assert.Equal(0, code);
        Assert.Equal(["v", "-0.5000000000000000000000000000"], File.ReadAllLines(target));
    }

    // The console wraps a message at its width; the refusal is read on one line.
    private static async Task<(int Code, string Output)> RunAsync(params string[] args)
    {
        var (code, output) = await ConsoleSerialLock.CaptureAsync(() => Program.Main(args));
        return (code, Regex.Replace(output, @"\s+", " "));
    }
}
