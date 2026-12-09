using System.Text.RegularExpressions;
using Xunit;

namespace DtPipe.Tests.Unit.Services;

/// <summary>
/// A cell no CLR value of its column holds, met where the writer's side reads a batch a source or a SQL
/// step produced, stops the run as the value refusal: the column, its type and the way out, whatever the
/// writer, never the Arrow library's fault alone. A cell past 28 decimals whose extra digits are zeros is
/// read.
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
    [InlineData("duck:out.duckdb", "-t", "t")]
    [InlineData("parquet:out.parquet")]
    public async Task A_Decimal_Past_A_Decimal_Is_Refused_Naming_The_Column_By_Every_Writer(string target, params string[] writerFlags)
    {
        var (writer, file) = (target[..target.IndexOf(':')], target[(target.IndexOf(':') + 1)..]);
        var (code, output) = await RunAsync([
            "-i", "duck::memory:", "-q", "select 1 as id, '123456789012.123456789012345678'::decimal(38,18) as v",
            "-o", $"{writer}:{Path.Combine(_dir, file)}", .. writerFlags, "--no-stats"]);

        Assert.Equal(1, code);
        Assert.Contains(Refusal, output);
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

    /// <summary>The Parquet encoder scales a value to its column's decimals in a decimal, which has 28.</summary>
    [Fact]
    public async Task A_Decimal_The_Parquet_Encoder_Cannot_Scale_Is_Refused_Naming_The_Column()
    {
        var (code, output) = await RunAsync(
            "-i", "duck::memory:", "-q", "select '0.5'::decimal(38,30) as v", "-o", $"parquet:{Path.Combine(_dir, "half.parquet")}", "--no-stats");

        Assert.Equal(1, code);
        Assert.Contains("A record: column 'v' (declared decimal(38, 30)) holds a value that does not fit.", output);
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
