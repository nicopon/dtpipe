using System.Runtime.Versioning;
using DtPipe.Adapters.Common;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Common;

/// <summary>
/// A file that holds data is replaced by a complete one only: a query that opens it by itself reads it whole while the
/// run writes, and a run that does not commit leaves it as it was.
/// </summary>
public sealed class LocalFileOutputTests : IDisposable
{
    private const int Rows = 20_000;

    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-local-output-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData("csv", "read_csv")]
    [InlineData("jsonl", "read_json")]
    [InlineData("parquet", "read_parquet")]
    public async Task A_Run_Whose_Query_Reads_The_File_It_Writes_Keeps_Every_Row(string format, string function)
    {
        Assert.SkipWhen(OperatingSystem.IsWindows(), "Windows refuses the query the file the writer holds");
        var file = Path.Combine(_dir, "data." + format);
        var query = $"SELECT * FROM {function}('{file}')";
        Assert.Equal(0, await Program.Main(["-i", $"generate:{Rows}", "-o", $"{format}:{file}", "--no-stats"]));

        Assert.Equal(0, await Program.Main(["-i", "duck:memory", "-q", query, "-o", $"{format}:{file}", "--no-stats"]));
        Assert.Equal(Rows, Count(function, file));

        Assert.Equal(0, await Program.Main(
            ["-i", "generate:1", "--alias", "g", "--from", "g", "--sql", query, "-o", $"{format}:{file}", "--no-stats"]));
        Assert.Equal(Rows, Count(function, file));
        Assert.Equal([file], Directory.GetFiles(_dir));
    }

    [Fact]
    public async Task A_Run_That_Does_Not_Commit_Leaves_The_File_And_Nothing_Beside_It()
    {
        var file = Path.Combine(_dir, "data.csv");
        File.WriteAllText(file, "as it was");

        var output = WriterOutput.ForLocalFile(file);
        await using (var stream = output.Open())
        {
            stream.Write("half of"u8);
            await output.AbandonAsync();
            output.Discard();
        }

        Assert.Equal("as it was", File.ReadAllText(file));
        Assert.Equal([file], Directory.GetFiles(_dir));
    }

    [Fact]
    public async Task A_Run_That_Cannot_Write_Beside_The_File_Leaves_It_And_Releases_It()
    {
        var file = Path.Combine(_dir, "data.csv");
        File.WriteAllText(file, "as it was");
        Directory.CreateDirectory(file + ".dtpipe-partial");

        var output = WriterOutput.ForLocalFile(file);
        Assert.ThrowsAny<Exception>(output.Open);
        await output.AbandonAsync();

        Assert.Equal("as it was", File.ReadAllText(file));
        File.WriteAllText(file, "no longer held");
    }

    [Fact]
    [UnsupportedOSPlatform("windows")]
    public async Task A_Link_Stays_And_Its_File_Is_Replaced_With_The_Same_Mode()
    {
        Assert.SkipWhen(OperatingSystem.IsWindows(), "a link needs a privilege there, and a file has no mode");
        var file = Path.Combine(_dir, "real.csv");
        var link = Path.Combine(_dir, "link.csv");
        File.WriteAllText(file, "as it was");
        File.SetUnixFileMode(file, UnixFileMode.UserRead | UnixFileMode.UserWrite);
        File.CreateSymbolicLink(link, "real.csv");

        var output = WriterOutput.ForLocalFile(link);
        await using (var stream = output.Open())
        {
            stream.Write("replaced"u8);
            await output.CommitAsync(TestContext.Current.CancellationToken);
        }

        Assert.Equal("real.csv", new FileInfo(link).LinkTarget);
        Assert.Equal("replaced", File.ReadAllText(file));
        Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, File.GetUnixFileMode(file));
    }

    private static long Count(string function, string file)
    {
        using var duck = new global::DuckDB.NET.Data.DuckDBConnection("DataSource=:memory:");
        duck.Open();
        using var command = duck.CreateCommand();
        command.CommandText = $"SELECT count(*) FROM {function}('{file}')";
        return (long)command.ExecuteScalar()!;
    }
}
