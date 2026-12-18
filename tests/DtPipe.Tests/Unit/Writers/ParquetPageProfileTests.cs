using AwesomeAssertions;
using DtPipe.Adapters.Delta;
using DtPipe.Adapters.Parquet;
using DtPipe.Tests.Helpers;
using DtPipe.Tests.Unit.Conformance;
using Xunit;

namespace DtPipe.Tests.Unit.Writers;

/// <summary>
/// The pages and encodings a file leaves with, through the option that names them: the same rows under each profile,
/// in a Parquet file and in the data files of a Delta table, whose checkpoints keep the plain profile either way.
/// </summary>
[Collection("console-serial")]
public sealed class ParquetPageProfileTests : IDisposable
{
    private const string Query = "SELECT i AS id, (i % 2 = 0) AS flag, TIMESTAMP '2024-07-02 09:00:00.123456' + to_microseconds(i) AS moment, "
                                 + "(i * 1.25)::DECIMAL(10,2) AS amount, [i, i + 1] AS nums, 'txt' || i AS label FROM range(0, 20) t(i)";

    private const string Rows = "SELECT id, flag, moment::VARCHAR, amount::VARCHAR, nums::VARCHAR, label FROM {file} ORDER BY id";

    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-pages-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private static Task<(int Exit, string Output)> RunAsync(params string[] args)
        => ConsoleSerialLock.CaptureAsync(() => DtPipe.Program.Main(args));

    /// <summary>The data page type of a column chunk, read off the first page header: 0 for a version 1 page, 3 for a version 2 page.</summary>
    internal static int FirstPageType(string file, string column)
    {
        var offset = long.Parse(ParquetReadback.Scalar(file,
            $"SELECT min(data_page_offset)::VARCHAR FROM parquet_metadata('{file}') WHERE path_in_schema = '{column}'")!);
        using var stream = File.OpenRead(file);
        stream.Seek(offset, SeekOrigin.Begin);
        var header = new byte[2];
        stream.ReadExactly(header);
        // A compact-protocol struct opens with field 1 as an i32 (0x15), whose zigzag varint follows.
        header[0].Should().Be(0x15);
        return header[1] >> 1;
    }

    private static string Encodings(string file, string column)
        => ParquetReadback.Scalar(file, $"SELECT string_agg(encodings, ' ') FROM parquet_metadata('{file}') WHERE path_in_schema = '{column}'")!;

    private static string[] ProfileFlag(string? profile) => profile is null ? [] : ["--parquet-pages", profile];

    [Theory]
    [InlineData(null, 0, "PLAIN")]
    [InlineData("V1Plain", 0, "PLAIN")]
    [InlineData("V2", 3, "DELTA_BINARY_PACKED")]
    public async Task A_Parquet_File_Is_Written_In_The_Profile_The_Option_Names_And_V1Plain_When_It_Names_None(string? profile, int pageType, string integers)
    {
        var file = Path.Combine(_dir, "out.parquet");
        var run = await RunAsync(["-i", "duck::memory:", "--query", Query, "-o", $"parquet:{file}", .. ProfileFlag(profile), "--no-stats"]);
        run.Exit.Should().Be(0, run.Output);

        foreach (var column in new[] { "id", "flag", "moment", "amount" })
            FirstPageType(file, column).Should().Be(pageType, column);
        Encodings(file, "id").Should().Contain(integers);
        if (pageType == 0) Encodings(file, "id").Should().NotContain("DELTA_BINARY_PACKED");
        Encodings(file, "flag").Should().Be(pageType == 0 ? "RLE, PLAIN" : "RLE");
    }

    [Fact]
    public async Task Both_Profiles_Hold_The_Same_Rows()
    {
        var v2 = Path.Combine(_dir, "v2.parquet");
        var v1 = Path.Combine(_dir, "v1.parquet");
        (await RunAsync("-i", "duck::memory:", "--query", Query, "-o", $"parquet:{v2}", "--parquet-pages", "V2", "--no-stats")).Exit.Should().Be(0);
        (await RunAsync("-i", "duck::memory:", "--query", Query, "-o", $"parquet:{v1}", "--parquet-pages", "V1Plain", "--no-stats")).Exit.Should().Be(0);

        ParquetReadback.Scalar(v2, "SELECT count(*)::VARCHAR FROM {file}").Should().Be("20");
        ParquetReadback.Scalar(v2, "SELECT string_agg(r::VARCHAR, ';') FROM (" + Rows + ") r")
            .Should().Be(ParquetReadback.Scalar(v1, "SELECT string_agg(r::VARCHAR, ';') FROM (" + Rows + ") r"));
    }

    [Fact]
    public async Task A_Job_File_Names_The_Profile_Of_A_Parquet_File_And_Of_A_Delta_Table()
    {
        var source = Path.Combine(_dir, "source.parquet");
        (await RunAsync("-i", "duck::memory:", "--query", "SELECT 1 AS id, true AS flag", "-o", $"parquet:{source}", "--no-stats")).Exit.Should().Be(0);
        var file = Path.Combine(_dir, "yaml.parquet");
        var table = Path.Combine(_dir, "yaml-table");
        var job = Path.Combine(_dir, "job.yml");

        File.WriteAllText(job, $"main:\n  input: \"parquet:{source}\"\n  output: \"parquet:{file}\"\n  provider-options:\n    parquet-writer:\n      pages: \"V2\"\n");
        (await RunAsync("--job", job, "--no-stats")).Exit.Should().Be(0);
        FirstPageType(file, "id").Should().Be(3);

        File.WriteAllText(job, $"main:\n  input: \"parquet:{source}\"\n  output: \"delta:{table}\"\n  provider-options:\n    delta:\n      pages: \"V2\"\n");
        (await RunAsync("--job", job, "--no-stats")).Exit.Should().Be(0);
        FirstPageType(Directory.GetFiles(table, "*.parquet").Single(), "id").Should().Be(3);
    }

    [Fact]
    public async Task A_Name_That_Is_No_Profile_Is_Refused_Naming_The_Profiles()
    {
        var run = await RunAsync("-i", "duck::memory:", "--query", "SELECT 1 AS id", "-o", $"parquet:{Path.Combine(_dir, "bad.parquet")}", "--parquet-pages", "V3", "--no-stats");

        run.Exit.Should().NotBe(0);
        run.Output.Should().Contain("--parquet-pages").And.Contain("V2").And.Contain("V1Plain");
        File.Exists(Path.Combine(_dir, "bad.parquet")).Should().BeFalse();
    }

    [Theory]
    [InlineData(null, 0)]
    [InlineData("V2", 3)]
    public async Task The_Data_Files_Of_A_Delta_Table_Follow_The_Option_And_Its_Checkpoints_Never_Do(string? profile, int pageType)
    {
        var table = Path.Combine(_dir, "table");
        // The checkpoint interval is 10: the eleventh version is the first to leave one.
        for (var run = 0; run < 11; run++)
        {
            var written = await RunAsync(["-i", "duck::memory:", "--query", Query, "-o", $"delta:{table}", "--delta-wall-clock", "ntz", .. ProfileFlag(profile), "--no-stats"]);
            written.Exit.Should().Be(0, written.Output);
        }

        var data = Directory.GetFiles(table, "*.parquet");
        data.Should().NotBeEmpty();
        foreach (var file in data)
        {
            FirstPageType(file, "id").Should().Be(pageType, file);
            FirstPageType(file, "flag").Should().Be(pageType, file);
        }

        var checkpoint = Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.checkpoint.parquet").Single();
        FirstPageType(checkpoint, "add, path").Should().Be(0);
        var encodings = ParquetReadback.Scalar(checkpoint, $"SELECT string_agg(encodings, ' ') FROM parquet_metadata('{checkpoint}')")!;
        encodings.Should().NotContain("DELTA");
    }

    [Fact]
    public void The_Delta_Writer_Takes_The_Same_Profiles_As_The_Parquet_Writer()
    {
        new DeltaWriterOptions().Pages.Should().BeNull();
        new ParquetWriterOptions().Pages.Should().BeNull();
        ParquetWriterOptions.DefaultPages.Should().Be(ParquetPageProfile.V1Plain);
    }
}
