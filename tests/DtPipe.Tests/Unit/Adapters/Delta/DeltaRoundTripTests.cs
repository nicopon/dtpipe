using AwesomeAssertions;
using DtPipe.Tests.Unit.Conformance;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// A table the delta writer wrote is read back by the delta reader into what its source holds: for every type a Delta
/// table takes, the checksum of the table equals the checksum of the Parquet file it was written from. A wall clock
/// goes in as a wall clock (<c>ntz</c>): <c>utc</c> stores it as an instant, a declared change of type.
/// </summary>
[Collection("console-serial")]
public sealed class DeltaRoundTripTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-delta-roundtrip-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    public static TheoryData<string, string> Cells()
    {
        var cells = new TheoryData<string, string>();
        foreach (var cell in WriteConformanceTests.DeltaUpsertCells())
        {
            if (cell.Data.Item2 != "utc") cells.Add(cell.Data.Item1, cell.Data.Item2);
        }
        return cells;
    }

    [Theory]
    [MemberData(nameof(Cells))]
    public async Task A_Table_Reads_Back_To_The_Checksum_Of_Its_Source(string name, string option)
    {
        var arrow = Path.Combine(_dir, "source.arrow");
        ArrowTypeCases.Named(name).WriteIpc(arrow);
        var parquet = Path.Combine(_dir, "source.parquet");
        var table = Path.Combine(_dir, "table");
        string[] options = option == "" ? [] : ["--delta-wall-clock", option];

        // The parquet file is what DuckDB-free dtpipe writes from the case, and the table is written from that file.
        (await RunAsync("-i", $"arrow:{arrow}", "-o", $"parquet:{parquet}", "--no-stats")).Exit.Should().Be(0);
        var created = await RunAsync(["-i", $"parquet:{parquet}", "-o", $"delta:{table}", .. options, "--no-stats"]);
        created.Exit.Should().Be(0, created.Output);

        var expected = await ChecksumAsync($"parquet:{parquet}");
        var actual = await ChecksumAsync($"delta:{table}");
        actual.Should().Be(expected);
    }

    /// <summary>A list of text and a list of binary go into a table as <c>array</c> columns, as DuckDB reads them back, and read back.</summary>
    [Fact]
    public async Task A_List_Of_Text_Or_Binary_Is_Written_And_Read_Back()
    {
        var parquet = Path.Combine(_dir, "lists.parquet");
        var table = Path.Combine(_dir, "table");
        const string query = "SELECT 1 AS id, ['a', NULL, ''] AS t, ['abc'::BLOB, NULL, ''::BLOB] AS b "
                             + "UNION ALL SELECT 2, [], [] UNION ALL SELECT 3, NULL, NULL";

        (await RunAsync("-i", "duck::memory:", "--query", query, "-o", $"parquet:{parquet}", "--no-stats")).Exit.Should().Be(0);
        var created = await RunAsync("-i", $"parquet:{parquet}", "-o", $"delta:{table}", "--no-stats");
        created.Exit.Should().Be(0, created.Output);

        (await DeltaDataWriterTests.Rows(table, "id, t::VARCHAR, b::VARCHAR")).Should().Equal(
            "1 | [a, NULL, ''] | [abc, NULL, '']", "2 | [] | []", "3 | null | null");
        (await ChecksumAsync($"delta:{table}")).Should().Be(await ChecksumAsync($"parquet:{parquet}"));
    }

    private async Task<string> ChecksumAsync(string source)
    {
        var target = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".sum");
        var run = await RunAsync("-i", source, "-o", $"checksum:{target}", "--no-stats");
        run.Exit.Should().Be(0, run.Output);
        return File.ReadAllText(target);
    }

    private static Task<(int Exit, string Output)> RunAsync(params string[] args)
        => ConsoleSerialLock.CaptureAsync(() => DtPipe.Program.Main(args));
}
