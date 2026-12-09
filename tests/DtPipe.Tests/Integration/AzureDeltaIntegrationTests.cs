using System.Diagnostics;
using System.Text.Json;
using AwesomeAssertions;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using DeltaLake;
using DtPipe.Adapters.Delta;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Integration;

/// <summary>
/// The delta writer and reader on Azure Blob Storage, against Azurite and through the dtpipe binary: a table is created
/// and appended to, upserted into and ignored into, two processes that race for a version both land their rows, a run
/// that is interrupted leaves no version, and the reader reads the table back as each version left it.
/// </summary>
public sealed class AzureDeltaIntegrationTests
{
    private const string ContainerName = "dtpipe-delta-bucket";
    private const string ConnectionEnvironmentVariable = "DTPIPE_TEST_AZURITE_CONNECTION";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static async Task<BlobContainerClient> EnsureAzuriteAsync()
    {
        if (!DockerHelper.ShouldReuseInfrastructure() || !await DockerHelper.IsAzuriteReachableAsync())
        {
            Assert.Skip("Azurite integration tests require DTPIPE_TEST_REUSE_INFRA=true with Azurite reachable on 127.0.0.1:10000.");
        }

        var container = new BlobContainerClient(DockerHelper.LocalAzuriteConnectionString, ContainerName);
        await container.CreateIfNotExistsAsync(cancellationToken: Ct);
        return container;
    }

    private static string NewTable() => $"tables/{Guid.NewGuid():N}";

    private static string Location(string table) => $"az://{ContainerName}/{table}";

    /// <summary>The binary, started with the connection in its environment so no secret stands on the command line.</summary>
    private static Process Start(string table, int rows, params string[] more)
        => StartFrom(["-i", $"generate:{rows}"], table, more);

    /// <summary>The binary reading <paramref name="input"/> into the table.</summary>
    private static Process StartFrom(string[] input, string table, params string[] more)
    {
        var info = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        info.Environment[ConnectionEnvironmentVariable] = DockerHelper.LocalAzuriteConnectionString;
        info.Environment["DTPIPE_NO_TUI"] = "1";
        string[] args =
        [
            Path.Combine(AppContext.BaseDirectory, "DtPipe.dll"),
            .. input,
            "-o", $"delta:{Location(table)}",
            "--azure-connection-string", "${{" + ConnectionEnvironmentVariable + "}}",
            "--no-stats",
            .. more,
        ];
        foreach (var arg in args)
            info.ArgumentList.Add(arg);
        return Process.Start(info)!;
    }

    private static Task<(int ExitCode, string Output)> RunAsync(string table, int rows, params string[] more)
        => RunFromAsync(["-i", $"generate:{rows}"], table, more);

    /// <summary>The ids <paramref name="from"/> to <paramref name="to"/> - 1 with a label, read by DuckDB.</summary>
    private static string[] Ids(int from, int to, string label)
        => ["-i", "duck::memory:", "-q", $"SELECT range AS id, '{label}' AS label FROM range({from}, {to})"];

    private static async Task<(int ExitCode, string Output)> RunFromAsync(string[] input, string table, params string[] more)
    {
        using var process = StartFrom(input, table, more);
        var output = process.StandardError.ReadToEndAsync(Ct);
        var standard = process.StandardOutput.ReadToEndAsync(Ct);
        await process.WaitForExitAsync(Ct);
        return (process.ExitCode, await output + await standard);
    }

    /// <summary>The names under the table's <c>_delta_log</c>, in order.</summary>
    private static async Task<List<string>> LogAsync(BlobContainerClient container, string table)
    {
        var names = new List<string>();
        await foreach (var blob in container.GetBlobsAsync(BlobTraits.None, BlobStates.None, prefix: $"{table}/_delta_log/", cancellationToken: Ct))
            names.Add(blob.Name[(table.Length + 1)..]);
        return names;
    }

    private static async Task<int> DataFilesAsync(BlobContainerClient container, string table)
    {
        var count = 0;
        await foreach (var blob in container.GetBlobsAsync(BlobTraits.None, BlobStates.None, prefix: $"{table}/", cancellationToken: Ct))
            if (blob.Name.EndsWith(".parquet", StringComparison.Ordinal)) count++;
        return count;
    }

    /// <summary>The rows the log's <c>add</c> actions announce, a table that only appends and never removes.</summary>
    private static async Task<long> RowsAsync(BlobContainerClient container, string table)
    {
        long rows = 0;
        foreach (var name in await LogAsync(container, table))
        {
            if (!name.EndsWith(".json", StringComparison.Ordinal)) continue;
            var commit = await container.GetBlobClient($"{table}/{name}").DownloadContentAsync(Ct);
            foreach (var line in commit.Value.Content.ToString().Split('\n', StringSplitOptions.RemoveEmptyEntries))
            {
                using var action = JsonDocument.Parse(line);
                if (!action.RootElement.TryGetProperty("add", out var add)) continue;
                using var stats = JsonDocument.Parse(add.GetProperty("stats").GetString()!);
                rows += stats.RootElement.GetProperty("numRecords").GetInt64();
            }
        }
        return rows;
    }

    private static string Version(int version) => $"_delta_log/{version:D20}.json";

    [Fact]
    public async Task A_Run_Creates_The_Table_As_Version_0()
    {
        var container = await EnsureAzuriteAsync();
        var table = NewTable();

        var (exit, output) = await RunAsync(table, 100);

        exit.Should().Be(0, output);
        (await LogAsync(container, table)).Should().Equal(Version(0));
        (await DataFilesAsync(container, table)).Should().Be(1);
        (await RowsAsync(container, table)).Should().Be(100);
    }

    [Fact]
    public async Task An_Append_Adds_One_Version_And_Keeps_The_Rows()
    {
        var container = await EnsureAzuriteAsync();
        var table = NewTable();
        (await RunAsync(table, 100)).ExitCode.Should().Be(0);

        var (exit, output) = await RunAsync(table, 50, "--strategy", "Append");

        exit.Should().Be(0, output);
        (await LogAsync(container, table)).Should().Equal(Version(0), Version(1));
        (await RowsAsync(container, table)).Should().Be(150);
    }

    /// <summary>Each active file of the table, by its statistics: rows, least and greatest id.</summary>
    private static async Task<List<(long Rows, long Min, long Max)>> FilesAsync(BlobContainerClient container, string table)
    {
        var snapshot = await DeltaLogReplay.ReadLatestAsync(StoreOf(container, table), Ct);
        return snapshot!.Files.Values.Select(f =>
        {
            using var stats = JsonDocument.Parse(f.Stats!);
            var root = stats.RootElement;
            return (root.GetProperty("numRecords").GetInt64(), root.GetProperty("minValues").GetProperty("id").GetInt64(),
                root.GetProperty("maxValues").GetProperty("id").GetInt64());
        }).Order().ToList();
    }

    [Fact]
    public async Task An_Upsert_Rewrites_The_File_That_Holds_Its_Keys_In_One_Version()
    {
        var container = await EnsureAzuriteAsync();
        var table = NewTable();
        (await RunFromAsync(Ids(0, 100, "old"), table)).ExitCode.Should().Be(0);

        var (exit, output) = await RunFromAsync(Ids(50, 150, "new"), table, "--strategy", "Upsert", "--key", "id");

        exit.Should().Be(0, output);
        (await LogAsync(container, table)).Should().Equal(Version(0), Version(1));
        (await FilesAsync(container, table)).Should().Equal((50L, 0L, 49L), (100L, 50L, 149L));
        (await DataFilesAsync(container, table)).Should().Be(3, "the file it rewrote stays until a vacuum deletes it");
    }

    [Fact]
    public async Task An_Ignore_Adds_Only_The_Keys_The_Table_Lacks()
    {
        var container = await EnsureAzuriteAsync();
        var table = NewTable();
        (await RunFromAsync(Ids(0, 100, "old"), table)).ExitCode.Should().Be(0);

        var (exit, output) = await RunFromAsync(Ids(50, 150, "new"), table, "--strategy", "Ignore", "--key", "id");

        exit.Should().Be(0, output);
        (await LogAsync(container, table)).Should().Equal(Version(0), Version(1));
        (await FilesAsync(container, table)).Should().Equal((50L, 100L, 149L), (100L, 0L, 99L));
        (await DataFilesAsync(container, table)).Should().Be(2, "the run's file that held kept keys is deleted once rewritten");
    }

    [Fact]
    public async Task Two_Processes_Racing_For_A_Version_Both_Land_Their_Rows_In_Consecutive_Versions()
    {
        var container = await EnsureAzuriteAsync();

        // The commit of each run comes at its end, so both reach it together; a few rounds make a lost race likely.
        for (var round = 0; round < 3; round++)
        {
            var table = NewTable();
            (await RunAsync(table, 10)).ExitCode.Should().Be(0);

            using var first = Start(table, 200_000, "--strategy", "Append");
            using var second = Start(table, 200_000, "--strategy", "Append");
            var outputs = new[] { first, second }
                .Select(p => (p.StandardError.ReadToEndAsync(Ct), p.StandardOutput.ReadToEndAsync(Ct))).ToArray();
            await Task.WhenAll(first.WaitForExitAsync(Ct), second.WaitForExitAsync(Ct));

            var report = string.Concat(await Task.WhenAll(outputs.Select(async o => await o.Item1 + await o.Item2)));
            first.ExitCode.Should().Be(0, report);
            second.ExitCode.Should().Be(0, report);
            (await LogAsync(container, table)).Should().Equal(Version(0), Version(1), Version(2));
            (await RowsAsync(container, table)).Should().Be(10 + 2 * 200_000);
        }
    }

    [Fact]
    public async Task An_Interrupted_Run_Leaves_No_Version()
    {
        if (OperatingSystem.IsWindows()) Assert.Skip("The interruption is a POSIX signal.");
        var container = await EnsureAzuriteAsync();
        var table = NewTable();
        (await RunAsync(table, 10)).ExitCode.Should().Be(0);

        using var run = Start(table, 1_000_000_000, "--strategy", "Append");
        var output = run.StandardError.ReadToEndAsync(Ct);
        var standard = run.StandardOutput.ReadToEndAsync(Ct);
        // Past the start-up, with rows flowing, so the signal comes mid-run.
        await Task.Delay(TimeSpan.FromSeconds(5), Ct);
        run.HasExited.Should().BeFalse("the run must still be writing when the signal comes");

        using (var kill = Process.Start("kill", ["-INT", run.Id.ToString()])!)
            await kill.WaitForExitAsync(Ct);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(60));
        await run.WaitForExitAsync(timeout.Token);

        run.ExitCode.Should().Be(130, await output + await standard);
        (await LogAsync(container, table)).Should().Equal(Version(0));
        (await DataFilesAsync(container, table)).Should().Be(1, "only the file of version 0 stays");
    }

    /// <summary>The rows the binary reads from the table into CSV on its standard output, ordered.</summary>
    private static async Task<List<string>> ReadAsync(string table, params string[] more)
    {
        var info = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        info.Environment[ConnectionEnvironmentVariable] = DockerHelper.LocalAzuriteConnectionString;
        info.Environment["DTPIPE_NO_TUI"] = "1";
        string[] args =
        [
            Path.Combine(AppContext.BaseDirectory, "DtPipe.dll"),
            "-i", $"delta:{Location(table)}",
            "--azure-connection-string", "${{" + ConnectionEnvironmentVariable + "}}",
            .. more,
            "-o", "csv:-",
            "--no-stats",
        ];
        foreach (var arg in args)
            info.ArgumentList.Add(arg);
        using var process = Process.Start(info)!;
        var error = process.StandardError.ReadToEndAsync(Ct);
        var output = process.StandardOutput.ReadToEndAsync(Ct);
        await process.WaitForExitAsync(Ct);
        process.ExitCode.Should().Be(0, await error + await output);
        return (await output).Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Skip(1).Order(StringComparer.Ordinal).ToList();
    }

    [Fact]
    public async Task A_Table_On_Azure_Reads_Back_As_Each_Version_Left_It()
    {
        await EnsureAzuriteAsync();
        var table = NewTable();
        (await RunFromAsync(Ids(0, 100, "old"), table)).ExitCode.Should().Be(0);
        (await RunFromAsync(Ids(50, 150, "new"), table, "--strategy", "Upsert", "--key", "id")).ExitCode.Should().Be(0);

        var latest = await ReadAsync(table);
        var first = await ReadAsync(table, "--delta-version", "0");

        latest.Should().Equal(Enumerable.Range(0, 150).Select(id => $"{id},{(id < 50 ? "old" : "new")}").Order(StringComparer.Ordinal));
        first.Should().Equal(Enumerable.Range(0, 100).Select(id => $"{id},old").Order(StringComparer.Ordinal));
    }

    private static AzureDeltaStore StoreOf(BlobContainerClient container, string table)
        => new(container, table, Location(table), text => text ?? string.Empty);

    [Fact]
    public async Task A_Second_Creation_Of_A_Commit_Is_A_Conflict_And_Leaves_The_First_Content()
    {
        var container = await EnsureAzuriteAsync();
        var table = NewTable();
        var store = StoreOf(container, table);
        var key = DeltaLogFile.CommitKey(3);

        (await store.CreateIfAbsentAsync(key, "first"u8.ToArray(), Ct)).Should().BeTrue();
        (await store.CreateIfAbsentAsync(key, "second"u8.ToArray(), Ct)).Should().BeFalse("a taken name is a lost race, never a fault");

        System.Text.Encoding.UTF8.GetString((await store.ReadAllBytesAsync(key, Ct))!).Should().Be("first");
    }

    [Fact]
    public async Task Of_Creations_Racing_For_One_Commit_One_Wins_And_The_Others_Are_Conflicts()
    {
        var container = await EnsureAzuriteAsync();
        var table = NewTable();
        var store = StoreOf(container, table);
        var key = DeltaLogFile.CommitKey(0);
        using var start = new ManualResetEventSlim();

        var racers = Enumerable.Range(0, 8).Select(i => Task.Run(async () =>
        {
            start.Wait(Ct);
            return (Racer: i, Won: await store.CreateIfAbsentAsync(key, System.Text.Encoding.UTF8.GetBytes($"racer {i}"), Ct));
        }, Ct)).ToList();
        start.Set();
        var results = await Task.WhenAll(racers);

        var winner = results.Should().ContainSingle(r => r.Won).Subject;
        System.Text.Encoding.UTF8.GetString((await store.ReadAllBytesAsync(key, Ct))!).Should().Be($"racer {winner.Racer}");
    }
}
