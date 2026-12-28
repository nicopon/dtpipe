using System.Text.Json;
using DtPipe.Cli.Worker;
using DtPipe.Jobs;
using Microsoft.Data.Sqlite;
using Xunit;
using static DtPipe.Jobs.ReadWorkerProtocol;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// The resident read worker answers a request as the command line would, and nothing of one request reaches the next: its
/// parameters, its error output, its console output and its files.
/// </summary>
[Collection("console-serial")]
public sealed class ReadWorkerTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "dtpipe-read-worker-" + Guid.NewGuid().ToString("N"));

    public ReadWorkerTests() => Directory.CreateDirectory(_root);

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch { /* best effort */ }
    }

    private string Fixture()
    {
        var path = Path.Combine(_root, "in.csv");
        File.WriteAllText(path, "id,name\n1,a\n2,b\n3,c\n");
        return path;
    }

    /// <summary>A job whose output file is named by its parameter <c>p</c>, in a directory of its own.</summary>
    private string Job(string directory)
    {
        Directory.CreateDirectory(directory);
        var job = Path.Combine(directory, "job.yaml");
        File.WriteAllText(job, $$$"""
            landing:
              input: csv:{{{Fixture()}}}
              output: csv:{{{directory}}}/out-${{param://p}}.csv
              parameters:
                p: { type: enum, values: [a, b], default: a }
            """);
        return job;
    }

    private static ReadWorkerRequest Request(long id, string directory, params string[] args) => new(id, args, directory);

    private static async Task<(int Code, string Out)> RunAloneAsync(params string[] args)
    {
        var original = Console.Out;
        var captured = new StringWriter();
        Console.SetOut(captured);
        try { return (await Program.Main(args), captured.ToString()); }
        finally { Console.SetOut(original); }
    }

    private static IEnumerable<string> Files(string directory) =>
        Directory.GetFiles(directory).Select(Path.GetFileName).Where(n => n != "job.yaml" && n != ConsoleOutFile).Order()!;

    [Fact]
    public async Task Two_Requests_In_A_Row_Answer_As_The_Cli_Does_And_The_Second_Sees_Nothing_Of_The_First()
    {
        var (first, second, third) = (Path.Combine(_root, "r1"), Path.Combine(_root, "r2"), Path.Combine(_root, "r3"));
        var (aloneFirst, aloneSecond) = (Path.Combine(_root, "a1"), Path.Combine(_root, "a2"));
        var input = Fixture();

        await ConsoleSerialLock.RunAsync(async () =>
        {
            var lines = new[]
            {
                Request(7, first, "--job", Job(first), "--params", "p=b"),
                Request(8, second, "--job", Job(second)),
                Request(9, third, "inspect", "--input", "csv:" + input, "--format", "json"),
            }.Select(Line);
            var protocol = new StringWriter();

            var exit = await ReadWorker.ServeAsync(new StringReader(string.Join('\n', lines) + "\n"), protocol, CancellationToken.None);

            var protocolLines = protocol.ToString().Split('\n', StringSplitOptions.RemoveEmptyEntries);
            Assert.Equal(0, exit);
            Assert.Equal(4, protocolLines.Length);
            Assert.Equal(ReadWorkerProtocol.Version, JsonSerializer.Deserialize<ReadWorkerReady>(protocolLines[0], Json)!.Protocol);
            var responses = protocolLines.Skip(1).Select(l => JsonSerializer.Deserialize<ReadWorkerResponse>(l, Json)!).ToArray();
            Assert.Equal([7L, 8L, 9L], responses.Select(r => r.Id));
            Assert.All(responses, r => Assert.Equal(0, r.ExitCode));

            // What the same arguments give when run alone.
            Assert.Equal(0, (await RunAloneAsync("--job", Job(aloneFirst), "--params", "p=b")).Code);
            Assert.Equal(0, (await RunAloneAsync("--job", Job(aloneSecond))).Code);
            var inspected = await RunAloneAsync("inspect", "--input", "csv:" + input, "--format", "json");

            Assert.Equal(["out-b.csv"], Files(first));
            Assert.Equal(["out-a.csv"], Files(second));
            Assert.Equal(File.ReadAllBytes(Path.Combine(aloneFirst, "out-b.csv")), File.ReadAllBytes(Path.Combine(first, "out-b.csv")));
            Assert.Equal(File.ReadAllBytes(Path.Combine(aloneSecond, "out-a.csv")), File.ReadAllBytes(Path.Combine(second, "out-a.csv")));
            Assert.Equal(inspected.Out, File.ReadAllText(Path.Combine(third, ConsoleOutFile)));
            Assert.Empty(File.ReadAllText(Path.Combine(first, ConsoleOutFile)));
            Assert.Empty(File.ReadAllText(Path.Combine(second, ConsoleOutFile)));

            Assert.Contains("out-b", responses[0].Stderr);
            Assert.Contains("out-a", responses[1].Stderr);
            // Nothing of the first reaches the second: not its directory, its values, its error output.
            Assert.DoesNotContain("r1", responses[1].Stderr);
            Assert.DoesNotContain("out-b", responses[1].Stderr);
            Assert.DoesNotContain("r1", responses[2].Stderr);
            return 0;
        });
    }

    /// <summary>A database replaced between two requests, as a nightly drop does, is read in the file that stands there now.</summary>
    [Fact]
    public async Task A_Sqlite_File_Replaced_Between_Two_Requests_Is_Read_Anew()
    {
        var database = Database("base.sqlite", "old");
        string Read(long id) => Line(Request(id, Path.Combine(_root, $"r{id}"),
            "--input", "sqlite:" + database, "--query", "SELECT name FROM t", "--output", $"csv:{_root}/out-{id}.csv"));

        await ConsoleSerialLock.RunAsync(async () =>
        {
            var requests = new Requests(() => Read(1), () =>
            {
                File.Move(Database("next.sqlite", "new"), database, overwrite: true);
                return Read(2);
            });

            Assert.Equal(0, await ReadWorker.ServeAsync(requests, new StringWriter(), CancellationToken.None));

            Assert.Equal(["name", "old"], File.ReadAllLines(Path.Combine(_root, "out-1.csv")));
            Assert.Equal(["name", "new"], File.ReadAllLines(Path.Combine(_root, "out-2.csv")));
            return 0;
        });
    }

    /// <summary>A database whose table <c>t</c> holds one name, on a connection that leaves no hold on the file.</summary>
    private string Database(string file, string name)
    {
        var path = Path.Combine(_root, file);
        using var connection = new SqliteConnection($"Data Source={path};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"CREATE TABLE t(name TEXT); INSERT INTO t VALUES ('{name}');";
        command.ExecuteNonQuery();
        return path;
    }

    /// <summary>The request lines of a host, each made when the worker asks for it: once it has answered the one before.</summary>
    private sealed class Requests(params Func<string>[] lines) : TextReader
    {
        private int _next;

        public override ValueTask<string?> ReadLineAsync(CancellationToken cancellationToken) =>
            new(_next < lines.Length ? lines[_next++]() : null);
    }

    [Fact]
    public void A_Command_Beyond_A_Brick_Read_Is_Refused_By_Name()
    {
        var arrowOutput = Path.Combine(_root, "stdout.yaml");
        File.WriteAllText(arrowOutput, "landing:\n  input: generate:2\n  output: arrow:-\n");

        Assert.Contains("node", ReadWorker.Refusal(["node", "--runner"])!);
        Assert.Contains("mcp", ReadWorker.Refusal(["mcp"])!);
        Assert.Contains("studio", ReadWorker.Refusal(["studio"])!);
        Assert.Contains(Command, ReadWorker.Refusal([Command])!);
        Assert.Contains("--edges-only", ReadWorker.Refusal(["--job", "j.yaml", "--edges-only"])!);
        Assert.Contains("csv:-", ReadWorker.Refusal(["-i", "generate:2", "-o", "csv:-"])!);
        Assert.Contains("landing", ReadWorker.Refusal(["--job", arrowOutput])!);
        Assert.Contains("landing", ReadWorker.Refusal(["-j", arrowOutput])!);

        Assert.Null(ReadWorker.Refusal(["-i", "generate:2", "-o", "csv:/tmp/x.csv"]));
        Assert.Null(ReadWorker.Refusal(["inspect", "--input", "csv:/tmp/x.csv"]));
        Assert.Null(ReadWorker.Refusal(["contract", "check"]));
    }
}
