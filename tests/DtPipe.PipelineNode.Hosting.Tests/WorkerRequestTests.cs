using DtPipe.Jobs;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// What a read worker is asked is what a child would have run: a read's own values become its own <c>--params</c> and nothing
/// else, and each standard stream of the command becomes a file of the request's directory.
/// </summary>
public sealed class WorkerRequestTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("worker-request-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private string Job(string text)
    {
        var path = Path.Combine(_dir, "source-job.yaml");
        File.WriteAllText(path, text);
        return path;
    }

    private string Request(string name) => Path.Combine(Directory.CreateDirectory(Path.Combine(_dir, name)).FullName);

    [Fact]
    public void A_Reads_Values_Become_Its_Own_Params_And_Each_Dash_Endpoint_A_File_Of_Its_Directory()
    {
        var dir = Request("r1");
        var (csv, csvFile) = WorkerRequest.Compose(1, ["--input", "sqlite:shop.db", "--output", "csv:-", "--no-stats"], null, dir);
        Assert.Equal(Path.Combine(dir, "stdout.csv"), csvFile);
        Assert.Equal(["--input", "sqlite:shop.db", "--output", "csv:" + csvFile, "--no-stats"], csv.Args);
        Assert.Equal(dir, csv.Directory);
        var (shortForm, _) = WorkerRequest.Compose(8, ["-i", "sqlite:shop.db", "-O", "csv:-"], null, dir);
        Assert.Equal(["-i", "sqlite:shop.db", "-O", "csv:" + csvFile], shortForm.Args);

        var sample = Job("brick:\n  input: csv:orders.csv\n  output: arrow:-\n");
        var values = new Dictionary<string, string> { [ParameterValues.Variable] = """{"p":"b","region":"EU"}""" };
        var (arrow, arrowFile) = WorkerRequest.Compose(2, ["--job", sample, "--limit", "5"], values, dir);
        Assert.Equal(Path.Combine(dir, "stdout.arrows"), arrowFile);
        Assert.Equal(["--job", Path.Combine(dir, "job.yaml"), "--limit", "5", "--params", "p=b,region=EU"], arrow.Args);
        var job = File.ReadAllText(Path.Combine(dir, "job.yaml"));
        Assert.Contains("arrow:" + arrowFile, job);
        Assert.Contains("csv:orders.csv", job);

        var check = Job("brick:\n  input: arrow:-\n  output: sqlite:shop.db\n");
        var (read, none) = WorkerRequest.Compose(3, ["contract", "check", "--job", check], null, Request("r3"));
        Assert.Null(none);
        Assert.Contains("stdin.arrows", File.ReadAllText(Path.Combine(_dir, "r3", "job.yaml")));
        Assert.DoesNotContain("--params", read.Args);

        // Without a value there is no --params: nothing a read gave the one before can reach this one.
        var (bare, _) = WorkerRequest.Compose(4, ["--job", sample], new Dictionary<string, string>(), Request("r4"));
        Assert.DoesNotContain("--params", bare.Args);

        Assert.Contains("DTPIPE_ELSE", Assert.Throws<InvalidOperationException>(() =>
            WorkerRequest.Compose(5, ["--job", sample], new Dictionary<string, string> { ["DTPIPE_ELSE"] = "x" }, Request("r5"))).Message);
        Assert.Contains("comma", Assert.Throws<InvalidOperationException>(() =>
            WorkerRequest.Compose(6, ["--job", sample], new Dictionary<string, string> { [ParameterValues.Variable] = """{"p":"a,b"}""" }, Request("r6"))).Message);
        Assert.Contains("'-'", Assert.Throws<InvalidOperationException>(() =>
            WorkerRequest.Compose(7, ["--input", "-"], null, Request("r7"))).Message);
    }
}
