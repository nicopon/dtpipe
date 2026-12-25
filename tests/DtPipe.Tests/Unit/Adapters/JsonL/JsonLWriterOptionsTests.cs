using Xunit;

namespace DtPipe.Tests.Unit.Adapters.JsonL;

/// <summary>The JSONL writer writes UTF-8: a job that asks for another encoding is told the key is not one.</summary>
[Collection("console-serial")]
public sealed class JsonLWriterOptionsTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("jsonl-writer-options-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    [Fact]
    public async Task An_Encoding_Is_Refused_By_Name()
    {
        var job = Path.Combine(_dir, "job.yaml");
        var output = Path.Combine(_dir, "out.jsonl");
        await File.WriteAllTextAsync(job, $"main:\n  input: generate:1\n  output: jsonl:{output}\n  provider-options:\n    jsonl-writer:\n      encoding: UTF-16\n", TestContext.Current.CancellationToken);

        var (code, captured) = await ConsoleSerialLock.CaptureAsync(() => Program.Main(["--job", job, "--strict-bindings"]));

        Assert.Equal(1, code);
        Assert.Contains("'encoding'", captured);
    }
}
