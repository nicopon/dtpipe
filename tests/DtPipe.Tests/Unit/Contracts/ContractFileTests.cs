using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Contracts;
using Xunit;

namespace DtPipe.Tests.Unit.Contracts;

/// <summary>
/// A contract file a person edited is refused by name by every subcommand that reads it, never with a stack trace.
/// </summary>
[Collection("console-serial")]
public sealed class ContractFileTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("contract-file-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    [Theory]
    [InlineData("show")]
    [InlineData("diff")]
    public async Task A_Hash_That_Is_Not_A_Sha256_Is_Refused_By_Name(string command)
    {
        var contract = DataContract.FromSchema(new Schema([new Field("id", Int64Type.Default, false)], null), "batch");
        var path = Path.Combine(_dir, "edited.json");
        (contract with { Hash = "abc" }).Write(path);

        var (code, captured) = await ConsoleSerialLock.CaptureAsync(() =>
            Program.Main(command == "diff" ? ["contract", command, path, path] : ["contract", command, path]));

        Assert.Equal(1, code);
        Assert.Contains("SHA-256", captured);
    }
}
