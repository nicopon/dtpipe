using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>Which source bricks a node holds to the contract a launch hands it: those whose owner and whose run say nothing else of their schema.</summary>
public sealed class FragmentContractsTests : IDisposable
{
    private const string Contract = """{"version":1}""";

    private static readonly FragmentUnit[] Units = [new("src", FragmentUnitKind.SourceSend, "src")];

    private readonly string _dir = Directory.CreateTempSubdirectory("contracts-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private static string Job(string branch) => "src:\n" + string.Concat(branch.Split('\n').Select(l => $"  {l}\n"));

    private (string Yaml, IReadOnlyList<string> Held) Arm(string branch, string? region) => FragmentContracts.Arm(
        Job(branch), Units, new Dictionary<string, ContractLaunch> { ["src"] = new(Contract, ContractRules.Same) },
        region is null ? null : new Dictionary<string, string> { ["region"] = region }, _dir);

    [Theory]
    [InlineData("input: sqlite:a\noutput: arrow:-", null)]
    [InlineData("input: sqlite:a_${{param://region}}\noutput: arrow:-\nparameters:\n  region: { type: enum, values: [EU, US], default: EU }", "EU")]
    public void A_Brick_That_Says_Nothing_Of_Its_Schema_Is_Held_To_The_Contract(string branch, string? region)
    {
        var (yaml, held) = Arm(branch, region);

        Assert.Equal(["src"], held);
        var armed = JobYaml.Branches(JobYaml.Parse(yaml)).Single().Branch;
        var file = JobYaml.Scalar(armed, "schema-load")!;
        Assert.Equal(Contract, File.ReadAllText(file));
        Assert.Equal(_dir, Path.GetDirectoryName(file));
        Assert.Equal(ContractRules.Same, JobYaml.Scalar(armed, "schema-load-mode"));
    }

    // The contract an observation reads is the one after the steps, and the one the default values give: the source of another run is not held to it.
    [Theory]
    [InlineData("input: csv:a\noutput: arrow:-\nschema-load: owner.json")]
    [InlineData("input: csv:a\noutput: arrow:-\nprovider-options:\n  csv:\n    schema-load: owner.json")]
    [InlineData("input: csv:a\noutput: arrow:-\nprovider-options:\n  csv:\n    column-types: id:int64")]
    [InlineData("input: csv:a\noutput: arrow:-\nprovider-options:\n  csv:\n    ColumnTypes: id:int64")]
    [InlineData("input: csv:a\noutput: arrow:-\nprovider-options:\n  csv:\n    auto-column-types: true")]
    [InlineData("input: csv:a\noutput: arrow:-\ntransformers:\n  - type: \"null\"\n    mappings: { email: ~ }")]
    [InlineData("input: sqlite:a_${{param://region}}\noutput: arrow:-\nparameters:\n  region: { type: enum, values: [EU, US], default: EU }", "US")]
    public void A_Brick_Whose_Owner_Or_Whose_Run_Says_Otherwise_Is_Left_As_It_Is(string branch, string? region = null)
    {
        var (yaml, held) = Arm(branch, region);

        Assert.Empty(held);
        Assert.Equal(Job(branch), yaml);
        Assert.Empty(Directory.EnumerateFiles(_dir));
    }
}
