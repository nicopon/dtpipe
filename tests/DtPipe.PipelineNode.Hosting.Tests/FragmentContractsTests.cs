using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using Microsoft.Extensions.Logging.Abstractions;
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

    private (string Yaml, IReadOnlyDictionary<string, string> Held) Arm(string branch, string? region) => FragmentContracts.Arm(
        Job(branch), Units, new Dictionary<string, ContractLaunch> { ["src"] = new(Contract, ContractRules.Same) },
        region is null ? null : new Dictionary<string, string> { ["region"] = region }, _dir);

    [Theory]
    [InlineData("input: sqlite:a\noutput: arrow:-", null)]
    [InlineData("input: sqlite:a_${{param://region}}\noutput: arrow:-\nparameters:\n  region: { type: enum, values: [EU, US], default: EU }", "EU")]
    public void A_Brick_That_Says_Nothing_Of_Its_Schema_Is_Held_To_The_Contract(string branch, string? region)
    {
        var (yaml, held) = Arm(branch, region);

        Assert.Equal(new Dictionary<string, string> { ["src"] = ContractRules.Same }, held);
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

    // The report says what held the source: the launch, whose mode a person can name, or the brick's own text, which it cannot.
    [Theory]
    [InlineData("src", ContractRules.Same)]
    [InlineData("other", null)]
    public void A_Refusal_Says_The_Rule_Of_The_Launch_That_Held_The_Source_And_None_For_A_Schema_Its_Owner_Declares(string refused, string? rule)
    {
        var (_, held) = Arm("input: csv:a\noutput: arrow:-", null);
        var path = FragmentContracts.RefusalPath(_dir);
        File.WriteAllText(path, $$"""{"branch":"{{refused}}","differences":[{"column":"vat","detail":"new, utf8"}]}""");

        var refusal = FragmentContracts.Read(path, held, NullLogger.Instance)!;

        Assert.Equal((refused, rule), (refusal.Brick, refusal.Rule));
        Assert.Equal(new SchemaDifference("vat", "new, utf8"), Assert.Single(refusal.Differences));
    }

    // Nothing was read of the source: the run goes held to a contract, the launch's or the owner's, or does not go.
    [Theory]
    [InlineData("input: csv:a\noutput: arrow:-", null)]
    [InlineData("input: csv:a\noutput: arrow:-\nschema-load: owner.json", null)]
    [InlineData("input: csv:a\noutput: arrow:-\nschema-load: owner.json\ntransformers:\n  - type: \"null\"\n    mappings: { email: ~ }", null)]
    [InlineData("input: csv:a\noutput: arrow:-\nprovider-options:\n  csv:\n    column-types: id:int64", "its text gives the types")]
    [InlineData("input: csv:a\noutput: arrow:-\ntransformers:\n  - type: \"null\"\n    mappings: { email: ~ }", "it carries steps")]
    [InlineData("input: sqlite:a_${{param://region}}\noutput: arrow:-\nparameters:\n  region: { type: enum, values: [EU, US], default: EU }", "'region'", "US")]
    public void A_Source_Nothing_Was_Observed_Of_Is_Held_To_A_Contract_Or_Refused(string branch, string? reason, string? region = null)
    {
        string? Refusal(bool unobserved) => FragmentContracts.Refusal(
            Job(branch), Units, new Dictionary<string, ContractLaunch> { ["src"] = new(Contract, ContractRules.Same, unobserved) },
            region is null ? null : new Dictionary<string, string> { ["region"] = region });

        Assert.Null(Refusal(unobserved: false));
        if (reason is null) Assert.Null(Refusal(unobserved: true));
        else Assert.Contains(reason, Refusal(unobserved: true));
    }
}
