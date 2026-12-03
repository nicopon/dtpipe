using Xunit;
using DtPipe.Cli.Security;
using DtPipe.Cli.Studio;
using DtPipe.Jobs;

namespace DtPipe.Tests.Unit.Cli;

public sealed class StudioVariablesTests : IDisposable
{
    private const string Job = "a:\n  input: \"${{keyring://db}}\"\n";

    private readonly string _dir = Directory.CreateTempSubdirectory("studio-variables-").FullName;

    public void Dispose() { try { Directory.Delete(_dir, recursive: true); } catch (IOException) { } }

    private sealed class Counting : ISecretsManager
    {
        public readonly InMemorySecretsManager Inner = new();
        public int Lists;
        public void SetSecret(string alias, string value) => Inner.SetSecret(alias, value);
        public string? GetSecret(string alias) => Inner.GetSecret(alias);
        public void DeleteSecret(string alias) => Inner.DeleteSecret(alias);
        public Dictionary<string, string> ListSecrets() { Lists++; return Inner.ListSecrets(); }
        public void Nuke() => Inner.Nuke();
    }

    [Fact]
    public void The_keyring_is_opened_once_per_session_and_again_only_for_an_alias_the_list_lacks()
    {
        var secrets = new Counting();
        secrets.SetSecret("db", "x");
        var variables = new StudioVariables(new StudioLocalFiles(new StudioFolder(_dir)), secrets);

        Assert.True(variables.Of(null, Job).Single().Ready);
        Assert.True(variables.Of(null, Job).Single().Ready);
        _ = variables.Aliases();
        Assert.Equal(1, secrets.Lists);

        // An alias added meanwhile is found by one more read, kept for the next.
        secrets.SetSecret("other", "y");
        Assert.True(variables.Of(null, Job.Replace("db", "other")).Single().Ready);
        Assert.Equal(2, secrets.Lists);

        // One that does not exist costs one read per composition, never one per variable.
        Assert.False(variables.Of(null, Job.Replace("db", "missing")).Single().Ready);
        Assert.Equal(3, secrets.Lists);
    }

    private const string Pipeline = """
        a:
          input: "csv:a-${{param://since}}.csv"
          output: "csv:out-${{param://region}}.csv"
          parameters:
            region: { type: enum, values: [EU, US], default: EU }
            since: { type: date }
        """;

    private StudioVariables Variables() => new(new StudioLocalFiles(new StudioFolder(_dir)), new Counting());

    private void Choose(params (string Key, string Value)[] chosen) =>
        new StudioLocalFiles(new StudioFolder(_dir)).WriteLaunch("a.yaml", chosen.ToDictionary(c => c.Key, c => new StudioOverride(Value: c.Value)));

    [Fact]
    public void A_parameter_is_a_variable_of_its_own_kind_read_from_the_union_of_the_job()
    {
        var variables = Variables();

        var read = variables.Of("a.yaml", Pipeline).ToDictionary(v => v.Name);
        Assert.All(read.Values, v => Assert.Equal("param", v.Kind));
        Assert.Equal("param://region", read["region"].Expression);
        Assert.Equal(("enum", "EU"), (read["region"].Parameter!.Type, read["region"].Parameter!.Default));
        Assert.Equal(["EU", "US"], read["region"].Parameter!.Values);
        Assert.True(read["region"].Ready);
        // No default and no value: not ready; a text of the right type makes it so, one of the wrong type does not.
        Assert.False(read["since"].Ready);
        Choose(("param://since", "2024-06-01"));
        Assert.True(variables.Of("a.yaml", Pipeline).Single(v => v.Name == "since").Ready);
        Choose(("param://since", "soon"));
        Assert.False(variables.Of("a.yaml", Pipeline).Single(v => v.Name == "since").Ready);

        // A declaration the rule refuses, or two branches declaring a name two ways, refuses the job by name.
        var conflict = Assert.Throws<StudioRefusal>(() => variables.Of(null,
            Pipeline + "\nb:\n  input: csv:b.csv\n  output: \"csv:${{param://region}}.csv\"\n  parameters:\n    region: { type: enum, values: [EU], default: EU }\n"));
        Assert.Contains("'region'", conflict.Message);
        Assert.Throws<StudioRefusal>(() => variables.Of(null, "a:\n  input: \"csv:${{param://nope}}\"\n"));
    }

    [Fact]
    public void A_parameter_value_is_armed_apart_from_the_variables_and_refused_by_name_when_none_fits()
    {
        var variables = Variables();
        Choose(("param://region", "US"), ("param://since", "2024-06-01"), ("param://gone", "x"));

        // Only the texts chosen for declared parameters; never in the dictionary a resolver reads, which no type has judged.
        Assert.Equal(new Dictionary<string, string> { ["region"] = "US", ["since"] = "2024-06-01" }, variables.LaunchParameters("a.yaml", Pipeline));
        Assert.Empty(variables.LaunchEnvironment("a.yaml", Pipeline));

        // A parameter with neither a value nor a default refuses the action, naming it.
        Choose(("param://region", "US"));
        var missing = Assert.Throws<StudioRefusal>(() => variables.LaunchParameters("a.yaml", Pipeline));
        Assert.Equal(422, missing.Status);
        Assert.Contains("'since'", missing.Message);
        Assert.Contains("no default", missing.Message);
        Choose(("param://since", "2024-06-01"), ("param://region", "ASIA"));
        Assert.Contains("'region'", Assert.Throws<StudioRefusal>(() => variables.LaunchParameters("a.yaml", Pipeline)).Message);
    }
}
