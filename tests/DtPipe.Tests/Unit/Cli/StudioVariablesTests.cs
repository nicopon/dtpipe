using Xunit;
using DtPipe.Cli.Coordinator;
using DtPipe.Cli.Security;
using DtPipe.Cli.Studio;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;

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

    private const string BrickJob = "customers:\n  input: brick:n1/customers-by-country\nload:\n  from: customers\n  output: brick:n2/customers-by-country\n";

    private static readonly ParameterDeclaration Country = new("country", "enum", ["BE", "FR"], "FR");

    private static BrickCatalogView Catalog(bool online = true, ParameterDeclaration? sink = null) => new([], [
        new CatalogBrick("n1/customers-by-country", "n1", "customers-by-country", StepKinds.Source, "Customers", "", "aaaaaaaaaaaa", online, [Country]),
        new CatalogBrick("n2/customers-by-country", "n2", "customers-by-country", StepKinds.Sink, "Customers", "", "bbbbbbbbbbbb", online, sink is null ? null : [sink])]);

    private static IReadOnlyList<SampledBrick> Placed => [new("customers", "n1/customers-by-country"), new("load", "n2/customers-by-country")];

    [Fact]
    public void A_brick_of_the_catalog_gives_its_parameter_a_line_judged_but_never_handed_to_a_job_that_has_no_declaration_for_it()
    {
        var variables = Variables();
        var declared = BrickSampling.DeclaredBy(Placed, Catalog());

        // No token of the text cites it: the brick declares it on its node, and the line says which brick.
        var line = Assert.Single(variables.Of("a.yaml", BrickJob, declared));
        Assert.Equal(("param", "param://country", true), (line.Kind, line.Expression, line.Ready));
        Assert.Equal(("enum", "FR"), (line.Parameter!.Type, line.Parameter.Default));
        Assert.Equal(["BE", "FR"], line.Parameter.Values);
        Assert.Equal(["n1/customers-by-country"], line.Parameter.Bricks);

        // A value is judged by its type and refuses by name; one that fits is not armed, since the job run here holds no declaration of it.
        Choose(("param://country", "CH"));
        Assert.False(variables.Of("a.yaml", BrickJob, declared).Single().Ready);
        Assert.Contains("'country'", Assert.Throws<StudioRefusal>(() => variables.LaunchParameters("a.yaml", BrickJob, declared)).Message);
        Choose(("param://country", "BE"));
        Assert.Empty(variables.LaunchParameters("a.yaml", BrickJob, declared));

        // It goes to the node that reads the brick, which judges it, and a level read under another value is not reused: the fingerprint holds it.
        Assert.Equal("BE", variables.BrickValues("a.yaml", declared[0])["country"]);
        Assert.Empty(variables.BrickValues(null, declared[0]));
        Assert.Contains("param://country=text:BE", variables.Fingerprint("a.yaml", BrickJob));

        // A brick that declares what a branch of the text declares alike adds no second line, and the value goes to the branch.
        var both = variables.Of("a.yaml", "a:\n  input: \"csv:a-${{param://country}}.csv\"\n  parameters:\n    country: { type: enum, values: [BE, FR], default: FR }\n", declared);
        Assert.Equal(["n1/customers-by-country"], Assert.Single(both).Parameter!.Bricks);
        Assert.Equal("BE", variables.LaunchParameters("a.yaml", "a:\n  input: \"csv:a-${{param://country}}.csv\"\n  parameters:\n    country: { type: enum, values: [BE, FR], default: FR }\n", declared)["country"]);
    }

    [Fact]
    public void Two_bricks_declaring_a_name_two_ways_refuse_the_job_naming_both()
    {
        var declared = BrickSampling.DeclaredBy(Placed, Catalog(sink: Country with { Default = "BE" }));

        var refusal = Assert.Throws<StudioRefusal>(() => Variables().Of(null, BrickJob, declared));
        Assert.Equal(422, refusal.Status);
        Assert.Contains("'n1/customers-by-country'", refusal.Message);
        Assert.Contains("'n2/customers-by-country'", refusal.Message);
        Assert.Throws<StudioRefusal>(() => Variables().LaunchParameters(null, BrickJob, declared));
    }

    [Fact]
    public void Without_a_catalog_or_for_a_brick_offline_or_unknown_no_parameter_is_invented()
    {
        Assert.Empty(BrickSampling.DeclaredBy(Placed, null));
        Assert.Empty(BrickSampling.DeclaredBy(Placed, Catalog(online: false)));
        Assert.Empty(BrickSampling.DeclaredBy([new("customers", "n9/other")], Catalog()));
        Assert.Empty(Variables().Of(null, BrickJob, BrickSampling.DeclaredBy(Placed, null)));
        Assert.Empty(Variables().LaunchParameters(null, BrickJob, []));
    }
}
