using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>A brick's parameters as its node offers it: read by the one rule, and each with a default, since a brick is checked with its defaults.</summary>
public sealed class BrickParameterRulesTests
{
    private const string Source = "input: pg:Host=db\nprovider-options:\n  pg:\n    query: SELECT * FROM t WHERE region = '${{param://region}}'\n";

    private static string? Declared(string branch) => BrickRules.DeclaredRefusal("orders", JobYaml.ParseBranch(branch));

    [Fact]
    public void A_Brick_Is_Offered_With_A_Default_For_Each_Parameter_And_Refused_Without_One()
    {
        Assert.Null(Declared(Source + "parameters:\n  region: { type: enum, values: [EU, US], default: EU }\n"));

        var refusal = Declared(Source + "parameters:\n  region: { type: enum, values: [EU, US] }\n");
        Assert.Contains("'region'", refusal);
        Assert.Contains("default", refusal);
    }
}
