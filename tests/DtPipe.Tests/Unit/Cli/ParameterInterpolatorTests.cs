using DtPipe.Cli.Expressions;
using DtPipe.Jobs;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// <c>${{param://name}}</c> resolves against the declarations of its job: the value given for the run, else the default.
/// A name no declaration carries, a missing value and a value its type refuses each throw an error that names the parameter.
/// </summary>
public sealed class ParameterInterpolatorTests
{
    private static readonly IReadOnlyDictionary<string, ParameterDeclaration> Shop = new Dictionary<string, ParameterDeclaration>
    {
        ["region"] = new("region", ParameterValues.Enum, ["EU", "US"], "EU"),
        ["since"] = new("since", ParameterValues.Date, [], null),
    };

    private static async Task<string?> ResolveAsync(string expression, string? region = null, string? since = null)
    {
        var given = new Dictionary<string, string>();
        if (region is not null) given["region"] = region;
        if (since is not null) given["since"] = since;
        using var job = ParameterScope.Arm(Shop, new Dictionary<string, string>());
        using var values = ParameterOverride.Arm(given);
        return await new ParameterInterpolator().TryResolveAsync(expression, CancellationToken.None);
    }

    [Fact]
    public async Task A_Given_Value_Wins_And_The_Default_Answers_Otherwise()
    {
        Assert.Equal("US", await ResolveAsync("param://region", region: "US"));
        Assert.Equal("EU", await ResolveAsync("PARAM://region"));
    }

    [Fact]
    public async Task Another_Scheme_Is_Left_To_The_Next_Resolver()
    {
        Assert.Null(await ResolveAsync("cursor://|1"));
        Assert.Null(await ResolveAsync("region"));
    }

    [Fact]
    public async Task A_Value_Absent_Without_Default_Is_Refused_By_Name()
    {
        var fault = await Assert.ThrowsAsync<InvalidOperationException>(() => ResolveAsync("param://since"));
        Assert.Contains("'since'", fault.Message);
        Assert.Contains("missing", fault.Message);
        Assert.Contains("--params since=VALUE", fault.Message);
    }

    [Fact]
    public async Task A_Value_Outside_Its_Type_Is_Refused_By_Name()
    {
        var fault = await Assert.ThrowsAsync<InvalidOperationException>(() => ResolveAsync("param://region", region: "APAC"));
        Assert.Contains("'region'", fault.Message);
        Assert.Contains("none of EU, US", fault.Message);
    }

    [Fact]
    public async Task A_Name_The_Job_Does_Not_Declare_Is_Refused_By_Name()
    {
        var fault = await Assert.ThrowsAsync<InvalidOperationException>(() => ResolveAsync("param://country"));
        Assert.Contains("${{param://country}}", fault.Message);
        Assert.Contains("names no parameter the job declares", fault.Message);
    }

    [Fact]
    public async Task Outside_A_Job_File_No_Parameter_Resolves()
    {
        var fault = await Assert.ThrowsAsync<InvalidOperationException>(
            () => new ParameterInterpolator().TryResolveAsync("param://region", CancellationToken.None));
        Assert.Contains("--job", fault.Message);
    }
}
