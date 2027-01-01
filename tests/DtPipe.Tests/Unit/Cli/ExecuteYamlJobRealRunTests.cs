using System;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using DtPipe.Cli.Mcp;
using DtPipe.Cli.Security;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// execute-yaml-job with <c>apply=true</c> and an approving gate: the run goes through the engine, so
/// what a failed branch answers has to reach the model that asked for it.
/// </summary>
[Collection("console-serial")]
public class ExecuteYamlJobRealRunTests
{
    private static DtPipeMcpTools BuildTools()
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services);
        services.AddSingleton<IApprovalGate>(new DefaultApprovalGate(_ => true));   // last registration wins
        return services.BuildServiceProvider().GetRequiredService<DtPipeMcpTools>();
    }

    [Fact]
    public async Task A_Branch_That_Fails_Without_Throwing_Is_Named_With_Its_Reason()
    {
        var tools = BuildTools();
        var missing = Path.Combine(Path.GetTempPath(), $"dtpipe-absent-{Guid.NewGuid():N}.csv");
        var yaml = $"load:\n  input: \"csv:{missing}\"\n  output: \"null:\"\n";

        var json = await tools.ExecuteYamlJob(yaml, apply: true);

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        Assert.False(root.GetProperty("success").GetBoolean());
        Assert.True(root.GetProperty("applied").GetBoolean());
        var error = root.GetProperty("error").GetString();
        Assert.StartsWith("Branch 'load': ", error);
        Assert.Contains("dtpipe-absent", error);
    }

    /// <summary>A step that hides a column its source renamed stops the job, rows or none.</summary>
    [Theory]
    [InlineData("mask")]
    [InlineData("null")]
    public async Task A_Step_That_Hides_A_Column_The_Source_Lacks_Stops_The_Job_On_No_Row(string type)
    {
        var source = Path.Combine(Path.GetTempPath(), $"dtpipe-header-only-{Guid.NewGuid():N}.csv");
        await File.WriteAllTextAsync(source, "id,mail\n", TestContext.Current.CancellationToken);
        try
        {
            var yaml = $"main:\n  input: \"csv:{source}\"\n  output: \"null:\"\n  transformers:\n    - type: {type}\n      mappings: {{ email: \"\" }}\n";

            using var doc = JsonDocument.Parse(await BuildTools().ExecuteYamlJob(yaml, apply: true));

            Assert.False(doc.RootElement.GetProperty("success").GetBoolean());
            Assert.Contains("'email'", doc.RootElement.GetProperty("error").GetString());
        }
        finally { File.Delete(source); }
    }

    [Fact]
    public async Task A_Branch_That_Fails_Before_Its_Run_Is_Named_With_Its_Reason()
    {
        var tools = BuildTools();

        var json = await tools.DryRun("main:\n  input: \"nope:x\"\n  output: \"null:\"\n", ct: TestContext.Current.CancellationToken);

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        Assert.False(root.GetProperty("success").GetBoolean());
        var error = root.GetProperty("error").GetString();
        Assert.StartsWith("Branch 'main': ", error);
        Assert.Contains("No reader factory resolved for input 'nope:x'", error);
    }
}
