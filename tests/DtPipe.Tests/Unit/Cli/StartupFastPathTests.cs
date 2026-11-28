using DtPipe.Cli;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Server;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

public sealed class StartupFastPathTests
{
    [Fact]
    public void SubcommandSummaries_Match_JobService_Subcommands_Exactly()
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services, includeMcpServer: false);
        var sp = services.BuildServiceProvider();
        var jobService = sp.GetRequiredService<JobService>();

        var actual = jobService.Subcommands
            .Select(c => (c.Name, c.Description ?? ""))
            .ToList();

        Assert.Equal(JobService.SubcommandSummaries, actual);
        foreach (var (name, _) in actual)
        {
            Assert.True(JobService.IsSubcommandName(name));
            Assert.True(JobService.IsSubcommandName(name.ToUpperInvariant()));
        }
        Assert.False(JobService.IsSubcommandName("--version"));
        Assert.False(JobService.IsSubcommandName("-i"));
    }

    [Fact]
    public void ConfigureServices_Registers_McpTools_Only_When_Asked()
    {
        var withoutMcp = new ServiceCollection();
        Program.ConfigureServices(withoutMcp, includeMcpServer: false);
        Assert.DoesNotContain(withoutMcp, d => d.ServiceType == typeof(McpServerTool));

        var withMcp = new ServiceCollection();
        Program.ConfigureServices(withMcp, includeMcpServer: true);
        Assert.Contains(withMcp, d => d.ServiceType == typeof(McpServerTool));
    }
}
