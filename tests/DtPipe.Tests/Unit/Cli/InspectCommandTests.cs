using System.IO;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using DtPipe.Cli;
using Microsoft.Extensions.DependencyInjection;
using Spectre.Console;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

[Collection("console-serial")]
public class InspectCommandTests
{
    [Fact]
    public async Task The_Header_Shows_The_Source_Without_Its_Password()
    {
        var output = await InspectAsync("-i", "duck:Data Source=:memory:;Password=not-a-real-secret", "-q", "select 1 as a");

        Assert.DoesNotContain("not-a-real-secret", output);
        Assert.Contains("Schema for duck:Data Source=:memory:;Password=***", output);
    }

    [Fact]
    public async Task A_Column_Whose_Type_Is_An_Array_Is_Shown()
    {
        var output = await InspectAsync("-i", "duck::memory:", "-q", "select 'ab'::blob as bin");

        Assert.Contains("Byte[]", output);
    }

    private static async Task<string> InspectAsync(params string[] args)
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services);

        var text = new StringWriter();
        var console = AnsiConsole.Create(new AnsiConsoleSettings
        {
            Out = new AnsiConsoleOutput(text),
            Ansi = AnsiSupport.No,
            ColorSystem = ColorSystemSupport.NoColors,
            Interactive = InteractionSupport.No,
        });
        console.Profile.Width = 200;
        services.AddSingleton<IAnsiConsole>(console);   // last registration wins

        var jobService = services.BuildServiceProvider().GetRequiredService<JobService>();
        Assert.Equal(0, await jobService.BuildSubcommand("inspect").Parse(["inspect", .. args]).InvokeAsync());

        // A CI environment (GITHUB_ACTIONS) makes the command write styling sequences into the header whatever the test's console asks for.
        return Regex.Replace(text.ToString(), "\u001b\\[[0-9;]*m", "");
    }
}
