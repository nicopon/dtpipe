using System.IO;
using System.Threading.Tasks;
using DtPipe.Cli.Commands;
using DtPipe.Cli.Security;
using Spectre.Console;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

public class SecretCommandTests
{
    private readonly InMemorySecretsManager _secrets = new();

    [Theory]
    [InlineData("list")]
    [InlineData("set", "db[1]", "x")]
    [InlineData("delete", "db[1]")]
    [InlineData("get", "gone[1]")]
    public async Task An_Alias_And_A_Value_With_Brackets_Are_Shown_As_They_Are(params string[] args)
    {
        _secrets.SetSecret("db[1]", "[red]a");

        var output = await RunAsync(args);

        Assert.Contains(args[0] == "get" ? "'gone[1]' not found" : "db[1]", output);
        Assert.DoesNotContain("Exception", output);
    }

    [Fact]
    public async Task The_List_Names_The_Aliases_And_Shows_No_Part_Of_A_Secret()
    {
        _secrets.SetSecret("pg-pass", "hunter2");
        _secrets.SetSecret("prod-db", "pg:Host=prod;Password=hunter2");

        var output = await RunAsync(["list"]);

        Assert.Contains("pg-pass", output);
        Assert.Contains("prod-db", output);
        Assert.DoesNotContain("hunter2", output);
        Assert.DoesNotContain("pg:Host", output);
    }

    [Theory]
    [InlineData("set", "studio.key", "x")]
    [InlineData("get", "studio.key")]
    [InlineData("delete", "studio.key")]
    public async Task An_Alias_Of_The_Studio_Is_Refused(params string[] args)
    {
        _secrets.SetSecret("studio.key", "kept");

        Assert.Contains("is reserved for dtpipe studio", await RunAsync(args));
        Assert.Equal("kept", _secrets.GetSecret("studio.key"));
    }

    private async Task<string> RunAsync(string[] args)
    {
        var text = new StringWriter();
        var console = AnsiConsole.Create(new AnsiConsoleSettings
        {
            Out = new AnsiConsoleOutput(text), Ansi = AnsiSupport.No, ColorSystem = ColorSystemSupport.NoColors, Interactive = InteractionSupport.No,
        });
        console.Profile.Width = 200;
        await new SecretCommand(console, () => _secrets).Parse(args).InvokeAsync();
        return text.ToString();
    }
}
