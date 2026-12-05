using System.CommandLine;
using System.Text.Json;
using DtPipe.Cli.Commands;
using DtPipe.Cli.Mcp;
using DtPipe.Cli.Security;
using DtPipe.Cli.Studio;
using DtPipe.Jobs.Coordinator;
using Microsoft.Extensions.DependencyInjection;
using Spectre.Console;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// <c>dtpipe mcp</c> and the coordinator the person starts it with, against a fake coordinator on loopback that exchanges a key:
/// what the model learns without one, a start that fails by name, and a key that reaches neither an answer, a line nor stdout.
/// </summary>
[Collection("console-serial")]
public sealed class McpCoordinatorTests : IAsyncLifetime
{
    private const string Key = "dtp_alice_0123456789abcdefghijklmnopqrstuvwxyzABCDEFG";
    private const string Job = "main:\n  input: \"generate:3\"\n  output: \"csv:out.csv\"\n";
    private const string BrickJob = "src:\n  input: brick:n1/orders\nout:\n  from: src\n  output: brick:n1/archive\n";

    private readonly string _dir = Directory.CreateTempSubdirectory("mcp-coordinator-").FullName;
    private readonly StudioFakes _fakes = new() { Key = Key, Auth = [PersonAuth.Idp, PersonAuth.Key] };
    private readonly List<ServiceProvider> _services = [];
    private string KeyFile => Path.Combine(_dir, "key");

    public async ValueTask InitializeAsync()
    {
        await _fakes.StartAsync();
        await File.WriteAllTextAsync(KeyFile, Key);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var services in _services) await services.DisposeAsync();
        await _fakes.DisposeAsync();
        Directory.Delete(_dir, recursive: true);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>The server's tools once the command serves, over <paramref name="link"/> or none.</summary>
    private DtPipeMcpTools Serving(CoordinatorLink? link)
    {
        var collection = new ServiceCollection();
        Program.ConfigureServices(collection, includeMcpServer: false);
        collection.AddSingleton<IAnsiConsole>(AnsiConsole.Create(new AnsiConsoleSettings
        {
            Out = new AnsiConsoleOutput(new StringWriter()), Ansi = AnsiSupport.No, Interactive = InteractionSupport.No,
        }));
        var services = collection.BuildServiceProvider();
        _services.Add(services);
        services.GetRequiredService<McpCoordinator>().Serve(link);
        return services.GetRequiredService<DtPipeMcpTools>();
    }

    /// <summary>Every distributed call of the server, in the order the tools are listed: the five reads, then the check and the sample.</summary>
    private static async Task<string[]> DistributedCallsAsync(DtPipeMcpTools mcp) =>
    [
        await mcp.ListBricks(Ct), await mcp.PreviewBrick(StudioFakes.SourceKey, Ct), await mcp.ListLibrary(Ct),
        await mcp.ReadLibraryJob("nightly", Ct), await mcp.CheckEdges(BrickJob, Ct),
        mcp.ValidateYamlJob(BrickJob), await mcp.DryRun(BrickJob, ct: Ct),
    ];

    private static async Task<(int Exit, string Error, string Output)> StartAsync(params string[] args)
    {
        var services = new ServiceCollection().AddSingleton<ISecretsManager>(new InMemorySecretsManager()).BuildServiceProvider();
        var (error, output) = (Console.Error, Console.Out);
        var (capturedError, capturedOutput) = (new StringWriter(), new StringWriter());
        Console.SetError(capturedError);
        Console.SetOut(capturedOutput);
        int exit;
        try { exit = await Program.ParseSubcommand(new RootCommand { new McpCommand(services) }, args).InvokeAsync(cancellationToken: Ct); }
        finally
        {
            Console.SetError(error);
            Console.SetOut(output);
        }
        return (exit, capturedError.ToString(), capturedOutput.ToString());
    }

    [Fact]
    public async Task Without_a_coordinator_every_distributed_call_refuses_and_says_the_person_restarts_the_server()
    {
        var answers = (await DistributedCallsAsync(Serving(null))).Select(a => JsonDocument.Parse(a).RootElement).ToList();

        Assert.Contains("--coordinator", McpCoordinator.NoCoordinator);
        Assert.Contains("--key", McpCoordinator.NoCoordinator);
        foreach (var read in answers.Take(5))
            Assert.Equal(McpCoordinator.NoCoordinator, read.GetProperty("error").GetString());
        foreach (var verdict in answers.Skip(5))
        {
            Assert.False(verdict.GetProperty("success").GetBoolean(), verdict.ToString());
            var reason = verdict.GetProperty("errors")[0].GetString()!;
            Assert.Contains($"'src' ({StudioFakes.SourceKey})", reason);
            Assert.EndsWith(McpCoordinator.NoCoordinator, reason);
        }
        Assert.Equal(0, _fakes.KeyExchanges);
    }

    [Fact]
    public async Task Signed_in_with_a_key_no_answer_no_line_and_no_output_holds_the_key_or_a_token()
    {
        _fakes.Library["nightly"] = (Job, "c1");
        var (output, error) = (Console.Out, new StringWriter());
        var captured = new StringWriter();
        Console.SetOut(captured);
        string[] answers;
        string? refused;
        try
        {
            var (link, refusal) = await McpCommand.SignInAsync(_fakes.CoordinatorUrl, "@" + KeyFile, new InMemorySecretsManager(), error, Ct);
            Assert.Null(refusal);
            using (link)
                answers = await DistributedCallsAsync(Serving(link));

            _fakes.RefuseKey = true;
            (_, refused) = await McpCommand.SignInAsync(_fakes.CoordinatorUrl, "@" + KeyFile, new InMemorySecretsManager(), error, Ct);
        }
        finally { Console.SetOut(output); }

        Assert.Contains("Signed in to", error.ToString());
        Assert.True(JsonDocument.Parse(answers[5]).RootElement.GetProperty("success").GetBoolean(), answers[5]);
        Assert.Contains("could not sign in", refused);
        Assert.NotNull(_fakes.ValidAccess);
        foreach (var text in answers.Append(error.ToString()).Append(refused!).Append(captured.ToString()))
        {
            Assert.DoesNotContain(Key[^20..], text);
            Assert.DoesNotContain("key-access-", text);
            Assert.DoesNotContain("Bearer", text, StringComparison.OrdinalIgnoreCase);
        }
        Assert.Empty(captured.ToString());
    }

    [Fact]
    public async Task A_key_given_as_a_value_stops_the_start_as_the_studio_refuses_it()
    {
        var (exit, error, output) = await StartAsync("mcp", "--coordinator", _fakes.CoordinatorUrl, "--key", Key);

        Assert.Equal(1, exit);
        Assert.Contains("never the key", error);
        Assert.DoesNotContain(Key[^20..], error);
        Assert.Empty(output);
        Assert.Equal(0, _fakes.KeyExchanges);
    }

    [Fact]
    public async Task A_coordinator_that_does_not_answer_stops_the_start_by_name()
    {
        var (exit, error, output) = await StartAsync("mcp", "--coordinator", "http://127.0.0.1:1", "--key", "@" + KeyFile);

        Assert.Equal(1, exit);
        Assert.Contains("could not sign in to http://127.0.0.1:1", error);
        Assert.Contains("does not answer", error);
        Assert.Empty(output);
    }
}
