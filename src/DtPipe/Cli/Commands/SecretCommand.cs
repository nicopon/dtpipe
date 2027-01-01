using System.CommandLine;
using DtPipe.Cli.Security;
using Spectre.Console;

namespace DtPipe.Cli.Commands;

public class SecretCommand : Command
{
    internal const string CommandName = "secret";
    internal const string CommandDescription = "Manage secure connection strings in OS Keyring";

    private readonly IAnsiConsole _console;
    private readonly Lazy<ISecretsManager> _secretsManager;

    public SecretCommand(IAnsiConsole console, Func<ISecretsManager> secretsManagerFactory)
        : base(CommandName, CommandDescription)
    {
        _console = console;
        _secretsManager = new Lazy<ISecretsManager>(secretsManagerFactory);
        Subcommands.Add(CreateSetCommand());
        Subcommands.Add(CreateGetCommand());
        Subcommands.Add(CreateListCommand());
        Subcommands.Add(CreateDeleteCommand());
        Subcommands.Add(CreateNukeCommand());
    }

    private Command CreateSetCommand()
    {
        var value = new Argument<string>("value") { Description = "Connection string or secret value" };
        var cmd = OfAlias("set", "Store a secret", "Name of the secret (e.g. prod-db)", (alias, parsed) =>
        {
            if (parsed.GetValue(value) is not { Length: > 0 } secret) return;
            _secretsManager.Value.SetSecret(alias, secret);
            _console.MarkupLine($"[green]Secret '{Markup.Escape(alias)}' stored successfully.[/]");
        });
        cmd.Arguments.Add(value);
        return cmd;
    }

    private Command CreateGetCommand() => OfAlias("get", "Retrieve a secret (for verification)", "Name of the secret", (alias, _) =>
    {
        if (_secretsManager.Value.GetSecret(alias) is { } secret)
            Console.Out.WriteLine(secret);
        else
            _console.MarkupLine($"[red]Secret '{Markup.Escape(alias)}' not found.[/]");
    });

    private Command CreateListCommand() => Of("list", "List all stored secret aliases", _ =>
    {
        var secrets = ReservedAliases.Visible(_secretsManager.Value.ListSecrets()).ToList();
        if (secrets.Count == 0)
        {
            _console.MarkupLine("[yellow]No secrets found in keyring.[/]");
            return;
        }

        var table = new Table();
        table.AddColumn("Alias");
        table.AddColumn("Preview (First 10 chars)");
        foreach (var (alias, secret) in secrets)
        {
            var preview = secret.Length > 10 ? secret[..10] + "..." : secret;
            table.AddRow(Markup.Escape(alias), $"[grey]{Markup.Escape(preview)}[/]");
        }
        _console.Write(table);
    });

    private Command CreateDeleteCommand() => OfAlias("delete", "Delete a specific secret", "Name of the secret", (alias, _) =>
    {
        _secretsManager.Value.DeleteSecret(alias);
        _console.MarkupLine($"[green]Secret '{Markup.Escape(alias)}' deleted (if it existed).[/]");
    });

    private Command CreateNukeCommand() => Of("nuke", "Delete ALL secrets (removes container)", _ =>
    {
        if (!_console.Confirm("Are you sure you want to delete ALL secrets?", false)) return;
        _secretsManager.Value.Nuke();
        _console.MarkupLine("[green]All secrets nuked.[/]");
    });

    // A subcommand that reports what its action throws, the keyring above all.
    private Command Of(string name, string description, Action<ParseResult> act)
    {
        var cmd = new Command(name, description);
        cmd.SetAction(parsed =>
        {
            try { act(parsed); }
            catch (Exception ex) { Report(ex); }
        });
        return cmd;
    }

    // A subcommand over one alias, refused when it is one of the studio's.
    private Command OfAlias(string name, string description, string aliasDescription, Action<string, ParseResult> act)
    {
        var argument = new Argument<string>("alias") { Description = aliasDescription };
        var cmd = Of(name, description, parsed =>
        {
            if (parsed.GetValue(argument) is not { Length: > 0 } alias) return;
            if (ReservedAliases.IsReserved(alias))
                _console.MarkupLine($"[red]Secret alias '{Markup.Escape(alias)}' is reserved for dtpipe studio.[/]");
            else
                act(alias, parsed);
        });
        cmd.Arguments.Add(argument);
        return cmd;
    }

    /// <summary>A keyring that cannot be reached or read is the person's environment, not a bug: its message alone says what to do.</summary>
    private void Report(Exception ex)
    {
        if (ex is KeyringUnavailableException or KeyringUnreadableException)
            _console.MarkupLine($"[red]{Markup.Escape(ex.Message)}[/]");
        else
            _console.WriteException(ex);
    }
}
