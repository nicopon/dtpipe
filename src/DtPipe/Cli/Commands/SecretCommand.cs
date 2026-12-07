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
        var cmd = new Command("set", "Store a secret");
        var aliasArg = new Argument<string>("alias") { Description = "Name of the secret (e.g. prod-db)" };
        var valueArg = new Argument<string>("value") { Description = "Connection string or secret value" };

        cmd.Arguments.Add(aliasArg);
        cmd.Arguments.Add(valueArg);

        cmd.SetAction((parseResult) =>
        {
            var alias = parseResult.GetValue(aliasArg);
            var value = parseResult.GetValue(valueArg);
            if (string.IsNullOrEmpty(alias) || string.IsNullOrEmpty(value)) return;
            if (ReservedAliases.IsReserved(alias))
            {
                _console.MarkupLine($"[red]Secret alias '{Markup.Escape(alias)}' is reserved for dtpipe studio.[/]");
                return;
            }

            try
            {
                _secretsManager.Value.SetSecret(alias, value);
                _console.MarkupLine($"[green]Secret '{alias}' stored successfully.[/]");
            }
            catch (Exception ex)
            {
                Report(ex);
            }
        });

        return cmd;
    }

    private Command CreateGetCommand()
    {
        var cmd = new Command("get", "Retrieve a secret (for verification)");
        var aliasArg = new Argument<string>("alias") { Description = "Name of the secret" };
        cmd.Arguments.Add(aliasArg);

        cmd.SetAction((parseResult) =>
        {
            var alias = parseResult.GetValue(aliasArg);
            if (string.IsNullOrEmpty(alias)) return;
            if (ReservedAliases.IsReserved(alias))
            {
                _console.MarkupLine($"[red]Secret alias '{Markup.Escape(alias)}' is reserved for dtpipe studio.[/]");
                return;
            }

            try
            {
                var secret = _secretsManager.Value.GetSecret(alias);
                if (secret == null)
                    _console.MarkupLine($"[red]Secret '{alias}' not found.[/]");
                else
                    Console.Out.WriteLine(secret);
            }
            catch (Exception ex)
            {
                Report(ex);
            }
        });

        return cmd;
    }

    private Command CreateListCommand()
    {
        var cmd = new Command("list", "List all stored secret aliases");
        cmd.SetAction((parseResult) =>
        {
            try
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

                foreach (var kvp in secrets)
                {
                    var preview = kvp.Value.Length > 10 ? kvp.Value.Substring(0, 10) + "..." : kvp.Value;
                    table.AddRow(kvp.Key, $"[grey]{preview}[/]");
                }

                _console.Write(table);
            }
            catch (Exception ex)
            {
                Report(ex);
            }
        });
        return cmd;
    }

    private Command CreateDeleteCommand()
    {
        var cmd = new Command("delete", "Delete a specific secret");
        var aliasArg = new Argument<string>("alias") { Description = "Name of the secret" };
        cmd.Arguments.Add(aliasArg);

        cmd.SetAction((parseResult) =>
        {
            var alias = parseResult.GetValue(aliasArg);
            if (string.IsNullOrEmpty(alias)) return;
            if (ReservedAliases.IsReserved(alias))
            {
                _console.MarkupLine($"[red]Secret alias '{Markup.Escape(alias)}' is reserved for dtpipe studio.[/]");
                return;
            }

            try
            {
                _secretsManager.Value.DeleteSecret(alias);
                _console.MarkupLine($"[green]Secret '{alias}' deleted (if it existed).[/]");
            }
            catch (Exception ex)
            {
                Report(ex);
            }
        });
        return cmd;
    }

    private Command CreateNukeCommand()
    {
        var cmd = new Command("nuke", "Delete ALL secrets (removes container)");
        cmd.SetAction((parseResult) =>
        {
            if (!_console.Confirm("Are you sure you want to delete ALL secrets?", false)) return;
            try
            {
                _secretsManager.Value.Nuke();
                _console.MarkupLine("[green]All secrets nuked.[/]");
            }
            catch (Exception ex)
            {
                Report(ex);
            }
        });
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
