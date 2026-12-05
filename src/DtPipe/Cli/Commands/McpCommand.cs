using System;
using System.CommandLine;
using System.IO;
using System.Threading.Tasks;
using DtPipe.Cli.Coordinator;
using DtPipe.Cli.Mcp;
using DtPipe.Cli.Security;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using ModelContextProtocol;

namespace DtPipe.Cli.Commands;

/// <summary>
/// <c>dtpipe mcp [--coordinator url --key reference]</c>: the MCP server on STDIO. Stdout is the protocol's: everything this command
/// says goes to stderr. With a coordinator, the server signs in with the key before it answers anything, and holds the link
/// until it stops; the key is a reference, read once, and never leaves the link.
/// </summary>
public class McpCommand : Command
{
    internal const string CommandName = "mcp";
    internal const string CommandDescription = "Start the MCP STDIO server for AI assistants";

    private readonly Option<string?> _coordinatorOption = new("--coordinator")
    {
        Description = "A coordinator whose bricks and library the server reads, by its address; needs --key (default: none)",
    };

    private readonly Option<string?> _keyOption = new("--key")
    {
        Description = "Sign in to the coordinator with a key it made for you, as a reference: ${{NAME}}, keyring://alias or @file",
    };

    public McpCommand(IServiceProvider serviceProvider) : base(CommandName, CommandDescription)
    {
        Options.Add(_coordinatorOption);
        Options.Add(_keyOption);
        this.SetAction((parseResult, ct) => RunAsync(
            serviceProvider, parseResult.GetValue(_coordinatorOption), parseResult.GetValue(_keyOption), Console.Error, ct));
    }

    /// <summary>
    /// Signs in to the coordinator the command line names, then serves through it. A coordinator that does not answer, a key it
    /// refuses or one given as a value stops the start with a line on <paramref name="error"/> and exit 1: the person asked for
    /// the link, so the server never starts without it.
    /// </summary>
    internal static async Task<int> RunAsync(
        IServiceProvider serviceProvider, string? coordinator, string? keyReference, TextWriter error, CancellationToken ct)
    {
        CoordinatorLink? link = null;
        if (coordinator is not null || keyReference is not null)
        {
            try
            {
                string? refusal;
                (link, refusal) = await SignInAsync(coordinator, keyReference, serviceProvider.GetRequiredService<ISecretsManager>(), error, ct);
                if (refusal is not null)
                {
                    error.WriteLine(refusal);
                    return 1;
                }
            }
            catch (OperationCanceledException)
            {
                return 130;
            }
        }

        using var _ = link;
        if (link is not null) serviceProvider.GetRequiredService<McpCoordinator>().Serve(link);
        McpCoordinator.PurgeSamples();
        return await RunAsync(serviceProvider, ct);
    }

    /// <summary>
    /// The link <paramref name="coordinator"/> names, read through the studio's own reading of the two flags, signed in with its
    /// key and its catalog read, or the line that says why not. Neither: no coordinator was named. A sign-in needs a key: nobody
    /// watches a server its client starts to finish a sign-in in a browser.
    /// </summary>
    internal static async Task<(CoordinatorLink? Link, string? Refusal)> SignInAsync(
        string? coordinator, string? keyReference, ISecretsManager secrets, TextWriter error, CancellationToken ct)
    {
        if (coordinator is { Length: > 0 } && keyReference is null)
            return (null, "[ERROR] dtpipe mcp signs in to a coordinator with a key, never through a browser: give it with --key, as a reference (${{NAME}}, keyring://alias or @file).");
        var (link, refusal) = await CoordinatorFlags.ReadAsync(coordinator, keyReference, secrets, ct);
        if (link is null) return (null, refusal);
        try
        {
            var who = await link.SignInWithKeyAsync(ct);
            // Read once here, as the page reads it when it opens; a brick the catalog lacks later reads it again.
            await link.RefreshCatalogAsync(ct);
            error.WriteLine($"Signed in to {link.Origin.GetLeftPart(UriPartial.Authority)} as {who}.");
            return (link, null);
        }
        catch (Exception ex) when (ex is CoordinatorLinkException or HttpRequestException)
        {
            link.Dispose();
            return (null, $"[ERROR] dtpipe mcp could not sign in to {link.Origin.GetLeftPart(UriPartial.Authority)}: {ex.Message}");
        }
        catch
        {
            link.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Serves until cancelled. The server has no end of its own, so a cancellation is the user
    /// stopping it and exits 130 (F16): it never reads as a success.
    /// </summary>
    internal static async Task<int> RunAsync(IServiceProvider serviceProvider, CancellationToken ct)
    {
        // Set security context for MCP
        var securityContext = serviceProvider.GetService<DtPipe.Core.Security.IMcpSecurityContext>();
        if (securityContext != null)
        {
            securityContext.IsMcpSession = true;
        }

        // Resolve all hosted services and start them in registration order.
        // This avoids fragile string-based type resolution.
        var hostedServices = serviceProvider.GetServices<IHostedService>().ToList();
        Console.Error.WriteLine("[MCP] Server starting on STDIO...");

        try
        {
            foreach (var service in hostedServices)
            {
                await service.StartAsync(ct);
            }

            // Wait indefinitely until cancellation
            await Task.Delay(Timeout.InfiniteTimeSpan, ct);
            return 0;
        }
        catch (OperationCanceledException)
        {
            return 130;
        }
        finally
        {
            foreach (var service in hostedServices)
            {
                try { await service.StopAsync(default); }
                catch { /* Best effort cleanup */ }
            }
        }
    }
}
