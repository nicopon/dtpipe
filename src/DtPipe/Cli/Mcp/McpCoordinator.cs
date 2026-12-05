using DtPipe.Cli.Security;
using DtPipe.Cli.Studio;
using DtPipe.Jobs;

namespace DtPipe.Cli.Mcp;

/// <summary>
/// The coordinator <c>dtpipe mcp</c> was started with: the link <c>--coordinator</c> and <c>--key</c> opened and signed in before the
/// server answered anything, held until it stops. The model reads through it and never opens one: with no link, or one no longer
/// signed in, every call that needs it is refused in <see cref="NoCoordinator"/>, which says the person restarts the server. The key
/// and the tokens stay in the link; nothing here answers with either.
/// </summary>
internal sealed class McpCoordinator : ICoordinatorReadHost, IDisposable
{
    /// <summary>
    /// The refusal of everything distributed while no coordinator is signed in: the coordinator's read tools say it, and
    /// <c>validate-yaml-job</c> and <c>dry-run</c> say it after the bricks a job references. It names no node, brick or provider.
    /// </summary>
    public const string NoCoordinator =
        "This server is signed in to no coordinator. A distributed job is read and written on a node of its coordinator, and this "
        + "server reaches one only when the person starts it with a link to it: ask them to restart it as "
        + "'dtpipe mcp --coordinator <address> --key <reference>', the key given as a reference (${{NAME}}, keyring://alias or "
        + "@file), never its value. You cannot connect it yourself.";

    private readonly object _gate = new();
    private DirectoryInfo? _samples;
    private bool _disposed;

    /// <summary>The link the server was started with; null without <c>--coordinator</c>.</summary>
    public CoordinatorLink? Link { get; private set; }

    /// <summary>
    /// Whether <c>dtpipe mcp</c> serves: only then do its tools bind a job's bricks themselves. A host that binds them before it
    /// calls a tool (the studio) never serves, and a job reaches the tools there as that host bound it.
    /// </summary>
    public bool Serving { get; private set; }

    /// <summary>Serves, holding <paramref name="link"/> (signed in by the command, closed by it) for the server's life.</summary>
    public void Serve(CoordinatorLink? link)
    {
        Link = link;
        Serving = true;
    }

    /// <summary>The link while someone is signed in to it, or null.</summary>
    public CoordinatorLink? SignedIn => Link is { } link && link.Status().State == CoordinatorLink.SignedIn ? link : null;

    /// <summary>
    /// <see cref="NoCoordinator"/> after the bricks <paramref name="yaml"/> references, each by the branch that holds it; the misuse
    /// of the scheme instead when the job references none, which no coordinator would bind either.
    /// </summary>
    public static string RefusalOf(string yaml)
    {
        var references = BrickRef.In(JobYaml.Parse(yaml)).Values.ToList();
        if (references.Count == 0)
        {
            StudioDesignContext.RefuseMisusedReferences(yaml);
            return NoCoordinator;
        }
        return "A branch references a brick: " + string.Join(", ", references.Select(r => $"'{r.Alias}' ({r.Key})")) + ". " + NoCoordinator;
    }

    public async Task<T> ReadAsync<T>(Func<CoordinatorLink, CancellationToken, Task<T>> read, CancellationToken ct)
    {
        var link = SignedIn ?? throw new StudioRefusal(409, NoCoordinator);
        try { return await read(link, ct); }
        catch (Exception ex) when (ex is CoordinatorLinkException or HttpRequestException) { throw new StudioRefusal(502, ex.Message); }
    }

    /// <summary>
    /// A library job that holds a credential as a value is withheld: nobody watches this server to agree to send it, so the model
    /// is told where it holds one, never the value.
    /// </summary>
    public Task<string?> WithheldAsync(string id, string yaml, CancellationToken ct)
    {
        var at = JobSecrets.Literals(yaml);
        return Task.FromResult(at.Count == 0
            ? null
            : $"The text of the library's '{id}' was not sent to you: it holds a credential as a value ({string.Join(", ", at)}), and nobody here can agree to send it. Ask the person what you need to know of it.");
    }

    /// <summary>
    /// A throwaway file for a brick's sample (<see cref="BrickSampling.RunBoundAsync"/>): the studio's own sample files, in a
    /// folder of this process's alone, made on the first sample and deleted when the server stops.
    /// </summary>
    public string SampleFile(byte[]? bytes)
    {
        StudioLocalFiles files;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _samples ??= Directory.CreateTempSubdirectory("dtpipe-mcp-");
            files = new StudioLocalFiles(new StudioFolder(_samples.FullName));
        }
        return files.SampleFile(bytes);
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            try { _samples?.Delete(recursive: true); }
            catch (IOException) { /* a file still open is the system's to reclaim */ }
            catch (UnauthorizedAccessException) { }
        }
    }
}
