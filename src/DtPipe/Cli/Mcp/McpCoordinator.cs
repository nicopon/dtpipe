using System.Diagnostics;
using DtPipe.Cli.Coordinator;
using DtPipe.Cli.Security;
using DtPipe.Jobs;

namespace DtPipe.Cli.Mcp;

/// <summary>
/// The coordinator <c>dtpipe mcp</c> was started with: the link <c>--coordinator</c> and <c>--key</c> opened and signed in before the
/// server answered anything, handed here by the command (<see cref="Serve"/>) and closed by it at the stop; none without them. The
/// model reads through it and never opens one: with no link, or one no longer signed in, every call that needs it is refused in
/// <see cref="NoCoordinator"/>, which says the person restarts the server. It is this host's <see cref="ICoordinatorReadHost"/> and
/// <see cref="IBrickJobHost"/>; the key and the tokens stay in the link, and nothing here answers with either.
/// </summary>
internal sealed class McpCoordinator(JobAnalysis analysis) : ICoordinatorReadHost, IBrickJobHost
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

    /// <summary>
    /// The prefix of a sample's folder in the temporary directory, before the id of the process that made it: a folder whose process
    /// is gone is a server's that stopped short, which <see cref="PurgeSamples"/> removes.
    /// </summary>
    internal const string SamplesPrefix = "dtpipe-mcp-";

    /// <summary>The link the server was started with; null without <c>--coordinator</c>.</summary>
    public CoordinatorLink? Link { get; private set; }

    /// <summary>Holds <paramref name="link"/>, signed in by the command, which closes it when the server stops.</summary>
    public void Serve(CoordinatorLink link) => Link = link;

    /// <summary>The link while someone is signed in to it, or null.</summary>
    public CoordinatorLink? SignedIn => Link is { } link && link.Status().State == CoordinatorLink.SignedIn ? link : null;

    /// <summary>
    /// <see cref="NoCoordinator"/> after the bricks <paramref name="yaml"/> references, each by the branch that holds it; the misuse
    /// of the scheme instead when the job references none, which no coordinator would bind either.
    /// </summary>
    public static string RefusalOf(string yaml) => ReferencesOf(yaml) + " " + NoCoordinator;

    /// <summary>
    /// The bricks <paramref name="yaml"/> references, each by the branch that holds it, as one sentence; a
    /// <see cref="CoordinatorRefusal"/> naming the misuse of the scheme when it references none.
    /// </summary>
    public static string ReferencesOf(string yaml)
    {
        var references = BrickRef.In(JobYaml.Parse(yaml)).Values.ToList();
        if (references.Count == 0)
        {
            BrickSampling.RefuseMisusedReferences(yaml);
            return "A branch uses the brick scheme.";
        }
        return "A branch references a brick: " + string.Join(", ", references.Select(r => $"'{r.Alias}' ({r.Key})")) + ".";
    }

    public async Task<T> ReadAsync<T>(Func<CoordinatorLink, CancellationToken, Task<T>> read, CancellationToken ct)
    {
        var link = SignedIn ?? throw new CoordinatorRefusal(RefusalKind.Conflict, NoCoordinator);
        try { return await read(link, ct); }
        catch (Exception ex) when (ex is CoordinatorLinkException or HttpRequestException) { throw new CoordinatorRefusal(RefusalKind.Unreachable, ex.Message); }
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

    async Task<string> IBrickJobHost.BindAsync(string yaml, CancellationToken ct) => (await BoundAsync(yaml, "validate", ct)).Sampling.Yaml;

    /// <summary>
    /// The sample of a job whose bricks this server binds, as a sample binds them (<see cref="BrickSampling.RunBoundAsync"/>): a
    /// source brick's rows read from its node, a sink brick's written to a throwaway file in a folder of this call's own, deleted
    /// with it once the sample ends; the brick's defaults, since nobody here chose a value.
    /// </summary>
    public async Task<string> SampleForModelAsync(string yaml, int rows, CancellationToken ct)
    {
        var (link, sampling) = await BoundAsync(yaml, "sample", ct);
        var directory = Directory.CreateTempSubdirectory($"{SamplesPrefix}{Environment.ProcessId}-").FullName;
        try
        {
            return await sampling.RunBoundAsync(link, rows, _ => null, bytes => BrickSampling.NewSampleFile(directory, bytes), rewrite: null,
                (bound, bindings) => DtPipeMcpTools.SampleForModel(analysis, bound, rows, bindings.Input, bindings.Output, ct), ct);
        }
        finally
        {
            Remove(directory);
        }
    }

    /// <summary>
    /// The job bound over the link signed in, judged as the studio judges a sample of it, with the catalog read again when it
    /// lacks a brick the job references: the server lives long, and a node announces bricks meanwhile.
    /// </summary>
    private async Task<(CoordinatorLink Link, BrickSampling Sampling)> BoundAsync(string yaml, string gesture, CancellationToken ct)
    {
        var link = SignedIn ?? throw new CoordinatorRefusal(RefusalKind.Conflict, RefusalOf(yaml));
        var bricks = BrickSampling.BricksOf(yaml);
        try { await link.CatalogHoldingAsync(bricks.Select(b => b.Key), ct); }
        catch (Exception ex) when (ex is CoordinatorLinkException or HttpRequestException) { throw new CoordinatorRefusal(RefusalKind.Unreachable, ex.Message); }
        return (link, BrickSampling.RunnableHere(yaml, bricks, gesture, link));
    }

    /// <summary>
    /// Removes the sample folders of a server that stopped short, a client that kills its server included: those whose process is
    /// gone. A folder of a live process, a link, or one this user may not remove is left as it is.
    /// </summary>
    public static void PurgeSamples(string? temporary = null)
    {
        IEnumerable<string> folders;
        try { folders = Directory.EnumerateDirectories(temporary ?? Path.GetTempPath(), SamplesPrefix + "*").ToList(); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { return; }
        foreach (var folder in folders)
        {
            var name = Path.GetFileName(folder)[SamplesPrefix.Length..];
            var dash = name.IndexOf('-');
            if (dash <= 0 || !int.TryParse(name[..dash], out var process) || IsRunning(process)) continue;
            try
            {
                if ((File.GetAttributes(folder) & FileAttributes.ReparsePoint) == 0) Remove(folder);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
        }
    }

    private static bool IsRunning(int process)
    {
        try
        {
            using var running = Process.GetProcessById(process);
            return !running.HasExited;
        }
        catch (Exception ex) when (ex is ArgumentException or InvalidOperationException) { return false; }
    }

    private static void Remove(string directory)
    {
        try { Directory.Delete(directory, recursive: true); }
        catch (IOException) { /* a file still open is the system's to reclaim */ }
        catch (UnauthorizedAccessException) { }
    }
}
