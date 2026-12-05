using DtPipe.Cli.Node;
using DtPipe.Cli.Security;
using DtPipe.Cli.Studio;

namespace DtPipe.Cli.Commands;

/// <summary>
/// The coordinator a command line names with <c>--coordinator</c>, and the key <c>--key</c> gives as a reference, read once: the
/// one reading <c>dtpipe studio</c> and <c>dtpipe mcp</c> share, so neither host reads a key its own way.
/// </summary>
internal static class CoordinatorFlags
{
    /// <summary>
    /// The link to <paramref name="coordinator"/>, with the key <paramref name="keyReference"/> names when one is given, or the line
    /// that says why not, as it is written to stderr. Neither: nothing was named.
    /// </summary>
    public static async Task<(CoordinatorLink? Link, string? Error)> ReadAsync(
        string? coordinator, string? keyReference, ISecretsManager secrets, CancellationToken ct)
    {
        string? key = null;
        if (keyReference is not null)
        {
            if (coordinator is not { Length: > 0 })
                return (null, "[ERROR] --key signs in to a coordinator: name it with --coordinator.");
            string? refusal;
            (key, refusal) = await ReadKeyAsync(keyReference, secrets, ct);
            if (refusal is not null) return (null, $"[ERROR] {refusal}");
        }

        if (coordinator is not { Length: > 0 }) return (null, null);
        try
        {
            var uri = Uri.TryCreate(coordinator, UriKind.Absolute, out var parsed)
                ? parsed
                : throw new CoordinatorLinkException($"'{coordinator}' is no address.");
            return (new CoordinatorLink(uri, key: key), null);
        }
        catch (CoordinatorLinkException ex)
        {
            return (null, ex.Message);
        }
    }

    /// <summary>
    /// The key <paramref name="reference"/> names, read once (<c>${{NAME}}</c>, <c>keyring://alias</c> or <c>@file</c>), or why not. A
    /// value is refused as <c>--client-secret</c> refuses one: an argument is listed by any process of the host, and a shell keeps it.
    /// </summary>
    public static async Task<(string? Key, string? Refusal)> ReadKeyAsync(string reference, ISecretsManager secrets, CancellationToken ct) =>
        NodeBricks.IsSecretReference(reference)
            ? await NodeBricks.ReadSecretAsync(reference, "key", secrets, ct)
            : (null, NodeBricks.NotAReference("--key", "key", "DTPIPE_KEY"));
}
