using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace DtPipe.Sessions;

/// <summary>Session metadata, as persisted. Kept small: it is bookkeeping, not a cache index.</summary>
public sealed class SessionMetadata
{
    public int Version { get; set; } = 1;
    public string? CreatedAt { get; set; }
    public string? LastUsedAt { get; set; }
    public int TtlDays { get; set; } = SessionStore.DefaultTtlDays;
    /// <summary>Whether the one-time opt-in notice has been shown for this session.</summary>
    public bool NoticeShown { get; set; }
}

/// <summary>
/// The on-disk store for one session's artefacts, under the .dtpipe/ convention SchemaStore
/// already established — the same directory, extended, not a second one beside it.
///
/// Layout:
/// <code>
///   .dtpipe/.gitignore              "*" — written at creation
///   .dtpipe/sessions/&lt;name&gt;/session.json
///   .dtpipe/sessions/&lt;name&gt;/&lt;checkpoint-key&gt;/…
/// </code>
///
/// Nothing here is created by resolving a session. The store comes into being the first time
/// something is actually materialised, which is what keeps an ordinary run traceless.
/// </summary>
public sealed class SessionStore
{
    public const int DefaultTtlDays = 7;
    public const string TtlEnvironmentVariable = "DTPIPE_SESSION_TTL_DAYS";

    private static readonly JsonSerializerOptions SerializerOptions = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    public SessionIdentity Identity { get; }

    /// <summary>The .dtpipe/ root this session lives under.</summary>
    public string RootPath => Identity.RootPath;

    /// <summary>This session's own directory.</summary>
    public string SessionPath => Path.Combine(RootPath, "sessions", Identity.Name);

    public string MetadataPath => Path.Combine(SessionPath, "session.json");

    public SessionStore(SessionIdentity identity) => Identity = identity;

    public static SessionStore Resolve(string? explicitName = null, string? workingDirectory = null)
        => new(SessionResolver.Resolve(explicitName, workingDirectory));

    /// <summary>True once anything has been materialised for this session.</summary>
    public bool Exists => Directory.Exists(SessionPath);

    /// <summary>
    /// Creates the store if needed and stamps the session as used. Call this at the moment of
    /// materialisation, never before. A stamp that cannot be written leaves the session as it was:
    /// the file is bookkeeping, and the run that materialises goes on.
    /// </summary>
    public SessionMetadata EnsureCreated() => Update(meta =>
    {
        meta.LastUsedAt = DateTime.UtcNow.ToString("O");
        return true;
    }).Meta;

    /// <summary>
    /// Creates the store if needed, the metadata included, and stamps nothing when it exists already: what a
    /// writer of artefacts asks once the run has stamped the session.
    /// </summary>
    public void EnsureExists()
    {
        if (!File.Exists(MetadataPath)) EnsureCreated();
    }

    /// <summary>
    /// Reads the metadata, or a new session's, applies <paramref name="change"/> and writes the result when it says
    /// something changed, as one step per file in the process: the branches of a run reach one session at once, and
    /// two of them interleaving a read and a write lose a change, or meet the file held on Windows.
    /// <c>Written</c> is false when the write failed; the change is then in <c>Meta</c> alone.
    /// </summary>
    public (SessionMetadata Meta, bool Written) Update(Func<SessionMetadata, bool> change)
    {
        EnsureIgnored(RootPath);
        Directory.CreateDirectory(SessionPath);
        lock (GateOf(MetadataPath))
        {
            var meta = ReadMetadata() ?? new SessionMetadata
            {
                CreatedAt = DateTime.UtcNow.ToString("O"),
                TtlDays = ConfiguredTtlDays()
            };
            var written = !change(meta) || WriteMetadata(meta);
            return (meta, written);
        }
    }

    /// <summary>
    /// Writes <c>.dtpipe/.gitignore</c> containing <c>*</c> when the root is created, so the store
    /// ignores itself whatever the project's own .gitignore says: leaving that to each project's
    /// discipline is how a checkpoint ends up in a commit. Created only where none exists, so a
    /// person's own file stays, and a creator that finds one made meanwhile keeps it.
    /// </summary>
    public static void EnsureIgnored(string rootPath)
    {
        Directory.CreateDirectory(rootPath);
        var gitignore = Path.Combine(rootPath, ".gitignore");
        if (File.Exists(gitignore)) return;
        try
        {
            using var file = new FileStream(gitignore, FileMode.CreateNew, FileAccess.Write, FileShare.None);
            file.Write("*\n"u8);
        }
        catch (IOException) when (File.Exists(gitignore))
        {
        }
    }

    /// <summary>
    /// The metadata, or <c>null</c> for a session that has none or whose file cannot be read: a corrupt file must
    /// not fail a run, and the session is then treated as new and rewritten. There is nothing here that cannot be
    /// regenerated. A file held by another writer is read again a few times first, so a session is not taken for
    /// new because another process was writing it.
    /// </summary>
    public SessionMetadata? ReadMetadata()
    {
        if (!File.Exists(MetadataPath)) return null;
        try
        {
            var text = Retrying(() => File.ReadAllText(MetadataPath));
            return JsonSerializer.Deserialize<SessionMetadata>(text, SerializerOptions);
        }
        catch
        {
            return null;
        }
    }

    /// <summary>
    /// Writes the metadata whole, through a file of its own renamed over the old one, so a reader in another process
    /// reads the old text or the new one and never a part. Returns false when it could not, the file being held past
    /// a few attempts or the directory refusing it: a stamp is bookkeeping, and no caller fails a run on it.
    /// </summary>
    public bool WriteMetadata(SessionMetadata meta)
    {
        string? staged = null;
        try
        {
            Directory.CreateDirectory(SessionPath);
            staged = Path.Combine(SessionPath, $".session.{Guid.NewGuid():N}.tmp");
            File.WriteAllText(staged, JsonSerializer.Serialize(meta, SerializerOptions));
            Retrying(() => { File.Move(staged, MetadataPath, overwrite: true); return true; });
            staged = null;
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return false;
        }
        finally
        {
            if (staged is not null) try { File.Delete(staged); } catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
        }
    }

    // One gate per metadata file in the process, by its full path: two stores of one session share it.
    private static readonly ConcurrentDictionary<string, object> Gates = new(StringComparer.Ordinal);

    private static object GateOf(string path) => Gates.GetOrAdd(Path.GetFullPath(path), _ => new object());

    // Another process may hold the file for the moment of its own read or write: Windows then refuses to share it, and to
    // replace it says access is denied. A few short attempts outlast that, and what is left is the caller's failure to handle.
    private static T Retrying<T>(Func<T> action)
    {
        for (var attempt = 1; ; attempt++)
        {
            try { return action(); }
            catch (Exception ex) when (attempt < 10 && ex is UnauthorizedAccessException
                or IOException and not FileNotFoundException and not DirectoryNotFoundException)
            {
                Thread.Sleep(15 * attempt);
            }
        }
    }

    /// <summary>Where one checkpoint's artefacts live, addressed by content.</summary>
    public string CheckpointPath(string checkpointKey) => Path.Combine(SessionPath, checkpointKey);

    internal static int ConfiguredTtlDays()
    {
        var raw = Environment.GetEnvironmentVariable(TtlEnvironmentVariable);
        return int.TryParse(raw, out var days) && days > 0 ? days : DefaultTtlDays;
    }

    /// <summary>Every session directory under a given .dtpipe/ root.</summary>
    public static IEnumerable<string> EnumerateSessionPaths(string rootPath)
    {
        var sessions = Path.Combine(rootPath, "sessions");
        return Directory.Exists(sessions)
            ? Directory.EnumerateDirectories(sessions)
            : Enumerable.Empty<string>();
    }
}
