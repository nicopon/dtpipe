using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace DeltaLake;

/// <summary>
/// A Delta table in a directory of the local file system.
/// </summary>
/// <remarks>
/// <para>
/// A file created only if absent is written whole under a temporary name beside its own, then given its name only if no
/// file has it: by a hard link on Unix (<c>link(2)</c>, which fails with <c>EEXIST</c> when the name is taken), by a move
/// on Windows, which is exclusive there. One caller only wins a race, and a reader never lists the name before its
/// content is complete. Never <see cref="File.Move(string, string, bool)"/> on Unix: it tests that the name is free,
/// then renames, and two callers both win.
/// </para>
/// <para>
/// On a file system that takes no hard link, the file is created under its name (<see cref="FileMode.CreateNew"/>),
/// still exclusive, then written in one call: a reader that comes within that call may read part of a commit. The
/// temporary name starts with a dot and never reads as a log file (<see cref="DeltaLogFile.Parse"/>); it is deleted
/// whatever happens.
/// </para>
/// </remarks>
/// <param name="root">The table's directory.</param>
/// <param name="hardLinks">False to create every file as on a file system that takes no hard link, for a test of that path.</param>
public sealed class LocalDeltaStore(string root, bool hardLinks = true) : IDeltaStore
{
    private static readonly EnumerationOptions AllFiles = new()
    {
        RecurseSubdirectories = true,
        // Object stores list every key; a name that starts with a dot is a file like any other.
        AttributesToSkip = 0,
    };

    private readonly string _root = Path.GetFullPath(root);

    public string Location => _root;

    public async IAsyncEnumerable<DeltaStoreFile> ListAsync(string prefix, string startFrom, [EnumeratorCancellation] CancellationToken ct)
    {
        var slash = prefix.LastIndexOf('/');
        var directory = slash < 0 ? _root : PathOf(prefix[..slash]);
        if (!Directory.Exists(directory)) yield break;

        var files = new List<DeltaStoreFile>();
        foreach (var path in Directory.EnumerateFiles(directory, "*", AllFiles))
        {
            ct.ThrowIfCancellationRequested();
            var key = Path.GetRelativePath(_root, path).Replace(Path.DirectorySeparatorChar, '/');
            if (!key.StartsWith(prefix, StringComparison.Ordinal) || string.CompareOrdinal(key, startFrom) < 0) continue;

            var info = new FileInfo(path);
            DateTimeOffset lastModified = info.LastWriteTimeUtc;
            files.Add(new DeltaStoreFile(key, info.Length, lastModified));
        }

        files.Sort((a, b) => string.CompareOrdinal(a.Key, b.Key));
        foreach (var file in files)
            yield return file;

        await Task.CompletedTask;
    }

    public async Task<byte[]?> ReadAllBytesAsync(string key, CancellationToken ct)
    {
        try
        {
            return await File.ReadAllBytesAsync(PathOf(key), ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            return null;
        }
    }

    public DeltaStoreInput OpenRead(string key) => new LocalInput(PathOf(key));

    public DeltaStoreOutput OpenWrite(string key) => new LocalOutput(PathOf(key));

    public Task<bool> CreateIfAbsentAsync(string key, ReadOnlyMemory<byte> content, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var path = PathOf(key);
        var directory = Path.GetDirectoryName(path)!;
        Directory.CreateDirectory(directory);

        if (!hardLinks && !OperatingSystem.IsWindows()) return Task.FromResult(CreateNew(path, content.Span));

        var temporary = Path.Combine(directory, $".{Path.GetFileName(path)}.{Guid.NewGuid():N}.tmp");
        try
        {
            using (var stream = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                stream.Write(content.Span);
                stream.Flush(flushToDisk: true);
            }

            if (OperatingSystem.IsWindows())
            {
                try
                {
                    File.Move(temporary, path, overwrite: false);
                    return Task.FromResult(true);
                }
                catch (IOException) when (File.Exists(path))
                {
                    return Task.FromResult(false);
                }
            }

            return Task.FromResult(HardLink.Create(temporary, path) switch
            {
                HardLink.Outcome.Created => true,
                HardLink.Outcome.NameTaken => false,
                _ => CreateNew(path, content.Span),
            });
        }
        finally
        {
            File.Delete(temporary);
        }
    }

    /// <summary>Creates the file under its name, then writes it; a write that fails deletes the file it created.</summary>
    private static bool CreateNew(string path, ReadOnlySpan<byte> content)
    {
        FileStream stream;
        try
        {
            stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None);
        }
        catch (IOException) when (File.Exists(path))
        {
            return false;
        }

        try
        {
            using (stream)
            {
                stream.Write(content);
                stream.Flush(flushToDisk: true);
            }
        }
        catch
        {
            File.Delete(path);
            throw;
        }
        return true;
    }

    public Task DeleteAsync(string key, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        try
        {
            File.Delete(PathOf(key));
        }
        catch (DirectoryNotFoundException)
        {
        }
        return Task.CompletedTask;
    }

    /// <exception cref="ArgumentException">The key leaves the table's directory.</exception>
    private string PathOf(string key)
    {
        if (key.Length == 0 || key.StartsWith('/') || key.Split('/').Any(segment => segment is ".." or "."))
            throw new ArgumentException($"'{key}' is not a key of the Delta table at '{_root}'.", nameof(key));
        return Path.Combine(_root, key.Replace('/', Path.DirectorySeparatorChar));
    }

    /// <summary>A file opened for reading under <see cref="FileShare.Read"/>, so a writer that holds it refuses the read.</summary>
    private sealed class LocalInput(string path) : DeltaStoreInput
    {
        public override string DisplayName => path;

        public override Task<Stream> OpenReadAsync(CancellationToken ct = default)
            => Task.FromResult<Stream>(new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read));
    }

    /// <summary>
    /// A file written in place under <see cref="FileShare.None"/>, its directory created first. Committing it publishes
    /// nothing more; <see cref="Discard"/> deletes the file it created.
    /// </summary>
    private sealed class LocalOutput(string path) : DeltaStoreOutput
    {
        private bool _created;

        public override Stream Open()
        {
            var directory = Path.GetDirectoryName(path);
            if (!string.IsNullOrEmpty(directory)) Directory.CreateDirectory(directory);
            var stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None);
            _created = true;
            return stream;
        }

        public override void Discard()
        {
            if (_created && File.Exists(path)) File.Delete(path);
        }
    }
}

/// <summary><c>link(2)</c>: a second name for a file, created only if no file has it.</summary>
internal static class HardLink
{
    internal enum Outcome
    {
        Created,
        NameTaken,

        /// <summary>The file system takes no hard link.</summary>
        Unsupported,
    }

    private const int EEXIST = 17;
    private const int EPERM = 1;

    [DllImport("libc", SetLastError = true)]
    private static extern int link([MarshalAs(UnmanagedType.LPUTF8Str)] string existing, [MarshalAs(UnmanagedType.LPUTF8Str)] string name);

    /// <exception cref="IOException">The link failed for another reason than the name taken or the file system.</exception>
    public static Outcome Create(string existing, string name)
    {
        if (link(existing, name) == 0) return Outcome.Created;

        var errno = Marshal.GetLastPInvokeError();
        if (errno == EEXIST) return Outcome.NameTaken;
        if (errno == EPERM || IsNotSupported(errno)) return Outcome.Unsupported;
        throw new IOException($"Could not create '{name}': {Marshal.GetPInvokeErrorMessage(errno)} (errno {errno}).");
    }

    /// <summary>ENOSYS, ENOTSUP and EOPNOTSUPP, whose numbers differ between Linux and the BSDs (macOS among them).</summary>
    private static bool IsNotSupported(int errno) => OperatingSystem.IsLinux()
        ? errno is 38 or 95
        : errno is 78 or 45 or 102;
}
