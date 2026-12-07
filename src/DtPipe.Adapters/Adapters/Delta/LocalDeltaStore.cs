using System.Runtime.CompilerServices;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// A Delta table in a directory of the local file system.
/// </summary>
/// <remarks>
/// A file is created only if absent through <see cref="FileMode.CreateNew"/>, which never replaces a file that is
/// there and lets one caller only win a race. Its content is written in one call once it exists, which confines to that
/// call the moment a concurrent reader can list it incomplete; the replay refuses an empty file and a line cut short.
/// A failed write deletes the file it created, so no partial commit stays.
/// </remarks>
internal sealed class LocalDeltaStore(string root) : IDeltaStore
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

    public ReaderInput OpenRead(string key) => ReaderInput.ForLocalFile(PathOf(key));

    public WriterOutput OpenWrite(string key) => WriterOutput.ForLocalFile(PathOf(key), createDirectory: true);

    public Task<bool> CreateIfAbsentAsync(string key, ReadOnlyMemory<byte> content, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var path = PathOf(key);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);

        FileStream stream;
        try
        {
            stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None);
        }
        catch (IOException) when (File.Exists(path))
        {
            return Task.FromResult(false);
        }

        try
        {
            using (stream)
            {
                stream.Write(content.Span);
                stream.Flush(flushToDisk: true);
            }
        }
        catch
        {
            File.Delete(path);
            throw;
        }
        return Task.FromResult(true);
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
}
