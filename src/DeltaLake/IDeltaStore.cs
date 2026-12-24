namespace DeltaLake;

/// <summary>A file of a store's listing.</summary>
public readonly record struct DeltaStoreFile(string Key, long Size, DateTimeOffset LastModified);

/// <summary>
/// The files of one Delta table. A key is a path relative to the table's root, its segments separated by <c>/</c>:
/// <c>_delta_log/00000000000000000000.json</c>, <c>region=north/part-0.parquet</c>.
/// </summary>
public interface IDeltaStore
{
    /// <summary>Where the table is, in a form fit for a message: it never carries a credential.</summary>
    string Location { get; }

    /// <summary>
    /// The files whose key starts with <paramref name="prefix"/>, at any depth, in ordinal order of key, from the key
    /// <paramref name="startFrom"/> on, that key included. Files only: a store whose listing also returns directories
    /// (Azure with a hierarchical namespace) leaves them out.
    /// </summary>
    IAsyncEnumerable<DeltaStoreFile> ListAsync(string prefix, string startFrom, CancellationToken ct);

    /// <summary>The whole content of a small file (a commit, <c>_last_checkpoint</c>), or null when it does not exist.</summary>
    Task<byte[]?> ReadAllBytesAsync(string key, CancellationToken ct);

    /// <summary>A file read where it lies, seekable: a checkpoint, a data file.</summary>
    DeltaStoreInput OpenRead(string key);

    /// <summary>The output of a data file, which publishes nothing before its <see cref="DeltaStoreOutput.CommitAsync"/>.</summary>
    DeltaStoreOutput OpenWrite(string key);

    /// <summary>
    /// Creates a file with <paramref name="content"/> only if none has its key, atomically: true when this call created
    /// it, false when a file was there, whose content is left as it was. A commit is created this way, so two writers
    /// that race for one version never both win it. Neither false nor a fault says the file is another writer's: a
    /// remote store can create it, lose the answer and ask again. A caller that has to know reads the file back.
    /// </summary>
    Task<bool> CreateIfAbsentAsync(string key, ReadOnlyMemory<byte> content, CancellationToken ct);

    /// <summary>Deletes a file; a file already gone is no fault.</summary>
    Task DeleteAsync(string key, CancellationToken ct);
}

/// <summary>A file of a store, opened where it lies.</summary>
public abstract class DeltaStoreInput
{
    /// <summary>The file, in a form fit for a message: it never carries a credential.</summary>
    public abstract string DisplayName { get; }

    /// <summary>The file's content, as a seekable stream.</summary>
    public abstract Task<Stream> OpenReadAsync(CancellationToken ct = default);
}

/// <summary>
/// A file of a store being written. Nothing is published before <see cref="CommitAsync"/>: a store that uploads
/// publishes there, never on a flush or a disposal of the stream.
/// </summary>
public abstract class DeltaStoreOutput
{
    /// <summary>The stream the file's content is written to; opened once.</summary>
    public abstract Stream Open();

    /// <summary>Publishes the file, after its stream is closed.</summary>
    public virtual ValueTask CommitAsync(CancellationToken ct = default) => ValueTask.CompletedTask;

    /// <summary>
    /// Ends an output that is not going to be committed, so that nothing written to its stream afterwards is sent
    /// anywhere. No effect after <see cref="CommitAsync"/>, nor on a local file, which keeps what it holds.
    /// </summary>
    public virtual ValueTask AbandonAsync() => ValueTask.CompletedTask;

    /// <summary>Deletes what the output created, when it is not going to be committed.</summary>
    public virtual void Discard() { }
}
