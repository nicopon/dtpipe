using System.Text.Json;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// Rebuilds a table's latest snapshot from its log: the newest complete checkpoint, then every commit after it.
/// </summary>
/// <remarks>
/// <para>
/// <c>_last_checkpoint</c> names where to start; the listing runs from that version on and may find a newer
/// checkpoint, which wins. The listing is never the source of the last checkpoint: listing the whole log costs as much
/// as the log is long, and <c>_last_checkpoint</c> may lag, never lead. Only when the checkpoint it names is missing or
/// incomplete is the whole log listed.
/// </para>
/// <para>
/// The commits after the checkpoint must follow one another to the last: a missing version stops the replay rather
/// than give a state no version had. Within a commit, whose actions the protocol does not order, every
/// <c>remove</c> applies before any <c>add</c>, and a <c>remove</c> takes a file out only when it names the deletion
/// vector of the file's <c>add</c>: the <c>remove</c> of a DELETE that gives a file a deletion vector names the
/// previous one, and must not take out the new <c>add</c> beside it.
/// </para>
/// <para>
/// The <c>remove</c>s are kept as tombstones apart from the files (<see cref="DeltaSnapshot.Tombstones"/>): a
/// checkpoint carries those the table's retention has not expired, and the files a reader sees are not their business.
/// </para>
/// <para>
/// A checkpoint of the V2 spec (a <c>v2Checkpoint</c> table) is read with the sidecar files it names: its own rows
/// hold every action but the files', which it may move into <c>_delta_log/_sidecars/</c>. Replayed without them, the
/// table would read as having no file.
/// </para>
/// </remarks>
internal static class DeltaLogReplay
{
    /// <summary>The table's latest snapshot, or null when the store holds no commit and no checkpoint.</summary>
    /// <exception cref="InvalidDataException">The log is incomplete or malformed.</exception>
    public static Task<DeltaSnapshot?> ReadLatestAsync(IDeltaStore store, CancellationToken ct)
        => ReadAsync(store, upTo: null, ct);

    /// <summary>
    /// The table as <paramref name="version"/> left it, though later versions exist: the files of the log past it are
    /// not read. A checkpoint is written for the version a run committed, which another writer may have passed.
    /// </summary>
    /// <exception cref="InvalidDataException">The log is incomplete or malformed.</exception>
    public static Task<DeltaSnapshot?> ReadAtAsync(IDeltaStore store, long version, CancellationToken ct)
        => ReadAsync(store, version, ct);

    private static async Task<DeltaSnapshot?> ReadAsync(IDeltaStore store, long? upTo, CancellationToken ct)
    {
        var hint = await store.ReadAllBytesAsync(DeltaLogFile.LastCheckpointKey, ct).ConfigureAwait(false) is { } bytes
            ? DeltaLogJson.ReadLastCheckpoint(bytes)
            : null;

        var log = await ListAsync(store, hint is null ? DeltaLogFile.Directory : DeltaLogFile.VersionPrefix(hint.Version), upTo, ct).ConfigureAwait(false);
        var checkpoint = NewestCheckpoint(log);
        if (hint is not null && checkpoint is null)
        {
            log = await ListAsync(store, DeltaLogFile.Directory, upTo, ct).ConfigureAwait(false);
            checkpoint = NewestCheckpoint(log);
        }

        var first = checkpoint is null ? 0 : checkpoint.Value.Version + 1;
        var commits = log
            .Where(f => f.Kind == DeltaLogFileKind.Commit && f.Version >= first)
            .ToDictionary(f => f.Version, f => f.Key);
        if (checkpoint is null && commits.Count == 0) return null;

        var last = commits.Count == 0 ? checkpoint!.Value.Version : commits.Keys.Max();
        for (var version = first; version <= last; version++)
        {
            if (!commits.ContainsKey(version))
                throw new InvalidDataException(checkpoint is null && version == 0
                    ? $"The Delta log at '{store.Location}' has no version 0 and no checkpoint to start from."
                    : $"The Delta log at '{store.Location}' has no commit for version {version}, though it has one for version {last}.");
        }

        var state = new ReplayState();
        if (checkpoint is { } start)
        {
            foreach (var key in start.Keys)
            {
                await foreach (var action in ReadCheckpointAsync(store, key, ct).ConfigureAwait(false))
                {
                    if (action.Sidecar is not { } sidecar)
                    {
                        state.ApplyCheckpointAction(action);
                        continue;
                    }

                    // A sidecar holds file actions only, which apply as a checkpoint's own.
                    var sidecarKey = SidecarKey(store, key, sidecar);
                    try
                    {
                        await foreach (var fileAction in DeltaCheckpoint.ReadAsync(store, sidecarKey, ct).ConfigureAwait(false))
                            state.ApplyCheckpointAction(fileAction);
                    }
                    catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
                    {
                        throw new InvalidDataException(
                            $"The Delta checkpoint '{key}' at '{store.Location}' names the sidecar file '{sidecarKey}', which is not there.", ex);
                    }
                }
            }
        }

        for (var version = first; version <= last; version++)
        {
            var key = commits[version];
            var content = await store.ReadAllBytesAsync(key, ct).ConfigureAwait(false)
                          ?? throw new InvalidDataException($"The Delta commit '{key}' at '{store.Location}' was listed, then not found.");
            state.ApplyCommit(DeltaLogJson.ReadActions(content, key));
        }

        var protocol = state.Protocol ?? throw new InvalidDataException($"The Delta log at '{store.Location}' holds no protocol action.");
        var metadata = state.Metadata ?? throw new InvalidDataException($"The Delta log at '{store.Location}' holds no metaData action.");
        return new DeltaSnapshot(
            store.Location, last, protocol, metadata, DeltaSchema.Parse(metadata.SchemaString),
            state.Files, state.Transactions, state.Domains, state.Tombstones);
    }

    private static async Task<List<DeltaLogFile>> ListAsync(IDeltaStore store, string startFrom, long? upTo, CancellationToken ct)
    {
        var files = new List<DeltaLogFile>();
        await foreach (var entry in store.ListAsync(DeltaLogFile.Directory, startFrom, ct).ConfigureAwait(false))
        {
            if (DeltaLogFile.Parse(entry.Key) is { } file && (upTo is null || file.Version <= upTo))
                files.Add(file);
        }
        return files;
    }

    /// <summary>
    /// The newest checkpoint the listing holds whole: a classic one, else a multi-part one with all its parts, else a
    /// UUID-named one. A multi-part checkpoint missing a part is passed over, as the protocol requires.
    /// </summary>
    private static (long Version, IReadOnlyList<string> Keys)? NewestCheckpoint(List<DeltaLogFile> log)
    {
        foreach (var version in log.Where(f => f.Kind != DeltaLogFileKind.Commit).GroupBy(f => f.Version).OrderByDescending(g => g.Key))
        {
            if (version.FirstOrDefault(f => f.Kind == DeltaLogFileKind.ClassicCheckpoint) is { } classic)
                return (version.Key, [classic.Key]);

            var whole = version
                .Where(f => f.Kind == DeltaLogFileKind.CheckpointPart)
                .GroupBy(f => f.Parts)
                .FirstOrDefault(parts => parts.Select(p => p.Part).Distinct().Count() == parts.Key);
            if (whole is not null)
                return (version.Key, whole.OrderBy(p => p.Part).Select(p => p.Key).ToList());

            if (version.Where(f => f.Kind == DeltaLogFileKind.UuidCheckpoint).MinBy(f => f.Key, StringComparer.Ordinal) is { } uuid)
                return (version.Key, [uuid.Key]);
        }
        return null;
    }

    /// <summary>The actions of a checkpoint: a UUID-named one may be a JSON file, any other is a Parquet one.</summary>
    private static async IAsyncEnumerable<DeltaAction> ReadCheckpointAsync(
        IDeltaStore store, string key, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        if (!key.EndsWith(".json", StringComparison.Ordinal))
        {
            await foreach (var action in DeltaCheckpoint.ReadAsync(store, key, ct).ConfigureAwait(false))
                yield return action;
            yield break;
        }

        var content = await store.ReadAllBytesAsync(key, ct).ConfigureAwait(false)
                      ?? throw new InvalidDataException($"The Delta checkpoint '{key}' at '{store.Location}' was listed, then not found.");
        foreach (var action in DeltaLogJson.ReadActions(content, key))
            yield return action;
    }

    /// <summary>
    /// The key of the sidecar file a checkpoint names. Sidecars live in <c>_delta_log/_sidecars/</c>, so the file's
    /// name is all a path says, whether it gives the name alone, as the protocol advises, or a whole URI.
    /// </summary>
    private static string SidecarKey(IDeltaStore store, string checkpoint, JsonElement sidecar)
    {
        var path = sidecar.ValueKind == JsonValueKind.Object && sidecar.TryGetProperty("path", out var value) && value.ValueKind == JsonValueKind.String
            ? value.GetString()
            : null;
        if (string.IsNullOrEmpty(path))
            throw new InvalidDataException($"The Delta checkpoint '{checkpoint}' at '{store.Location}' names a sidecar file with no path.");

        var name = Uri.UnescapeDataString(path);
        name = name[(name.LastIndexOf('/') + 1)..];
        if (name.Length == 0 || name is "." or "..")
            throw new InvalidDataException($"The Delta checkpoint '{checkpoint}' at '{store.Location}' names a sidecar file by a path with no file name: '{path}'.");
        return DeltaLogFile.SidecarDirectory + name;
    }

    private sealed class ReplayState
    {
        public DeltaProtocol? Protocol { get; private set; }
        public DeltaMetadata? Metadata { get; private set; }
        public Dictionary<string, DeltaAddFile> Files { get; } = new(StringComparer.Ordinal);
        public Dictionary<string, DeltaTransaction> Transactions { get; } = new(StringComparer.Ordinal);
        public Dictionary<string, DeltaDomainMetadata> Domains { get; } = new(StringComparer.Ordinal);
        public Dictionary<string, DeltaRemoveFile> Tombstones { get; } = new(StringComparer.Ordinal);

        /// <summary>
        /// A checkpoint is reconciled already: its <c>add</c>s are the files, its <c>remove</c>s tombstones of files
        /// that are gone. Its <c>checkpointMetadata</c> describes the checkpoint, not the table.
        /// </summary>
        public void ApplyCheckpointAction(DeltaAction action)
        {
            ApplyState(action);
            if (action.Add is { } add)
                Files[add.Path] = add;
            if (action.Remove is { } remove)
                Tombstones[FileKey(remove.Path, remove.DeletionVector)] = remove;
        }

        public void ApplyCommit(IReadOnlyList<DeltaAction> actions)
        {
            foreach (var action in actions)
            {
                ApplyState(action);
                if (action.Remove is not { } remove) continue;
                Tombstones[FileKey(remove.Path, remove.DeletionVector)] = remove;
                if (Files.TryGetValue(remove.Path, out var added)
                    && added.DeletionVector?.UniqueId == remove.DeletionVector?.UniqueId)
                    Files.Remove(remove.Path);
            }

            foreach (var action in actions)
            {
                if (action.Add is not { } add) continue;
                Files[add.Path] = add;
                Tombstones.Remove(FileKey(add.Path, add.DeletionVector));
            }
        }

        private static string FileKey(string path, DeltaDeletionVector? deletionVector)
            => deletionVector is null ? path : $"{path}\0{deletionVector.UniqueId}";

        private void ApplyState(DeltaAction action)
        {
            if (action.Protocol is { } protocol) Protocol = protocol;
            if (action.Metadata is { } metadata) Metadata = metadata;
            if (action.Transaction is { } transaction) Transactions[transaction.AppId] = transaction;
            if (action.DomainMetadata is { } domain)
            {
                if (domain.Removed) Domains.Remove(domain.Domain);
                else Domains[domain.Domain] = domain;
            }
        }
    }
}
