namespace DtPipe.Adapters.Delta;

/// <summary>A table at one version: what the replay of its log gives.</summary>
internal sealed class DeltaSnapshot(
    string location,
    long version,
    DeltaProtocol protocol,
    DeltaMetadata metadata,
    DeltaStructType schema,
    IReadOnlyDictionary<string, DeltaAddFile> files,
    IReadOnlyDictionary<string, DeltaTransaction> transactions,
    IReadOnlyDictionary<string, DeltaDomainMetadata> domains,
    IReadOnlyDictionary<string, DeltaRemoveFile>? tombstones = null)
{
    /// <summary>The store's <see cref="IDeltaStore.Location"/>.</summary>
    public string Location { get; } = location;

    public long Version { get; } = version;

    public DeltaProtocol Protocol { get; } = protocol;

    public DeltaMetadata Metadata { get; } = metadata;

    /// <summary><see cref="DeltaMetadata.SchemaString"/>, read.</summary>
    public DeltaStructType Schema { get; } = schema;

    /// <summary>The table's logical files, each the latest <c>add</c> of its path, by path as the log spells it.</summary>
    public IReadOnlyDictionary<string, DeltaAddFile> Files { get; } = files;

    /// <summary>The latest transaction of each application, by <see cref="DeltaTransaction.AppId"/>.</summary>
    public IReadOnlyDictionary<string, DeltaTransaction> Transactions { get; } = transactions;

    /// <summary>The table's domains, removed ones left out, by name.</summary>
    public IReadOnlyDictionary<string, DeltaDomainMetadata> Domains { get; } = domains;

    /// <summary>
    /// The <c>remove</c>s the replay met and no later <c>add</c> of the same file undid, each the latest of its file
    /// (path and deletion vector). A checkpoint keeps those still inside the retention. Nothing reads them as state:
    /// <see cref="Files"/> is what the table holds.
    /// </summary>
    public IReadOnlyDictionary<string, DeltaRemoveFile> Tombstones { get; } = tombstones ?? new Dictionary<string, DeltaRemoveFile>();

    public DeltaTableState State => new(Protocol, Metadata, Schema);

    /// <inheritdoc cref="DeltaFeatures.EnsureSupported"/>
    public void EnsureSupported(DeltaAccess access) => DeltaFeatures.EnsureSupported(State, access, Location);
}
