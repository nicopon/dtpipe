using EngineeredWood.Iceberg;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// The catalog a run makes its one commit through. It holds the two rules of that commit: the files of a run carry the ids
/// of the columns the run read, so the table must still have them, and the rows a run removes, matches or leaves out are
/// those it read, so no other writer may have committed since.
/// </summary>
/// <param name="catalog">The catalog that holds the table.</param>
/// <param name="read">The table as the run read it.</param>
/// <param name="working">The metadata the change starts from: that of <paramref name="read"/>, or one derived from it.</param>
/// <param name="pinned">
/// True for a change made of the rows the run read: every load answers the version read, and the commit is made against it.
/// False for one that only adds rows, which may land on a later version of the table.
/// </param>
internal sealed class IcebergRunCatalog(ICatalog catalog, Table read, TableMetadata working, bool pinned) : ICatalog
{
    /// <summary>For a pinned change: commits once and never tries again, since a second try would be made on another version.</summary>
    public static CommitRetryOptions NoRetry { get; } = CommitRetryOptions.Default with { NumRetries = 0 };

    /// <summary>
    /// Whether a snapshot may name the files of the change once its commit failed: a commit request went out, and its answer
    /// did not say that nothing was written (<see cref="ICleanableFailure"/>). A failure before the request, or between two
    /// tries, leaves nothing.
    /// </summary>
    public bool MayHaveCommitted { get; private set; }

    /// <exception cref="IcebergTableChangedException">The table is no longer the one the run's files were written for.</exception>
    public async Task<Table> LoadTableAsync(TableIdentifier identifier, CancellationToken ct = default)
    {
        if (pinned) return new Table(read.Identifier, working, read.MetadataLocation, read.Resolver);

        var table = await catalog.LoadTableAsync(identifier, ct).ConfigureAwait(false);
        if (table.Metadata.TableUuid != read.Metadata.TableUuid)
            throw new IcebergTableChangedException("dropped the table and created another of that name");
        if (table.Metadata.CurrentSchemaId != read.Metadata.CurrentSchemaId)
            throw new IcebergTableChangedException("changed the table's columns");
        return table;
    }

    public Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
        => CommitTableAsync(baseTable, newMetadata, [], ct);

    // The columns are asserted to the server too: another writer may change them between the load and the commit, and a
    // commit that only adds a snapshot asserts nothing about them by itself.
    // Not cancellable once begun: the commit is made or it is not, and a run cancelled halfway could not say which.
    public async Task<Table> CommitTableAsync(
        Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default)
    {
        MayHaveCommitted = true;
        try
        {
            return await catalog.CommitTableAsync(pinned ? read : baseTable, newMetadata,
                [.. requirements, new TableRequirement.AssertCurrentSchemaId(read.Metadata.CurrentSchemaId)], CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is ICleanableFailure)
        {
            MayHaveCommitted = false;
            throw;
        }
    }

    public Task<bool> TableExistsAsync(TableIdentifier identifier, CancellationToken ct = default) => Task.FromResult(true);

    public Task<IReadOnlyList<Namespace>> ListNamespacesAsync(Namespace? parent = null, CancellationToken ct = default) => throw OneTable();
    public Task CreateNamespaceAsync(Namespace ns, IReadOnlyDictionary<string, string>? properties = null, CancellationToken ct = default) => throw OneTable();
    public Task<IReadOnlyDictionary<string, string>> GetNamespacePropertiesAsync(Namespace ns, CancellationToken ct = default) => throw OneTable();
    public Task UpdateNamespacePropertiesAsync(
        Namespace ns, IReadOnlyList<string>? removals = null, IReadOnlyDictionary<string, string>? updates = null, CancellationToken ct = default) => throw OneTable();
    public Task DropNamespaceAsync(Namespace ns, CancellationToken ct = default) => throw OneTable();
    public Task<bool> NamespaceExistsAsync(Namespace ns, CancellationToken ct = default) => throw OneTable();
    public Task<IReadOnlyList<TableIdentifier>> ListTablesAsync(Namespace ns, CancellationToken ct = default) => throw OneTable();
    public Task<Table> CreateTableAsync(
        TableIdentifier identifier, Schema schema, PartitionSpec? spec = null, SortOrder? sortOrder = null, string? location = null,
        IReadOnlyDictionary<string, string>? properties = null, CancellationToken ct = default) => throw OneTable();
    public Task RenameTableAsync(TableIdentifier from, TableIdentifier to, CancellationToken ct = default) => throw OneTable();
    public Task DropTableAsync(TableIdentifier identifier, bool purge = false, CancellationToken ct = default) => throw OneTable();

    private static NotSupportedException OneTable() => new("This catalog serves the commit of one table.");
}

/// <summary>
/// The table is no longer the one a run's files were written for, so none of them may enter it: their columns carry ids the
/// table no longer has, and every row would read as nulls. Nothing was committed.
/// </summary>
/// <param name="what">What another writer did, to follow "another writer".</param>
internal sealed class IcebergTableChangedException(string what) : Exception($"Another writer {what}."), ICleanableFailure
{
    public string What { get; } = what;
}
