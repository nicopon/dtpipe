using EngineeredWood.Iceberg;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// A catalog that holds one table still at the version a run read, for the one commit the run makes. Every load answers
/// that version, and the commit is made against it, so the catalog refuses it when another writer has committed since:
/// the rows a run removes, matches or leaves out are those it read.
/// </summary>
/// <param name="catalog">The catalog that holds the table.</param>
/// <param name="read">The table as the run read it.</param>
/// <param name="working">The metadata the change starts from: that of <paramref name="read"/>, or one derived from it.</param>
internal sealed class IcebergPinnedCatalog(ICatalog catalog, Table read, TableMetadata working) : ICatalog
{
    /// <summary>Commits once and never tries again: a second try would be made on another version.</summary>
    public static CommitRetryOptions NoRetry { get; } = CommitRetryOptions.Default with { NumRetries = 0 };

    public Task<Table> LoadTableAsync(TableIdentifier identifier, CancellationToken ct = default)
        => Task.FromResult(new Table(read.Identifier, working, read.MetadataLocation, read.Resolver));

    // Not cancellable once begun: the commit is made or it is not, and a run cancelled halfway could not say which.
    public Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
        => catalog.CommitTableAsync(read, newMetadata, CancellationToken.None);

    public Task<Table> CommitTableAsync(
        Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default)
        => catalog.CommitTableAsync(read, newMetadata, requirements, CancellationToken.None);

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
