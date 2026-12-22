using EngineeredWood.Iceberg;

namespace DtPipe.Tests.Unit.Adapters.Iceberg;

/// <summary>A catalog that passes every call to another, for a test that answers its commits otherwise.</summary>
internal abstract class DelegatingCatalog(ICatalog catalog) : ICatalog
{
    protected virtual Task<Table> Committed(Task<Table> commit) => commit;

    public Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, CancellationToken ct = default)
        => Committed(catalog.CommitTableAsync(baseTable, newMetadata, ct));
    public Task<Table> CommitTableAsync(Table baseTable, TableMetadata newMetadata, IReadOnlyList<TableRequirement> requirements, CancellationToken ct = default)
        => Committed(catalog.CommitTableAsync(baseTable, newMetadata, requirements, ct));

    public Task<IReadOnlyList<Namespace>> ListNamespacesAsync(Namespace? parent = null, CancellationToken ct = default) => catalog.ListNamespacesAsync(parent, ct);
    public Task CreateNamespaceAsync(Namespace ns, IReadOnlyDictionary<string, string>? properties = null, CancellationToken ct = default) => catalog.CreateNamespaceAsync(ns, properties, ct);
    public Task<IReadOnlyDictionary<string, string>> GetNamespacePropertiesAsync(Namespace ns, CancellationToken ct = default) => catalog.GetNamespacePropertiesAsync(ns, ct);
    public Task UpdateNamespacePropertiesAsync(Namespace ns, IReadOnlyList<string>? removals = null, IReadOnlyDictionary<string, string>? updates = null, CancellationToken ct = default)
        => catalog.UpdateNamespacePropertiesAsync(ns, removals, updates, ct);
    public Task DropNamespaceAsync(Namespace ns, CancellationToken ct = default) => catalog.DropNamespaceAsync(ns, ct);
    public Task<bool> NamespaceExistsAsync(Namespace ns, CancellationToken ct = default) => catalog.NamespaceExistsAsync(ns, ct);
    public Task<IReadOnlyList<TableIdentifier>> ListTablesAsync(Namespace ns, CancellationToken ct = default) => catalog.ListTablesAsync(ns, ct);
    public Task<Table> CreateTableAsync(
        TableIdentifier identifier, Schema schema, PartitionSpec? spec = null, SortOrder? sortOrder = null, string? location = null,
        IReadOnlyDictionary<string, string>? properties = null, CancellationToken ct = default)
        => catalog.CreateTableAsync(identifier, schema, spec, sortOrder, location, properties, ct);
    public Task<Table> LoadTableAsync(TableIdentifier identifier, CancellationToken ct = default) => catalog.LoadTableAsync(identifier, ct);
    public Task DropTableAsync(TableIdentifier identifier, bool purge = false, CancellationToken ct = default) => catalog.DropTableAsync(identifier, purge, ct);
    public Task RenameTableAsync(TableIdentifier from, TableIdentifier to, CancellationToken ct = default) => catalog.RenameTableAsync(from, to, ct);
    public Task<bool> TableExistsAsync(TableIdentifier identifier, CancellationToken ct = default) => catalog.TableExistsAsync(identifier, ct);
}
