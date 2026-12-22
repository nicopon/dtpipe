using System.Runtime.ExceptionServices;
using Amazon.Runtime;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.S3;
using DtPipe.Core.Expressions;
using EngineeredWood.Iceberg;
using EngineeredWood.Iceberg.Rest;
using EngineeredWood.IO;
using EngineeredWood.IO.Aws;
using EngineeredWood.IO.Local;
using Microsoft.Extensions.DependencyInjection;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// One table's address in one catalog, and the way to its files: what <see cref="IcebergStreamReader"/> and
/// <see cref="IcebergDataWriter"/> open a table with. It is the only place that knows whether the catalog is a REST
/// service or a directory.
/// </summary>
/// <remarks>
/// <para>
/// Nothing is reached before <see cref="LoadAsync"/>: building one reads the options alone, and refuses those that
/// cannot be used. The store of a table is known only once its catalog has answered, so <see cref="Reach"/> opens it
/// from the locations the table's metadata names, one client per bucket.
/// </para>
/// <para>
/// A fault of the catalog or of the store is told by <see cref="Explained"/> with every credential masked and the
/// SDK's exception left out: the console prints a fault's whole chain.
/// </para>
/// </remarks>
internal sealed class IcebergTables : IAsyncDisposable
{
    private const string Example = "iceberg:sales.orders";

    private readonly Uri? _uri;
    private readonly string? _directory;
    private readonly string? _warehouse;
    private readonly IReadOnlyDictionary<string, string> _properties;
    private readonly Func<S3ClientResolution> _storage;
    private readonly Func<string?, string> _redact;

    private ICatalog? _catalog;
    private IcebergCatalogTimeout? _requests;
    private S3ClientResolution? _s3;
    private readonly HashSet<string> _buckets = new(StringComparer.Ordinal);

    private IcebergTables(
        TableIdentifier identifier, Uri? uri, string? directory, string? warehouse,
        IReadOnlyDictionary<string, string> properties, Func<S3ClientResolution> storage, Func<string?, string> redact)
    {
        Identifier = identifier;
        _uri = uri;
        _directory = directory;
        _warehouse = warehouse;
        _properties = properties;
        _storage = storage;
        _redact = redact;
    }

    public TableIdentifier Identifier { get; }

    /// <summary>The table and its catalog, for a message. It carries no credential: a URI with one is refused.</summary>
    public string DisplayName => $"{Identifier} in {(_uri is null ? $"'{_directory}'" : _uri.GetLeftPart(UriPartial.Path))}";

    public StorageResolver Storage { get; } = new();

    /// <summary>What stands between the run and its catalog: a test that answers a commit as a failing server would.</summary>
    internal Func<ICatalog, ICatalog>? CatalogDecorator { get; set; }

    /// <summary>What carries the requests to a REST catalog in place of the network: a test that plays the server.</summary>
    internal HttpMessageHandler? CatalogTransport { get; set; }

    /// <summary>How long one request to a REST catalog may take.</summary>
    internal TimeSpan CatalogLimit { get; set; } = IcebergCatalogTimeout.Default;

    /// <summary>The catalog, once <see cref="LoadAsync"/> has reached it.</summary>
    public ICatalog Catalog => _catalog ?? throw new InvalidOperationException("The catalog is not open yet.");

    /// <param name="address">The table's name, the <c>iceberg:</c> prefix already stripped.</param>
    /// <param name="options">The catalog and its credentials.</param>
    /// <param name="s3">The credentials of the store that holds the files of a REST catalog's tables.</param>
    /// <param name="serviceProvider">Resolves the option references of the credentials.</param>
    /// <exception cref="InvalidOperationException">The address names no table, or the options name no catalog or contradict one another.</exception>
    public static IcebergTables Of(string address, IcebergCatalogOptions options, S3ConnectionOptions s3, IServiceProvider? serviceProvider)
    {
        var resolver = serviceProvider?.GetService<IStringContentResolver>();
        var identifier = Parse(address);
        var catalog = OptionValues.Resolve(resolver, options.Catalog)?.Trim();
        if (string.IsNullOrEmpty(catalog))
            throw new InvalidOperationException(
                "The iceberg provider needs --iceberg-catalog, which says where the table is found: the http(s) URI of a REST catalog, " +
                "or a local directory, as in --iceberg-catalog ./warehouse.");

        var warehouse = OptionValues.Resolve(resolver, options.Warehouse);
        var credential = OptionValues.Resolve(resolver, options.Credential);
        var token = OptionValues.Resolve(resolver, options.Token);
        var oauthUri = OptionValues.Resolve(resolver, options.OAuthUri);
        var scope = OptionValues.Resolve(resolver, options.OAuthScope);

        if (!ConnectionUri.HasRemoteScheme(catalog))
        {
            RefuseWithADirectory(("--iceberg-warehouse", warehouse), ("--iceberg-credential", credential),
                ("--iceberg-token", token), ("--iceberg-oauth-uri", oauthUri), ("--iceberg-oauth-scope", scope));
            return new IcebergTables(identifier, null, Path.GetFullPath(catalog), null, new Dictionary<string, string>(),
                () => S3ClientFactory.Resolve(s3, resolver), SecretRedactor.For([]));
        }

        // A URI that is refused is not printed: its user information may hold a credential.
        if (!Uri.TryCreate(catalog, UriKind.Absolute, out var uri) || (uri.Scheme != Uri.UriSchemeHttp && uri.Scheme != Uri.UriSchemeHttps))
            throw new InvalidOperationException(
                "--iceberg-catalog is neither a local directory nor an http(s) URI. Give the URI of a REST catalog, as in " +
                "https://catalog.example.com/iceberg, or a directory; a warehouse in an object store is reached through a REST catalog only.");
        if (uri.UserInfo.Length > 0)
            throw new InvalidOperationException(
                "--iceberg-catalog carries a user or a password. Pass them with --iceberg-credential '<client-id>:<client-secret>' or --iceberg-token.");
        if (!string.IsNullOrWhiteSpace(credential) && !string.IsNullOrWhiteSpace(token))
            throw new InvalidOperationException("--iceberg-credential and --iceberg-token are two ways to sign in to one catalog: give one.");

        var properties = new Dictionary<string, string>();
        Add("credential", credential);
        // The client renews a token by exchanging it (RFC 8693), which the server of --iceberg-oauth-uri may refuse: the run
        // would then fail at its commit. With a credential, it asks for a new one as it asked for the first.
        if (properties.ContainsKey("credential")) properties["token-exchange-enabled"] = "false";
        Add("token", token);
        Add("oauth2-server-uri", oauthUri);
        Add("scope", scope);

        var separator = credential?.IndexOf(':') ?? -1;
        var redact = SecretRedactor.For([credential, separator >= 0 ? credential![(separator + 1)..] : null, token]);
        return new IcebergTables(identifier, uri, null, string.IsNullOrWhiteSpace(warehouse) ? null : warehouse, properties,
            () => S3ClientFactory.Resolve(s3, resolver), redact);

        void Add(string name, string? value)
        {
            if (!string.IsNullOrWhiteSpace(value)) properties[name] = value;
        }
    }

    private static void RefuseWithADirectory(params (string Flag, string? Value)[] options)
    {
        var given = options.Where(o => !string.IsNullOrWhiteSpace(o.Value)).Select(o => o.Flag).ToList();
        if (given.Count > 0)
            throw new InvalidOperationException(
                $"{string.Join(", ", given)} {(given.Count == 1 ? "is" : "are")} for a REST catalog, and --iceberg-catalog names a local directory: drop {(given.Count == 1 ? "it" : "them")}, or give the catalog's http(s) URI.");
    }

    private static TableIdentifier Parse(string address)
    {
        var parts = address.Trim().Split('.');
        if (parts.Length < 2 || parts.Any(string.IsNullOrWhiteSpace) || address.Contains('/') || address.Contains('\\'))
            throw new InvalidOperationException(
                $"'{address}' names no Iceberg table: give its namespace and its name, as in {Example}, and the catalog that holds it with --iceberg-catalog.");
        return new TableIdentifier(new Namespace(parts[..^1]), parts[^1]);
    }

    /// <summary>The table as its catalog holds it now, its files within reach of <see cref="Storage"/>; null when there is none.</summary>
    public Task<Table?> LoadAsync(CancellationToken ct) => Explained<Table?>("open", async () =>
    {
        _catalog ??= await ConnectAsync(ct).ConfigureAwait(false);
        try
        {
            var table = await _catalog.LoadTableAsync(Identifier, ct).ConfigureAwait(false);
            Reach(table);
            return table;
        }
        catch (Exception ex) when (ex is NoSuchTableException or NoSuchNamespaceException)
        {
            return null;
        }
    }, ct);

    /// <summary>
    /// Creates the table with the properties a table of dtpipe's files needs (<see cref="IcebergWritePlan.NewTableProperties"/>),
    /// and its namespace when the catalog has none of that name.
    /// </summary>
    /// <exception cref="TableAlreadyExistsException">Another writer created the table first.</exception>
    public Task<Table> CreateAsync(EngineeredWood.Iceberg.Schema schema, CancellationToken ct) => Explained("create", async () =>
    {
        if (!await Catalog.NamespaceExistsAsync(Identifier.Namespace, ct).ConfigureAwait(false))
        {
            try { await Catalog.CreateNamespaceAsync(Identifier.Namespace, ct: ct).ConfigureAwait(false); }
            catch (NamespaceAlreadyExistsException) { /* another writer created it meanwhile */ }
        }

        var table = await Catalog.CreateTableAsync(Identifier, schema, properties: IcebergWritePlan.NewTableProperties, ct: ct).ConfigureAwait(false);
        Reach(table);
        return table;
    }, ct);

    private async Task<ICatalog> ConnectAsync(CancellationToken ct)
    {
        if (_uri is null)
        {
            var files = new LocalTableFileSystem(_directory!);
            Storage.Register(files);
            return Decorated(new FileSystemCatalog(files));
        }

        // The catalog does not dispose the handler it is given.
        _requests ??= new IcebergCatalogTimeout(CatalogTransport ?? new SocketsHttpHandler(), CatalogLimit);
        return Decorated(await RestCatalog.ConnectAsync(
            new RestCatalogOptions
            {
                Uri = _uri, Warehouse = _warehouse, Properties = _properties, StorageResolver = Storage, HttpMessageHandler = _requests
            }, ct).ConfigureAwait(false));
    }

    private ICatalog Decorated(ICatalog catalog) => CatalogDecorator?.Invoke(catalog) ?? catalog;

    /// <summary>
    /// Opens the store of every location the table's metadata names. A directory catalog's store is the directory, which
    /// a table of its own never leaves.
    /// </summary>
    /// <exception cref="NotSupportedException">A location is in no store dtpipe reaches for Iceberg.</exception>
    private void Reach(Table table)
    {
        if (_uri is null) return;

        string?[] locations =
        [
            table.Location, table.MetadataLocation,
            table.Metadata.Properties.GetValueOrDefault("write.data.path"),
            table.Metadata.Properties.GetValueOrDefault("write.object-storage.path"),
            table.Metadata.Properties.GetValueOrDefault("write.metadata.path"),
        ];
        foreach (var location in locations)
        {
            if (string.IsNullOrEmpty(location)) continue;
            if (!Uri.TryCreate(location, UriKind.Absolute, out var uri) || uri.Scheme is not ("s3" or "s3a" or "s3n") || uri.Host.Length == 0)
                throw new NotSupportedException(
                    $"The Iceberg table {DisplayName} is stored at '{ShownLocation(location)}', which dtpipe does not reach: a table of a REST " +
                    "catalog is read and written on S3 or a compatible store (s3://) only.");
            if (!_buckets.Add(uri.Host)) continue;

            _s3 ??= _storage();
            Storage.Register(new S3TableFileSystem(_s3.Client, uri.Host));
        }
    }

    private static string ShownLocation(string location)
        => Uri.TryCreate(location, UriKind.Absolute, out var uri) && uri.UserInfo.Length == 0 ? location : "***";

    /// <summary>
    /// Runs <paramref name="step"/>, a call to the catalog or to the store, and tells a fault of either in a person's words.
    /// A commit does not go through it: the writer reads what the failure left before it is told (<see cref="Explain"/>).
    /// </summary>
    public async Task<T> Explained<T>(string verb, Func<Task<T>> step, CancellationToken ct)
    {
        try
        {
            return await step().ConfigureAwait(false);
        }
        catch (Exception ex) when (Explain(verb, ex, ct) is { } told)
        {
            ExceptionDispatchInfo.Throw(told);
            throw;
        }
    }

    /// <summary>The fault to raise for <paramref name="cause"/>, or null for one that says enough by itself.</summary>
    public Exception? Explain(string verb, Exception cause, CancellationToken ct)
    {
        // Whether a failure is the run's cancellation is the run's token to say: a client reports its own timeout as one.
        if (cause is OperationCanceledException)
            return ct.IsCancellationRequested ? null : new InvalidOperationException($"Failed to {verb} the Iceberg table {DisplayName}: it did not answer in time.");

        return cause switch
        {
            RestNotAuthorizedException unknown => new InvalidOperationException(
                $"Failed to {verb} the Iceberg table {DisplayName}: the catalog refused the credentials (HTTP {unknown.StatusCode}). " +
                $"Give them with --iceberg-credential or --iceberg-token. It says: {_redact(unknown.ServerMessage)}"),
            RestForbiddenException forbidden => new InvalidOperationException(
                $"Failed to {verb} the Iceberg table {DisplayName}: the catalog does not allow it to this client (HTTP {forbidden.StatusCode}). " +
                $"Grant the client the right on the table, or give another with --iceberg-credential or --iceberg-token. It says: {_redact(forbidden.ServerMessage)}"),
            RestCatalogException or HttpRequestException => new InvalidOperationException(
                $"Failed to {verb} the Iceberg table {DisplayName}: {_redact(cause.Message)}"),
            AmazonServiceException or AmazonClientException => new InvalidOperationException(
                $"Failed to {verb} the Iceberg table {DisplayName}: its store answers {(_s3?.Redact ?? _redact)(cause.Message)}"),
            UnregisteredStorageLocationException outside => new NotSupportedException(
                $"The Iceberg table {DisplayName} has a file at '{ShownLocation(outside.Location.ToString())}', outside the stores its metadata names, which dtpipe does not reach."),
            _ => null
        };
    }

    public async ValueTask DisposeAsync()
    {
        switch (_catalog)
        {
            case IAsyncDisposable asynchronous: await asynchronous.DisposeAsync().ConfigureAwait(false); break;
            case IDisposable disposable: disposable.Dispose(); break;
        }
        _requests?.Dispose();
        _s3?.Client.Dispose();
    }
}
