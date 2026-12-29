using Amazon.Runtime;
using Amazon.S3;
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Storage.Blobs;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.S3;
using EngineeredWood.IO;
using EngineeredWood.IO.Aws;
using EngineeredWood.IO.Azure;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// The stores that hold the files of a REST catalog's table, opened as its metadata names them: S3 or a compatible store,
/// and Azure Data Lake Storage. Its keys are those the <c>--s3-*</c> or <c>--azure-*</c> options give, else those the
/// catalog hands out, else the SDK's own chain finds them.
/// </summary>
/// <param name="options">The <c>--s3-*</c> options, their references resolved.</param>
/// <param name="azure">The <c>--azure-*</c> options as given: <paramref name="blobs"/> resolves their references.</param>
/// <param name="blobs">The client of a storage account's Blob endpoint, under the <c>--azure-*</c> options.</param>
/// <param name="files">Where each store is registered.</param>
/// <param name="renew">Asks the catalog again for what it hands out. It tells its own faults.</param>
/// <param name="clock">What the end of a key is judged by.</param>
/// <exception cref="InvalidOperationException">The options give a part of a key.</exception>
internal sealed class IcebergStores(
    S3ConnectionOptions options, AzureConnectionOptions azure, Func<Uri, AzureBlobClientResolution> blobs,
    StorageResolver files, Func<Task<IcebergDelegation>> renew, TimeProvider clock) : IDisposable
{
    private readonly AWSCredentials? _given = S3ClientFactory.BuildCredentials(options);
    private readonly List<IAmazonS3> _clients = [];
    private readonly List<AzureBlobClientResolution> _accounts = [];

    /// <summary>
    /// Whether the keys of the store are the catalog's to give: the options give neither an S3 key nor an Azure secret.
    /// When they do, the catalog is not asked, and nothing it hands out all the same is used.
    /// </summary>
    public bool Asks => _given is null && Given(azure.ConnectionString) is null && Given(azure.SasToken) is null && Given(azure.AccountKey) is null;

    /// <summary><paramref name="text"/> with the secrets of the Azure options masked.</summary>
    public string Redact(string? text) => _accounts.Aggregate(text ?? string.Empty, (masked, account) => account.Redact(masked));

    /// <summary>
    /// Puts <paramref name="location"/> within reach. A prefix the catalog gave keys for is a store of its own, so a file is
    /// reached with the keys of the longest prefix above it; any other location opens its whole bucket.
    /// </summary>
    /// <returns>False when the location is in no store dtpipe reaches for Iceberg.</returns>
    public bool Reach(string location, IcebergDelegation handedOut)
    {
        if (!Uri.TryCreate(location, UriKind.Absolute, out var uri) || uri.Host.Length == 0) return false;
        if (uri.Scheme is "abfs" or "abfss") return ReachAzure(location, uri, handedOut);
        if (uri.Scheme is not ("s3" or "s3a" or "s3n")) return false;

        if (Asks)
            foreach (var grant in handedOut.S3Prefixes) Open(grant.Prefix!, grant);

        var stored = StorageLocation.Parse(location);
        if (!files.TryResolve(stored, out _))
            Open("s3://" + uri.Host, Asks ? handedOut.S3For(stored) : null, stored);
        return true;
    }

    /// <summary>
    /// Puts an <c>abfss://&lt;container&gt;@&lt;account host&gt;/…</c> location within reach, opening its whole container when no
    /// prefix the catalog gave a SAS for is above it. It is registered under the location the metadata names, never the
    /// client's address, which an emulator spells otherwise.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// The options name another storage account than the location, or the location names a host that is not Azure's for a
    /// credential that says no endpoint. A SAS the catalog lends is its own to send where it says.
    /// </exception>
    private bool ReachAzure(string location, Uri uri, IcebergDelegation handedOut)
    {
        // The user information of an Azure location is its container; one that holds a ':' is no container name.
        if (uri.UserInfo.Length == 0 || uri.UserInfo.Contains(':')) return false;
        if (Asks)
            foreach (var (scope, grant) in handedOut.AzurePrefixes) Open(scope, grant, scope);

        var stored = StorageLocation.Parse(location);
        if (files.TryResolve(stored, out _)) return true;
        var container = StorageLocation.Parse($"{uri.Scheme}://{uri.UserInfo}@{uri.Host}");
        if (Asks && handedOut.AzureFor(stored) is { } lent)
        {
            Open(container, lent, stored);
            return true;
        }

        var account = blobs(AzureBlobUri.TranslateDfsHostToBlobServiceUri(uri.Host));
        _accounts.Add(account);
        // Whoever can set a property of the table names this host: the user's key, or this machine's identity, goes to Azure alone.
        if (account.AuthMode != AzureAuthMode.ConnectionString && !AzureBlobUri.IsServedByAzure(uri.Host))
            throw new InvalidOperationException(
                $"The Iceberg table's metadata names the host '{uri.Host}', which is not one of Azure's storage domains: no credential was sent " +
                "to it. If that host is the store of the table, name its endpoint with --azure-connection-string 'BlobEndpoint=https://…;AccountName=…;AccountKey=…'.");
        // A connection string names its own endpoint, whatever the location says: the run's files would be written where the
        // catalog does not look, and its commit would name files the table does not have.
        var named = uri.Host.Split('.')[0];
        if (account.ServiceClient.AccountName is { Length: > 0 } given && !given.Equals(named, StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException(
                $"The Iceberg table is stored in the Azure account '{named}', and --azure-connection-string is for the account '{given}': " +
                $"its files would be written where the catalog does not look. Give the connection string of '{named}', or its " +
                "--azure-account-name and --azure-account-key.");

        files.Register(container, new AzureTableFileSystem(account.ServiceClient.GetBlobContainerClient(uri.UserInfo)));
        return true;
    }

    /// <param name="scope">The container, and the path in it, the store is registered for.</param>
    /// <param name="grant">The SAS the catalog gave.</param>
    /// <param name="location">What the SAS is asked again for.</param>
    private void Open(StorageLocation scope, IcebergAzureGrant grant, StorageLocation location)
    {
        if (files.Prefixes.Contains(scope)) return;
        AzureBlobClientFactory.RefuseEndpoint(azure);

        var signed = new BlobClientOptions();
        var lease = new IcebergLease<IcebergAzureGrant>(grant, () => RenewAsync(handedOut => handedOut.AzureFor(location), location), clock);
        signed.AddPolicy(new VendedSas(lease), HttpPipelinePosition.PerRetry);
        var account = new BlobServiceClient(grant.Endpoint ?? new Uri("https://" + scope.NormalizedAuthority), signed);
        var path = scope.NormalizedPath.Split('/', 2);
        files.Register(scope, new AzureTableFileSystem(account.GetBlobContainerClient(path[0]), path.Length > 1 ? path[1] : null));
    }

    /// <param name="prefix">The bucket, and the path in it, the store is registered for.</param>
    /// <param name="grant">The keys the catalog gave, or null for those of the options or of the SDK's chain.</param>
    /// <param name="location">What the keys are asked again for, when it is not <paramref name="prefix"/>.</param>
    private void Open(string prefix, IcebergS3Grant? grant, StorageLocation? location = null)
    {
        prefix = prefix.TrimEnd('/');
        var scope = StorageLocation.Parse(prefix);
        if (files.Prefixes.Contains(scope)) return;

        var client = grant is null
            ? S3ClientFactory.Create(options, _given)
            : S3ClientFactory.Create(Reaching(grant), new VendedKeys(new IcebergLease<IcebergS3Grant>(
                grant, () => RenewAsync(handedOut => handedOut.S3For(location ?? scope), location ?? scope), clock)));
        _clients.Add(client);
        var path = prefix[(prefix.IndexOf("://", StringComparison.Ordinal) + 3)..].Split('/', 2);
        files.Register(new S3TableFileSystem(client, path[0], path.Length > 1 ? path[1] : null));
    }

    private async Task<T> RenewAsync<T>(Func<IcebergDelegation, T?> read, StorageLocation location) where T : class
        => read(await renew().ConfigureAwait(false))
           ?? throw new InvalidOperationException($"The catalog gave keys for '{location}' and gives none any more.");

    /// <summary>How the store is reached: as the options say, and as the catalog says where they do not.</summary>
    private S3ConnectionOptions Reaching(IcebergS3Grant grant) => new S3ReaderOptions
    {
        Endpoint = Given(options.Endpoint) ?? grant.Endpoint,
        Region = Given(options.Region) ?? grant.Region,
        UrlStyle = Given(options.UrlStyle) ?? grant.PathStyle switch { true => "path", false => "vhost", null => null },
    };

    private static string? Given(string? option) => string.IsNullOrWhiteSpace(option) ? null : option;

    public void Dispose()
    {
        foreach (var client in _clients) client.Dispose();
    }

    /// <summary>The S3 keys a catalog lends, as the SDK asks for them: at every request.</summary>
    private sealed class VendedKeys(IcebergLease<IcebergS3Grant> lease) : AWSCredentials
    {
        public override ImmutableCredentials GetCredentials() => GetCredentialsAsync().GetAwaiter().GetResult();

        public override async Task<ImmutableCredentials> GetCredentialsAsync()
        {
            var grant = await lease.CurrentAsync().ConfigureAwait(false);
            return new ImmutableCredentials(grant.AccessKey, grant.SecretKey, grant.SessionToken);
        }
    }

    /// <summary>
    /// Signs every try of a request to Azure with the SAS the catalog lends now. The SDK's own credential for a SAS holds
    /// one and asks for no other.
    /// </summary>
    private sealed class VendedSas(IcebergLease<IcebergAzureGrant> lease) : HttpPipelinePolicy
    {
        public override void Process(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
        {
            Sign(message, lease.CurrentAsync().GetAwaiter().GetResult());
            ProcessNext(message, pipeline);
        }

        public override async ValueTask ProcessAsync(HttpMessage message, ReadOnlyMemory<HttpPipelinePolicy> pipeline)
        {
            Sign(message, await lease.CurrentAsync().ConfigureAwait(false));
            await ProcessNextAsync(message, pipeline).ConfigureAwait(false);
        }

        private static void Sign(HttpMessage message, IcebergAzureGrant grant)
        {
            // A retry sends the same message: its query is the request's own, without the SAS of the try before.
            var query = message.TryGetProperty(typeof(VendedSas), out var kept) ? (string)kept! : message.Request.Uri.Query;
            message.SetProperty(typeof(VendedSas), query);
            message.Request.Uri.Query = query.Length == 0 ? grant.Sas : $"{query}&{grant.Sas}";
        }
    }
}
