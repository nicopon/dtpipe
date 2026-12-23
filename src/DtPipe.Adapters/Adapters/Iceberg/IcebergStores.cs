using Amazon.Runtime;
using Amazon.S3;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.S3;
using EngineeredWood.IO;
using EngineeredWood.IO.Aws;
using EngineeredWood.IO.Azure;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// The stores that hold the files of a REST catalog's table, opened as its metadata names them: S3 or a compatible store,
/// and Azure Data Lake Storage. S3's keys are the <c>--s3-*</c> options' when they give any, else those the catalog hands
/// out, else the SDK's own chain finds them. Azure's are the <c>--azure-*</c> options', else the SDK's own chain finds them.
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

    /// <summary>Whether the keys of the store are the catalog's to give: the <c>--s3-*</c> options give none.</summary>
    public bool Delegated => _given is null;

    /// <summary>Whether the catalog is to be asked for keys: the options give neither an S3 key nor an Azure secret.</summary>
    public bool Asks => Delegated && Given(azure.ConnectionString) is null && Given(azure.SasToken) is null && Given(azure.AccountKey) is null;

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
        if (uri.Scheme is "abfs" or "abfss") return ReachAzure(location, uri);
        if (uri.Scheme is not ("s3" or "s3a" or "s3n")) return false;

        if (Delegated)
            foreach (var grant in handedOut.S3Prefixes) Open(grant.Prefix!, grant);

        var stored = StorageLocation.Parse(location);
        if (!files.TryResolve(stored, out _))
            Open("s3://" + uri.Host, Delegated ? handedOut.S3For(stored) : null, stored);
        return true;
    }

    /// <summary>
    /// Puts an <c>abfss://&lt;container&gt;@&lt;account host&gt;/…</c> location within reach, opening its whole container. It is
    /// registered under the location the metadata names, never the client's address, which an emulator spells otherwise.
    /// </summary>
    /// <exception cref="InvalidOperationException">The options name another storage account than the location.</exception>
    private bool ReachAzure(string location, Uri uri)
    {
        // The user information of an Azure location is its container; one that holds a ':' is no container name.
        if (uri.UserInfo.Length == 0 || uri.UserInfo.Contains(':')) return false;
        if (files.TryResolve(StorageLocation.Parse(location), out _)) return true;

        var account = blobs(AzureBlobUri.TranslateDfsHostToBlobServiceUri(uri.Host));
        _accounts.Add(account);
        // A connection string names its own endpoint, whatever the location says: the run's files would be written where the
        // catalog does not look, and its commit would name files the table does not have.
        var named = uri.Host.Split('.')[0];
        if (account.ServiceClient.AccountName is { Length: > 0 } given && !given.Equals(named, StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException(
                $"The Iceberg table is stored in the Azure account '{named}', and --azure-connection-string is for the account '{given}': " +
                $"its files would be written where the catalog does not look. Give the connection string of '{named}', or its " +
                "--azure-account-name and --azure-account-key.");

        files.Register(StorageLocation.Parse($"{uri.Scheme}://{uri.UserInfo}@{uri.Host}"),
            new AzureTableFileSystem(account.ServiceClient.GetBlobContainerClient(uri.UserInfo)));
        return true;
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
            : S3ClientFactory.Create(Reaching(grant), new VendedKeys(grant, () => RenewAsync(location ?? scope), clock));
        _clients.Add(client);
        var path = prefix[(prefix.IndexOf("://", StringComparison.Ordinal) + 3)..].Split('/', 2);
        files.Register(new S3TableFileSystem(client, path[0], path.Length > 1 ? path[1] : null));
    }

    private async Task<IcebergS3Grant> RenewAsync(StorageLocation location)
        => (await renew().ConfigureAwait(false)).S3For(location)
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

    /// <summary>Keys the catalog lends for a time, asked for again before they end. Every request to the store reads them here.</summary>
    private sealed class VendedKeys : AWSCredentials
    {
        /// <summary>How long before their end keys are renewed, at most: a request signed just before it is still taken.</summary>
        private static readonly TimeSpan Margin = TimeSpan.FromMinutes(5);

        /// <summary>
        /// The least time between two demands: a host whose clock runs ahead takes every key for an ended one, and would
        /// load the table at each request.
        /// </summary>
        private static readonly TimeSpan LeastWait = TimeSpan.FromSeconds(1);

        /// <summary>How long a session token lasts when the catalog does not say: the shortest AWS STS gives.</summary>
        private static readonly TimeSpan UnsaidLifetime = TimeSpan.FromMinutes(15);

        private readonly Func<Task<IcebergS3Grant>> _renew;
        private readonly TimeProvider _clock;
        private readonly SemaphoreSlim _one = new(1, 1);
        private Held _held;

        public VendedKeys(IcebergS3Grant first, Func<Task<IcebergS3Grant>> renew, TimeProvider clock)
        {
            _renew = renew;
            _clock = clock;
            _held = Hold(first);
        }

        private sealed record Held(ImmutableCredentials Keys, DateTimeOffset RenewAt);

        public override ImmutableCredentials GetCredentials() => GetCredentialsAsync().GetAwaiter().GetResult();

        public override async Task<ImmutableCredentials> GetCredentialsAsync()
        {
            if (Current is { } keys) return keys;
            await _one.WaitAsync().ConfigureAwait(false);
            try
            {
                if (Current is { } renewed) return renewed;
                var held = Hold(await _renew().ConfigureAwait(false));
                Volatile.Write(ref _held, held);
                return held.Keys;
            }
            finally
            {
                _one.Release();
            }
        }

        private ImmutableCredentials? Current => Volatile.Read(ref _held) is var held && _clock.GetUtcNow() < held.RenewAt ? held.Keys : null;

        private Held Hold(IcebergS3Grant grant)
        {
            var now = _clock.GetUtcNow();
            var keys = new ImmutableCredentials(grant.AccessKey, grant.SecretKey, grant.SessionToken);
            // A key with no session token and no end is a lasting one.
            if (grant.Expires is null && grant.SessionToken is null) return new Held(keys, DateTimeOffset.MaxValue);

            var end = grant.Expires ?? now + UnsaidLifetime;
            var early = (end - now) / 4;
            var renewAt = end - (early < Margin ? early : Margin);
            return new Held(keys, renewAt > now + LeastWait ? renewAt : now + LeastWait);
        }
    }
}
