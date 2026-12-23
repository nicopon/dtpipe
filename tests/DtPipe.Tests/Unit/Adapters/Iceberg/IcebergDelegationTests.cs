using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using AwesomeAssertions;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Iceberg;
using DtPipe.Adapters.S3;
using DtPipe.Core.Models;
using EngineeredWood.Iceberg;
using EngineeredWood.Iceberg.Rest;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.IO;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Schema = EngineeredWood.Iceberg.Schema;

namespace DtPipe.Tests.Unit.Adapters.Iceberg;

/// <summary>
/// Whose keys sign the requests to the store of a REST catalog's table: runs over a catalog and a store played by one
/// HTTP server, which keeps the access key of each request to S3, the signature of the SAS of each request to Azure, and
/// refuses those it does not know. A table stored in Azure is reached at that server through the connection string of the
/// options, or through the endpoint the catalog says.
/// </summary>
public sealed partial class IcebergDelegationTests : IAsyncLifetime
{
    private static readonly PipeColumnInfo[] Id = [new("id", typeof(int), true)];

    private readonly Clock _clock = new();
    private readonly Server _server = new();

    public async ValueTask InitializeAsync() => await _server.StartAsync(await TableAsync());

    public ValueTask DisposeAsync() => _server.DisposeAsync();

    [Fact]
    public async Task Keys_Given_By_The_Options_Win_And_The_Catalog_Is_Not_Asked()
    {
        _server.Config = Keys("vended");

        await AppendAsync(new S3WriterOptions { Endpoint = _server.Url, AccessKey = "given", SecretKey = "secret" });

        _server.Signers.Should().Equal("given");
        _server.Asked.Should().BeFalse();
    }

    [Fact]
    public async Task Keys_In_The_Tables_Configuration_Sign_The_Requests()
    {
        _server.Config = Keys("vended");

        await AppendAsync();

        _server.Signers.Should().Equal("vended");
        _server.Asked.Should().BeTrue();
    }

    /// <summary>The list wins over the configuration, and its longest prefix over a shorter one and over one beside the table.</summary>
    [Fact]
    public async Task Keys_Of_The_Longest_Prefix_Sign_The_Requests()
    {
        _server.Config = Keys("config");
        _server.Credentials = [("s3://lake", Keys("bucket")), ("s3a://lake/sales/orders/", Keys("table")), ("s3://lake/sales/orders-old", Keys("other"))];

        await AppendAsync();

        _server.Signers.Should().Equal("table");
    }

    /// <summary>A prefix may name the scheme alone; with no key for a location, the SDK's own chain is left to find them.</summary>
    [Fact]
    public void A_Location_Without_Keys_Has_No_Grant()
    {
        var keys = new Dictionary<string, string> { ["s3.access-key-id"] = "a", ["s3.secret-access-key"] = "b" };

        new IcebergDelegation(new Dictionary<string, string>(), [new RestStorageCredential("s3", keys)])
            .S3For(StorageLocation.Parse("s3a://lake/t"))!.AccessKey.Should().Be("a");
        new IcebergDelegation(new Dictionary<string, string> { ["s3.endpoint"] = "http://store" }, [new RestStorageCredential("s3://other/", keys)])
            .S3For(StorageLocation.Parse("s3://lake/t")).Should().BeNull();
    }

    /// <summary>The first keys near their end while the run waits for its rows: what it writes after is signed with new ones.</summary>
    [Fact]
    public async Task Keys_Are_Renewed_Before_They_End()
    {
        var ends = new Dictionary<string, DateTimeOffset>();
        _server.Takes = key => _clock.Now < ends[key];
        _server.OnLoad = () =>
        {
            var key = $"key{ends.Count + 1}";
            ends[key] = _clock.Now + TimeSpan.FromSeconds(60);
            _server.Credentials = [("s3://lake/sales/orders", Keys(key, ends[key]))];
        };

        await AppendAsync(midway: () => _clock.Now += TimeSpan.FromSeconds(50));

        _server.Signers.Should().Equal("key1", "key2");
        _server.Refused.Should().Be(0);
    }

    /// <summary>The keys near their end when the run is cancelled: new ones still delete the file it had closed.</summary>
    [Fact]
    public async Task A_Cancelled_Run_Renews_Its_Keys_To_Delete_Its_Files()
    {
        var table = await TableAsync();
        _server.Table = table with
        {
            Properties = new Dictionary<string, string>(table.Properties) { ["write.target-file-size-bytes"] = "1", ["write.parquet.row-group-size-bytes"] = "1" }
        };
        var ends = new Dictionary<string, DateTimeOffset>();
        _server.Takes = key => _clock.Now < ends[key];
        _server.OnLoad = () =>
        {
            var key = $"key{ends.Count + 1}";
            ends[key] = _clock.Now + TimeSpan.FromSeconds(60);
            _server.Credentials = [("s3://lake/sales/orders", Keys(key, ends[key]))];
        };

        using var stop = new CancellationTokenSource();
        await using (var writer = Writer(IcebergWriteStrategy.Ignore, "id"))
        {
            await writer.InitializeAsync(Id, stop.Token);
            await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(Id, [1]), stop.Token);
            _server.Objects.Should().Be(1);

            _clock.Now += TimeSpan.FromSeconds(70);
            await stop.CancelAsync();
        }

        _server.Objects.Should().Be(0);
    }

    [Fact]
    public async Task A_Fault_Of_The_Store_Shows_None_Of_The_Keys_Handed_Out()
    {
        _server.Config = Keys("vended-key");

        var run = () => AppendAsync(midway: () => _server.Takes = _ => false);

        (await run.Should().ThrowAsync<InvalidOperationException>()).Which.ToString()
            .Should().Contain("its store answers").And.Contain("***")
            .And.NotContain("vended-key").And.NotContain("vended-key-token");
    }

    [Fact]
    public async Task An_Azure_Secret_Given_By_The_Options_Wins_And_The_Catalog_Is_Not_Asked()
    {
        await StoreInAzureAsync();
        _server.Config = Sas("vended");
        _server.Takes = _ => false;

        var run = () => AppendAsync(azure: Connection("devstoreaccount1"));

        await run.Should().ThrowAsync<InvalidOperationException>();
        _server.Asked.Should().BeFalse();
        _server.Signers.Should().NotContain("vended");
    }

    /// <summary>
    /// A prefix may be the https address of the container, on a host the library does not know as Azure's too, and a SAS
    /// may be named after the account alone.
    /// </summary>
    [Fact]
    public async Task The_Sas_Of_The_Longest_Prefix_Signs_The_Requests_To_Azure()
    {
        const string host = "account.dfs.lake.example";
        await StoreInAzureAsync(host);
        _server.Config = Sas("config", host);
        _server.Credentials =
        [
            ($"abfss://lake@{host}/", Sas("container", host)), ($"https://{host}/lake/sales/orders/", Sas("table", "account")),
            ($"https://{host}/lake/sales/orders-old", Sas("other", host)),
        ];

        await AppendAsync();

        _server.Signers.Should().Equal("table");
        _server.Asked.Should().BeTrue();
    }

    /// <summary>The catalog says no end: the SAS does. A request the store asks to send again carries one SAS, not two.</summary>
    [Fact]
    public async Task A_Sas_Is_Renewed_Before_It_Ends()
    {
        await StoreInAzureAsync();
        var ends = new Dictionary<string, DateTimeOffset>();
        _server.Takes = signature => _clock.Now < ends[signature];
        _server.OnLoad = () =>
        {
            var signature = $"sas{ends.Count + 1}";
            ends[signature] = _clock.Now + TimeSpan.FromSeconds(60);
            _server.Config = Sas(signature, end: ends[signature]);
        };

        await AppendAsync(midway: () =>
        {
            _clock.Now += TimeSpan.FromSeconds(50);
            _server.Busy = 1;
        });

        _server.Signers.Should().Equal("sas1", "sas2");
        _server.Refused.Should().Be(0);
    }

    /// <summary>A store echoes a signature alone and decoded, never the SAS the catalog gave.</summary>
    [Fact]
    public async Task A_Fault_Of_The_Azure_Store_Shows_No_Secret_Handed_Out()
    {
        await StoreInAzureAsync();
        const string key = "dGhlIGtleSBvZiB0aGUgYWNjb3VudA==";
        _server.Config = Sas("vended/signature=");
        _server.Config["adls.connection-string.otheraccount"] = $"AccountName=otheraccount;AccountKey={key}";
        _server.HeadsPass = true;
        _server.Takes = _ => false;
        _server.Echo = key;

        var run = () => AppendAsync();

        (await run.Should().ThrowAsync<InvalidOperationException>()).Which.ToString()
            .Should().Contain("its store answers").And.Contain("***").And.NotContain("vended/signature=").And.NotContain(key);
    }

    /// <summary>A connection string names its own endpoint: another account would take the files the catalog looks for.</summary>
    [Fact]
    public async Task A_Connection_String_Of_Another_Account_Stops_The_Run_Before_The_Store()
    {
        await StoreInAzureAsync();

        var run = () => AppendAsync(azure: Connection("otheraccount"));

        (await run.Should().ThrowAsync<InvalidOperationException>())
            .WithMessage("*Azure account 'devstoreaccount1'*--azure-connection-string is for the account 'otheraccount'*");
        _server.Requests.Should().Be(0);
    }

    [Fact]
    public async Task A_Fault_Of_The_Azure_Store_Shows_No_Secret_Of_The_Options()
    {
        await StoreInAzureAsync();
        _server.Takes = _ => false;
        // A refused HEAD has no body to echo anything in: the refusal stands at the upload.
        _server.HeadsPass = true;
        _server.Echo = AccountKey;

        var run = () => AppendAsync(azure: Connection("devstoreaccount1"));

        (await run.Should().ThrowAsync<InvalidOperationException>()).Which.ToString()
            .Should().Contain("its store answers").And.Contain("***").And.NotContain(AccountKey);
    }

    // ---- The run -------------------------------------------------------------------------------------------------

    private const string AccountKey = "c2VjcmV0LWFjY291bnQta2V5LWZvci10ZXN0cw==";

    private AzureWriterOptions Connection(string account) => new()
    {
        ConnectionString = $"DefaultEndpointsProtocol=http;AccountName={account};AccountKey={AccountKey};BlobEndpoint={_server.Url}/{account};"
    };

    private const string Host = "devstoreaccount1.dfs.core.windows.net";

    private async Task StoreInAzureAsync(string host = Host) => _server.Table = await TableAsync("abfss://lake@" + host);

    /// <summary>A SAS under the name of an account or of its host, and the server as the account's endpoint.</summary>
    private JsonObject Sas(string signature, string name = Host, DateTimeOffset? end = null) => new()
    {
        [$"adls.sas-token.{name}"] = "?sv=2025-11-05&sr=d"
            + (end is { } at ? $"&se={Uri.EscapeDataString(at.UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fffffffZ", CultureInfo.InvariantCulture))}" : null)
            + $"&sig={Uri.EscapeDataString(signature)}",
        [$"adls.connection-string.{name}"] = _server.Url + "/account",
    };

    private async Task AppendAsync(S3WriterOptions? s3 = null, Action? midway = null, AzureWriterOptions? azure = null)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var writer = Writer(IcebergWriteStrategy.Append, key: null, s3, azure);
        await writer.InitializeAsync(Id, ct);
        await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(Id, [1]), ct);
        midway?.Invoke();
        await writer.CompleteAsync(ct);
    }

    private IcebergDataWriter Writer(IcebergWriteStrategy strategy, string? key, S3WriterOptions? s3 = null, AzureWriterOptions? azure = null)
    {
        var tables = IcebergTables.Of("sales.orders", new IcebergWriterOptions { Catalog = _server.Url + "/catalog" }, s3 ?? new S3WriterOptions(), azure ?? new AzureWriterOptions(), null);
        tables.Clock = _clock;
        return new IcebergDataWriter(tables, new IcebergWriterOptions { Strategy = strategy, Key = key });
    }

    private static async Task<TableMetadata> TableAsync(string store = "s3://lake")
    {
        var catalog = new InMemoryCatalog(store);
        await catalog.CreateNamespaceAsync(new Namespace(["sales"]));
        return (await catalog.CreateTableAsync(new TableIdentifier(new Namespace(["sales"]), "orders"),
            new Schema(0, [new(1, "id", IcebergType.Int, false)]), location: store + "/sales/orders")).Metadata;
    }

    private JsonObject Keys(string key, DateTimeOffset? end = null)
    {
        var keys = new JsonObject
        {
            ["s3.access-key-id"] = key, ["s3.secret-access-key"] = key + "-secret", ["s3.session-token"] = key + "-token",
            ["s3.endpoint"] = _server.Url, ["s3.region"] = "us-east-1", ["s3.path-style-access"] = "true",
        };
        if (end is { } at) keys["s3.session-token-expires-at-ms"] = at.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture);
        return keys;
    }

    private sealed class Clock : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = DateTimeOffset.UtcNow;

        public override DateTimeOffset GetUtcNow() => Now;
    }

    /// <summary>A catalog of one table under <c>/catalog</c>, and beside it a store that takes whole objects.</summary>
    private sealed partial class Server : IAsyncDisposable
    {
        private readonly ConcurrentDictionary<string, byte[]> _objects = new();
        private readonly ConcurrentQueue<string> _signers = new();
        private WebApplication? _app;
        private TableMetadata? _table;

        public string Url { get; private set; } = "";

        /// <summary>The table the catalog answers with.</summary>
        public TableMetadata Table { set => _table = value; }

        /// <summary>What a refusal of the store adds to its message, as a store that echoes a request would.</summary>
        public string Echo { get; set; } = "";

        /// <summary>Whether a HEAD is answered whoever signs it.</summary>
        public bool HeadsPass { get; set; }

        /// <summary>How many of the next requests the store asks to send again.</summary>
        public int Busy { get; set; }

        /// <summary>How many objects the store holds.</summary>
        public int Objects => _objects.Count;

        /// <summary>How many requests the store received.</summary>
        public int Requests { get; private set; }
        public JsonObject Config { get; set; } = [];
        public List<(string Prefix, JsonObject Config)> Credentials { get; set; } = [];

        /// <summary>Runs before each load of the table is answered.</summary>
        public Action OnLoad { get; set; } = () => { };

        /// <summary>Whether the store takes an access key.</summary>
        public Func<string, bool> Takes { get; set; } = _ => true;

        /// <summary>Whether a load of the table asked for keys.</summary>
        public bool Asked { get; private set; }
        public int Refused { get; private set; }

        /// <summary>The access keys, and the signatures of a SAS, that signed the store's requests, each once, in the order they came.</summary>
        public IEnumerable<string> Signers => _signers.Distinct();

        public async Task StartAsync(TableMetadata table)
        {
            _table = table;
            var builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions { ContentRootPath = AppContext.BaseDirectory });
            builder.WebHost.UseKestrelCore().ConfigureKestrel(o => o.Listen(IPAddress.Loopback, 0));
            _app = builder.Build();
            _app.Run(context => context.Request.Path.StartsWithSegments("/catalog") ? CatalogAsync(context) : StoreAsync(context));
            await _app.StartAsync();
            Url = _app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
        }

        public async ValueTask DisposeAsync()
        {
            if (_app is not null) await _app.DisposeAsync();
        }

        private async Task CatalogAsync(HttpContext context)
        {
            context.Response.ContentType = "application/json";
            if (context.Request.Path.Value!.EndsWith("/config", StringComparison.Ordinal))
            {
                await context.Response.WriteAsync("""{"defaults":{},"overrides":{}}""");
                return;
            }

            if (context.Request.Method == "GET")
            {
                OnLoad();
                Asked |= context.Request.Headers["X-Iceberg-Access-Delegation"] == "vended-credentials";
            }
            await context.Response.WriteAsync(new JsonObject
            {
                ["metadata-location"] = $"{_table!.Location}/metadata/current.json",
                ["metadata"] = JsonNode.Parse(IcebergJsonSerializer.Serialize(_table)),
                ["config"] = Config.DeepClone(),
                ["storage-credentials"] = new JsonArray([.. Credentials.Select(c =>
                    (JsonNode)new JsonObject { ["prefix"] = c.Prefix, ["config"] = c.Config.DeepClone() })]),
            }.ToJsonString());
        }

        private async Task StoreAsync(HttpContext context)
        {
            Requests++;
            var signer = context.Request.Query["sig"] is [{ } signature]
                ? signature
                : Signer().Match(context.Request.Headers.Authorization.ToString()).Groups[1].Value;
            _signers.Enqueue(signer);
            if (Busy > 0)
            {
                Busy--;
                await context.Request.Body.CopyToAsync(Stream.Null);
                context.Response.StatusCode = 503;
                return;
            }
            if (!Takes(signer) && !(HeadsPass && HttpMethods.IsHead(context.Request.Method)))
            {
                await context.Request.Body.CopyToAsync(Stream.Null);
                Refused++;
                context.Response.StatusCode = 403;
                // The Azure SDK parses a body of this type, which a HEAD has none of.
                if (!HttpMethods.IsHead(context.Request.Method)) context.Response.ContentType = "application/xml";
                await context.Response.WriteAsync(
                    $"<Error><Code>AccessDenied</Code><Message>{signer} with {context.Request.Headers["x-amz-security-token"]} is refused {Echo}</Message></Error>");
                return;
            }

            var key = context.Request.Path.Value!;
            switch (context.Request.Method)
            {
                case "PUT":
                    using (var body = new MemoryStream())
                    {
                        await context.Request.Body.CopyToAsync(body);
                        _objects[key] = context.Request.Headers.ContainsKey("x-amz-decoded-content-length") ? Unchunked(body.ToArray()) : body.ToArray();
                    }
                    context.Response.Headers.ETag = "\"1\"";
                    // The Azure SDK takes no other status for a blob it writes.
                    if (context.Request.Headers.ContainsKey("x-ms-version")) context.Response.StatusCode = 201;
                    return;
                case "DELETE":
                    _objects.TryRemove(key, out _);
                    context.Response.StatusCode = 204;
                    return;
                default:
                    if (!_objects.TryGetValue(key, out var bytes))
                    {
                        context.Response.StatusCode = 404;
                        // The Azure SDK takes a 404 for an absent blob only when it says so.
                        context.Response.Headers["x-ms-error-code"] = "BlobNotFound";
                        return;
                    }
                    await Results.File(bytes, enableRangeProcessing: true).ExecuteAsync(context);
                    return;
            }
        }

        /// <summary>The bytes of a body the SDK signs by chunks: <c>size;chunk-signature=…</c>, the bytes, an empty line's end.</summary>
        private static byte[] Unchunked(byte[] body)
        {
            using var whole = new MemoryStream();
            for (var at = 0; ;)
            {
                var line = Array.IndexOf(body, (byte)'\n', at);
                var size = int.Parse(Encoding.ASCII.GetString(body, at, line - at).Split(';')[0].Trim(), NumberStyles.HexNumber, CultureInfo.InvariantCulture);
                if (size == 0) return whole.ToArray();
                whole.Write(body, line + 1, size);
                at = line + 1 + size + 2;
            }
        }

        [GeneratedRegex("Credential=([^/]+)/")]
        private static partial Regex Signer();
    }
}
