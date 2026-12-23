using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using AwesomeAssertions;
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
/// Whose keys sign the requests to the store of a REST catalog's table: runs over a catalog and an S3 store played by one
/// HTTP server, which keeps the access key of each request and refuses those it does not know.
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

    [Fact]
    public async Task A_Fault_Of_The_Store_Shows_None_Of_The_Keys_Handed_Out()
    {
        _server.Config = Keys("vended-key");

        var run = () => AppendAsync(midway: () => _server.Takes = _ => false);

        (await run.Should().ThrowAsync<InvalidOperationException>()).Which.ToString()
            .Should().Contain("its store answers").And.Contain("***")
            .And.NotContain("vended-key").And.NotContain("vended-key-token");
    }

    // ---- The run -------------------------------------------------------------------------------------------------

    private async Task AppendAsync(S3WriterOptions? s3 = null, Action? midway = null)
    {
        var ct = TestContext.Current.CancellationToken;
        var tables = IcebergTables.Of("sales.orders", new IcebergWriterOptions { Catalog = _server.Url + "/catalog" }, s3 ?? new S3WriterOptions(), null);
        tables.Clock = _clock;

        await using var writer = new IcebergDataWriter(tables, new IcebergWriterOptions());
        await writer.InitializeAsync(Id, ct);
        await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(Id, [1]), ct);
        midway?.Invoke();
        await writer.CompleteAsync(ct);
    }

    private static async Task<TableMetadata> TableAsync()
    {
        var catalog = new InMemoryCatalog("s3://lake");
        await catalog.CreateNamespaceAsync(new Namespace(["sales"]));
        return (await catalog.CreateTableAsync(new TableIdentifier(new Namespace(["sales"]), "orders"),
            new Schema(0, [new(1, "id", IcebergType.Int, false)]), location: "s3://lake/sales/orders")).Metadata;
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
        public JsonObject Config { get; set; } = [];
        public List<(string Prefix, JsonObject Config)> Credentials { get; set; } = [];

        /// <summary>Runs before each load of the table is answered.</summary>
        public Action OnLoad { get; set; } = () => { };

        /// <summary>Whether the store takes an access key.</summary>
        public Func<string, bool> Takes { get; set; } = _ => true;

        /// <summary>Whether a load of the table asked for keys.</summary>
        public bool Asked { get; private set; }
        public int Refused { get; private set; }

        /// <summary>The access keys that signed the store's requests, each once, in the order they came.</summary>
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
            var signer = Signer().Match(context.Request.Headers.Authorization.ToString()).Groups[1].Value;
            _signers.Enqueue(signer);
            if (!Takes(signer))
            {
                await context.Request.Body.CopyToAsync(Stream.Null);
                Refused++;
                context.Response.StatusCode = 403;
                await context.Response.WriteAsync(
                    $"<Error><Code>AccessDenied</Code><Message>{signer} with {context.Request.Headers["x-amz-security-token"]} is refused</Message></Error>");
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
                    return;
                case "DELETE":
                    _objects.TryRemove(key, out _);
                    context.Response.StatusCode = 204;
                    return;
                default:
                    if (!_objects.TryGetValue(key, out var bytes)) { context.Response.StatusCode = 404; return; }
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
