using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using AwesomeAssertions;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Iceberg;
using DtPipe.Adapters.S3;
using DtPipe.Core.Models;
using EngineeredWood.Iceberg;
using EngineeredWood.Iceberg.Serialization;
using EngineeredWood.IO.Local;
using Xunit;
using Schema = EngineeredWood.Iceberg.Schema;

namespace DtPipe.Tests.Unit.Adapters.Iceberg;

/// <summary>
/// What a run does with each answer a REST catalog gives its commit, over a server that is an
/// <see cref="HttpMessageHandler"/> and a store that is a directory.
/// </summary>
public sealed class IcebergRestCommitTests : IDisposable
{
    private static readonly PipeColumnInfo[] IdLabel = [new("id", typeof(int), true), new("label", typeof(string), true)];

    private readonly string _store = Directory.CreateTempSubdirectory("dtpipe-iceberg-rest-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_store, recursive: true); } catch { /* best effort */ }
    }

    private IReadOnlyList<string> DataFiles => Directory.GetFiles(_store, "*.parquet", SearchOption.AllDirectories);

    /// <summary>
    /// Another writer gives the table other columns between the run's last load and its commit: the server is told which
    /// schema the run wrote for, and the second try stops instead of adding files whose every column would read as null.
    /// </summary>
    [Fact]
    public async Task An_Append_Stops_When_The_Table_Changed_Columns_Under_Its_Commit()
    {
        var server = new Server(await TableAsync());
        server.Commit = _ =>
        {
            server.Table = Recreated(server.Table);
            return Task.FromResult(Server.Error(409, "CommitFailedException", "Requirement failed: current schema changed"));
        };

        var run = () => AppendAsync(server);
        (await run.Should().ThrowAsync<InvalidOperationException>())
            .WithMessage("Another writer changed the table's columns*sales.orders*committed nothing*Run it again*");

        server.Commits.Should().ContainSingle().Which.Should().Contain("\"assert-current-schema-id\"");
        DataFiles.Should().BeEmpty("no snapshot names the run's files");
    }

    /// <summary>A refusal is certain: the run's files go, and the message names the right that is missing, not a bad credential.</summary>
    [Fact]
    public async Task A_Forbidden_Commit_Leaves_No_File()
    {
        var server = new Server(await TableAsync()) { Commit = _ => Task.FromResult(Server.Error(403, "ForbiddenException", "no MODIFY privilege")) };

        var run = () => AppendAsync(server);
        (await run.Should().ThrowAsync<InvalidOperationException>()).WithMessage("*does not allow it*HTTP 403*Grant*no MODIFY privilege*");

        DataFiles.Should().BeEmpty();
    }

    /// <summary>
    /// A server that takes a commit and never answers: the request ends at its limit, the client looks for the run's snapshot,
    /// and the run says that it does not know. Its files stay, since the commit may yet be made.
    /// </summary>
    [Fact]
    public async Task A_Commit_With_No_Answer_Ends_And_Keeps_Its_Files()
    {
        var server = new Server(await TableAsync()) { Commit = NoAnswer };

        var run = () => AppendAsync(server, TimeSpan.FromMilliseconds(500));
        (await run.Should().ThrowAsync<InvalidOperationException>()).WithMessage("*was lost*may be in the table or not*Look at the table's snapshots*");

        server.Loads.Should().Be(3, "the run reads the table, its commit loads it, and the client looks for the snapshot");
        DataFiles.Should().ContainSingle();
    }

    /// <summary>Ctrl-C while the commit waits for its answer ends the run as a cancellation, well before the request's limit.</summary>
    [Fact]
    public async Task A_Run_Cancelled_During_Its_Commit_Stops_And_Keeps_Its_Files()
    {
        using var cancel = new CancellationTokenSource();
        var server = new Server(await TableAsync());
        server.Commit = ct =>
        {
            cancel.Cancel();
            return NoAnswer(ct);
        };

        var run = () => AppendAsync(server, ct: cancel.Token);
        await run.Should().ThrowAsync<OperationCanceledException>();

        DataFiles.Should().ContainSingle();
    }

    /// <summary>
    /// A catalog's configuration may name another server for its tokens: the client's secret goes to the one the options name
    /// all the same, for the run's first token and for the one that replaces a table's.
    /// </summary>
    [Fact]
    public async Task The_Clients_Secret_Goes_To_No_Server_But_The_One_Given()
    {
        var server = new Server(await TableAsync())
        {
            Overrides = new() { ["oauth2-server-uri"] = "http://elsewhere.test/token" },
            Config = new() { ["token"] = Expired },
            Commit = _ => Task.FromResult(Server.Error(403, "ForbiddenException", "no MODIFY privilege")),
        };

        var run = () => AppendAsync(server, catalog: new IcebergWriterOptions
        {
            Catalog = "http://catalog.test", Credential = "client:hunter2", OAuthUri = "http://login.test/token"
        });

        await run.Should().ThrowAsync<InvalidOperationException>();
        server.Forms.Should().HaveCountGreaterThan(1).And.OnlyContain(f => f.AbsoluteUri == "http://login.test/token");
    }

    /// <summary>
    /// A server may repeat what it received: neither the token the credential was exchanged for, nor the client's secret as
    /// a form spells it, is shown, and the message names the table.
    /// </summary>
    [Theory]
    [InlineData(403, "ForbiddenException")]
    [InlineData(409, "CommitFailedException")]
    [InlineData(400, "IllegalArgumentException")]
    [InlineData(501, "UnsupportedOperationException")]
    public async Task A_Refusal_That_Repeats_The_Request_Shows_No_Secret(int status, string type)
    {
        var server = new Server(await TableAsync());
        server.Commit = _ => Task.FromResult(Server.Error(status, type, $"no. You sent {server.Token} for client_secret=hunter%2B2"));

        var run = () => AppendAsync(server, catalog: new IcebergWriterOptions { Catalog = "http://catalog.test", Credential = "client:hunter+2" });

        (await run.Should().ThrowAsync<InvalidOperationException>()).Which.ToString()
            .Should().Contain("sales.orders").And.Contain("no. You sent ***").And.NotContain("exchanged").And.NotContain("hunter%2B2");
    }

    /// <summary>A location dtpipe does not reach is shown without the credential it carries.</summary>
    [Theory]
    [InlineData("s3://key:hunter2@lake/sales/orders")]
    [InlineData("https://account.blob.core.windows.net/lake/sales/orders?sv=2025-11-05&sig=hunter2")]
    public async Task A_Location_Shows_No_Credential(string location)
    {
        var server = new Server((await TableAsync()) with { Location = location });

        var run = () => AppendAsync(server);

        (await run.Should().ThrowAsync<Exception>()).Which.ToString().Should().Contain("does not reach").And.NotContain("hunter2");
    }

    /// <summary>A token of a table that ended long ago, so its session asks for another with the client's credential.</summary>
    private static readonly string Expired = string.Join('.', new[] { """{"alg":"none"}""", """{"sub":"t","exp":1000000000}""", "s" }
        .Select(part => Convert.ToBase64String(Encoding.UTF8.GetBytes(part)).TrimEnd('=')));

    private static async Task<HttpResponseMessage> NoAnswer(CancellationToken ct)
    {
        await Task.Delay(Timeout.Infinite, ct);
        throw new InvalidOperationException("The wait ends only by its cancellation.");
    }

    // ---- The run and its server ----------------------------------------------------------------------------------

    private async Task AppendAsync(Server server, TimeSpan? limit = null, IcebergWriterOptions? catalog = null, CancellationToken ct = default)
    {
        var tables = IcebergTables.Of("sales.orders", catalog ?? new IcebergWriterOptions { Catalog = "http://catalog.test" },
            new S3WriterOptions { Endpoint = "http://store.test", AccessKey = "key", SecretKey = "secret" }, new AzureWriterOptions(), null);
        tables.CatalogTransport = server;
        if (limit is { } given) tables.CatalogLimit = given;
        tables.Storage.Register("s3://lake/sales", new LocalTableFileSystem(_store));

        await using var writer = new IcebergDataWriter(tables, new IcebergWriterOptions(), commitGrace: TimeSpan.FromMilliseconds(100));
        await writer.InitializeAsync(IdLabel, ct);
        await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(IdLabel, [1, "a"]), ct);
        await writer.CompleteAsync(ct);
    }

    private static async Task<TableMetadata> TableAsync()
    {
        var catalog = new InMemoryCatalog("s3://lake");
        await catalog.CreateNamespaceAsync(new Namespace(["sales"]));
        var table = await catalog.CreateTableAsync(new TableIdentifier(new Namespace(["sales"]), "orders"),
            new Schema(0, [new(1, "id", IcebergType.Int, false), new(2, "label", IcebergType.String, false)]),
            location: "s3://lake/sales/orders");
        return table.Metadata;
    }

    /// <summary>The table under columns of the same names and other ids.</summary>
    private static TableMetadata Recreated(TableMetadata table)
        => new SchemaUpdate(table).DropColumn("id").DropColumn("label")
            .AddColumn("id", IcebergType.Int).AddColumn("label", IcebergType.String).Apply();

    /// <summary>A REST catalog that holds one table and answers its commits as a test says.</summary>
    private sealed class Server(TableMetadata table) : HttpMessageHandler
    {
        public TableMetadata Table { get; set; } = table;

        public Func<CancellationToken, Task<HttpResponseMessage>> Commit { get; set; } = _ => throw new InvalidOperationException("No commit is expected.");

        /// <summary>How many times the table was loaded.</summary>
        public int Loads { get; private set; }

        /// <summary>The body of each commit received.</summary>
        public List<string> Commits { get; } = [];

        /// <summary>The token of the last request but those for one.</summary>
        public string? Token { get; private set; }

        /// <summary>The address of each form received: a request for a token.</summary>
        public List<Uri> Forms { get; } = [];

        /// <summary>What the server's configuration imposes on its client.</summary>
        public JsonObject Overrides { get; init; } = [];

        /// <summary>What the table's answer configures its client with.</summary>
        public JsonObject Config { get; init; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var path = request.RequestUri!.AbsolutePath;
            if (request.Content is { Headers.ContentType.MediaType: "application/x-www-form-urlencoded" })
            {
                Forms.Add(request.RequestUri);
                return Json(200, """{"access_token":"exchanged","token_type":"bearer","expires_in":3600}""");
            }
            Token = request.Headers.Authorization?.Parameter;
            if (path.EndsWith("/config", StringComparison.Ordinal))
                return Json(200, new JsonObject { ["defaults"] = new JsonObject(), ["overrides"] = Overrides.DeepClone() }.ToJsonString());
            if (request.Method == HttpMethod.Get)
            {
                Loads++;
                return Json(200, new JsonObject
                {
                    ["metadata-location"] = $"{Table.Location}/metadata/current.json",
                    ["metadata"] = JsonNode.Parse(IcebergJsonSerializer.Serialize(Table)),
                    ["config"] = Config.DeepClone(),
                }.ToJsonString());
            }

            Commits.Add(await request.Content!.ReadAsStringAsync(ct));
            return await Commit(ct);
        }

        public static HttpResponseMessage Error(int status, string type, string message)
            => Json(status, new JsonObject { ["error"] = new JsonObject { ["message"] = message, ["type"] = type, ["code"] = status } }.ToJsonString());

        private static HttpResponseMessage Json(int status, string body)
            => new((HttpStatusCode)status) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
    }
}
