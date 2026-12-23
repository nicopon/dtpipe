using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json.Nodes;
using AwesomeAssertions;
using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Sas;
using DtPipe.Tests.Helpers;
using EngineeredWood.Iceberg;
using EngineeredWood.Iceberg.Serialization;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Schema = EngineeredWood.Iceberg.Schema;

namespace DtPipe.Tests.Integration;

/// <summary>
/// A table of a REST catalog stored in an Azure filesystem (<c>abfss://</c>), on Azurite and through the dtpipe binary: it
/// is created, appended to, upserted into and read back. The catalog is one HTTP server that applies each commit as a
/// server does, requirements included.
/// </summary>
public sealed class IcebergAzureIntegrationTests
{
    private const string ContainerName = "dtpipe-iceberg-bucket";
    private const string Host = "devstoreaccount1.dfs.core.windows.net";
    private const string ConnectionEnvironmentVariable = "DTPIPE_TEST_AZURITE_CONNECTION";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_Table_Stored_In_Azure_Is_Created_Written_And_Read_Back()
    {
        if (!DockerHelper.ShouldReuseInfrastructure() || !await DockerHelper.IsAzuriteReachableAsync())
            Assert.Skip("Azurite integration tests require DTPIPE_TEST_REUSE_INFRA=true with Azurite reachable on 127.0.0.1:10000.");

        var container = new BlobContainerClient(DockerHelper.LocalAzuriteConnectionString, ContainerName);
        await container.CreateIfNotExistsAsync(cancellationToken: Ct);
        var root = Guid.NewGuid().ToString("N");
        await using var catalog = await Catalog.StartAsync($"abfss://{ContainerName}@devstoreaccount1.dfs.core.windows.net/{root}");

        await WriteAsync(catalog, 0, 5, "a");
        await WriteAsync(catalog, 5, 8, "a");
        await WriteAsync(catalog, 3, 10, "u", "--strategy", "Upsert", "--key", "id");

        var (exit, output) = await RunAsync(["-i", "iceberg:sales.orders", .. Store(catalog), "-o", "csv:-"]);
        exit.Should().Be(0, output);
        output.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Where(line => char.IsDigit(line[0])).Order(StringComparer.Ordinal)
            .Should().Equal("0,a", "1,a", "2,a", "3,u", "4,u", "5,u", "6,u", "7,u", "8,u", "9,u");

        var blobs = new List<string>();
        await foreach (var blob in container.GetBlobsAsync(BlobTraits.None, BlobStates.None, root + "/", Ct)) blobs.Add(blob.Name);
        blobs.Should().Contain(name => name.EndsWith(".parquet", StringComparison.Ordinal))
            .And.Contain(name => name.EndsWith(".avro", StringComparison.Ordinal), "the manifests are the run's to write");
    }

    /// <summary>
    /// With no key among the options, the catalog's own SAS opens the store, at the endpoint the catalog names. The one it
    /// lends first is over before the rows are written, and before the Ignore reads them back: the store refuses it then.
    /// </summary>
    [Fact]
    public async Task A_Run_Longer_Than_The_Sas_Its_Catalog_Lends_Writes_The_Table_And_Reads_It_Back()
    {
        if (!DockerHelper.ShouldReuseInfrastructure() || !await DockerHelper.IsAzuriteReachableAsync())
            Assert.Skip("Azurite integration tests require DTPIPE_TEST_REUSE_INFRA=true with Azurite reachable on 127.0.0.1:10000.");

        var container = new BlobContainerClient(DockerHelper.LocalAzuriteConnectionString, ContainerName);
        await container.CreateIfNotExistsAsync(cancellationToken: Ct);
        await using var catalog = await Catalog.StartAsync(
            $"abfss://{ContainerName}@devstoreaccount1.dfs.core.windows.net/{Guid.NewGuid():N}");
        var lent = new ConcurrentQueue<Uri>();
        catalog.Lend = () =>
        {
            var end = DateTimeOffset.UtcNow.AddSeconds(8);
            var sas = container.GenerateSasUri(BlobContainerSasPermissions.All, end);
            lent.Enqueue(sas);
            return new JsonObject
            {
                [$"adls.sas-token.{Host}"] = sas.Query.TrimStart('?'),
                [$"adls.sas-token-expires-at-ms.{Host}"] = end.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture),
                [$"adls.connection-string.{Host}"] = "http://127.0.0.1:10000/devstoreaccount1",
            };
        };

        var (exit, output) = await RunAsync(
            ["-i", "generate:10", "-o", "iceberg:sales.orders", "--iceberg-catalog", catalog.Url]);
        exit.Should().Be(0, output);

        var before = lent.Count;
        (exit, output) = await RunAsync(
            ["-i", "generate:120", "--throttle", "10", "--batch-size", "10",
             "-o", "iceberg:sales.orders", "--iceberg-catalog", catalog.Url, "--strategy", "Ignore", "--key", "GenerateIndex"]);
        exit.Should().Be(0, output);
        var kept = () => new BlobContainerClient(lent.ElementAt(before)).GetBlobsAsync(cancellationToken: Ct).GetAsyncEnumerator(Ct).MoveNextAsync().AsTask();
        (await kept.Should().ThrowAsync<RequestFailedException>()).Which.Status.Should().Be(403, "the first SAS is over");

        (exit, output) = await RunAsync(["-i", "iceberg:sales.orders", "--iceberg-catalog", catalog.Url, "-o", "csv:-"]);
        exit.Should().Be(0, output);
        output.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Where(line => char.IsDigit(line[0])).Should().HaveCount(120).And.OnlyHaveUniqueItems("the ten rows the table had are left out");
    }

    private static async Task WriteAsync(Catalog catalog, int from, int to, string label, params string[] more)
    {
        var (exit, output) = await RunAsync(
            ["-i", "duck::memory:", "-q", $"SELECT range AS id, '{label}' AS label FROM range({from}, {to})",
             "-o", "iceberg:sales.orders", .. Store(catalog), .. more]);
        exit.Should().Be(0, output);
    }

    /// <summary>Where the table is, and what opens it; the secret stands in the environment, never on the command line.</summary>
    private static string[] Store(Catalog catalog)
        => ["--iceberg-catalog", catalog.Url, "--azure-connection-string", "${{" + ConnectionEnvironmentVariable + "}}"];

    private static async Task<(int ExitCode, string Output)> RunAsync(string[] pipeline)
    {
        var info = new ProcessStartInfo("dotnet") { UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true };
        info.Environment[ConnectionEnvironmentVariable] = DockerHelper.LocalAzuriteConnectionString;
        info.Environment["DTPIPE_NO_TUI"] = "1";
        // The default chain, should a run fall to it, ends here instead of signing in as the person who runs the test.
        info.Environment["AZURE_TOKEN_CREDENTIALS"] = "EnvironmentCredential";
        string[] args =
        [
            Path.Combine(AppContext.BaseDirectory, "DtPipe.dll"),
            .. pipeline,
            "--no-stats",
        ];
        foreach (var arg in args) info.ArgumentList.Add(arg);

        using var process = Process.Start(info)!;
        var error = process.StandardError.ReadToEndAsync(Ct);
        var standard = process.StandardOutput.ReadToEndAsync(Ct);
        await process.WaitForExitAsync(Ct);
        return (process.ExitCode, await standard + await error);
    }

    /// <summary>A REST catalog of one namespace, whose tables stand under <c>root</c>.</summary>
    private sealed class Catalog : IAsyncDisposable
    {
        private readonly ConcurrentDictionary<string, TableMetadata> _tables = new();
        private readonly ConcurrentDictionary<string, bool> _namespaces = new();
        private readonly string _root;
        private WebApplication _app = null!;

        private Catalog(string root) => _root = root;

        public string Url { get; private set; } = "";

        /// <summary>What each answer about a table hands out for its files. The default is no SAS a store would take.</summary>
        public Func<JsonObject> Lend { get; set; } = () => new JsonObject { [$"adls.sas-token.{Host}"] = "sig=not-a-signature" };

        public static async Task<Catalog> StartAsync(string root)
        {
            var catalog = new Catalog(root);
            var builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions { ContentRootPath = AppContext.BaseDirectory });
            builder.WebHost.UseKestrelCore().ConfigureKestrel(o => o.Listen(System.Net.IPAddress.Loopback, 0));
            catalog._app = builder.Build();
            catalog._app.Run(catalog.AnswerAsync);
            await catalog._app.StartAsync(Ct);
            catalog.Url = catalog._app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
            return catalog;
        }

        public ValueTask DisposeAsync() => _app.DisposeAsync();

        private async Task AnswerAsync(HttpContext context)
        {
            // [v1, config] or [v1, namespaces, <namespace>, tables, <table>]
            var path = context.Request.Path.Value!.Split('/', StringSplitOptions.RemoveEmptyEntries);
            var post = context.Request.Method == "POST";
            var body = post ? JsonNode.Parse(await new StreamReader(context.Request.Body).ReadToEndAsync())! : null;

            var answer = path switch
            {
                ["v1", "config"] => (200, """{"defaults":{},"overrides":{}}"""),
                ["v1", "namespaces"] when post => CreateNamespace(body!),
                ["v1", "namespaces", var ns] => _namespaces.ContainsKey(ns)
                    ? (200, new JsonObject { ["namespace"] = new JsonArray(ns) }.ToJsonString())
                    : Missing("NoSuchNamespaceException"),
                ["v1", "namespaces", _, "tables"] when post => await CreateTableAsync(body!),
                ["v1", "namespaces", _, "tables", var table] => !_tables.TryGetValue(table, out var metadata)
                    ? Missing("NoSuchTableException")
                    : post ? Commit(table, metadata, body!) : Loaded(metadata),
                _ => Missing("NoSuchResource"),
            };

            context.Response.StatusCode = answer.Item1;
            context.Response.ContentType = "application/json";
            if (context.Request.Method != "HEAD") await context.Response.WriteAsync(answer.Item2);
        }

        private (int, string) CreateNamespace(JsonNode body)
        {
            _namespaces[string.Join('.', body["namespace"]!.AsArray().Select(n => (string)n!))] = true;
            return (200, body.ToJsonString());
        }

        private async Task<(int, string)> CreateTableAsync(JsonNode body)
        {
            var name = (string)body["name"]!;
            var memory = new InMemoryCatalog(_root);
            await memory.CreateNamespaceAsync(new Namespace(["sales"]));
            var created = await memory.CreateTableAsync(new TableIdentifier(new Namespace(["sales"]), name),
                IcebergJsonSerializer.Deserialize<Schema>(body["schema"]!.ToJsonString()),
                location: $"{_root}/sales/{name}",
                properties: body["properties"]?.AsObject().ToDictionary(p => p.Key, p => (string)p.Value!));
            _tables[name] = created.Metadata;
            return Loaded(created.Metadata);
        }

        private (int, string) Commit(string table, TableMetadata metadata, JsonNode body)
        {
            try
            {
                var committed = IcebergJsonSerializer.Deserialize<TableCommit>(body.ToJsonString()).Apply(metadata);
                _tables[table] = committed;
                return Loaded(committed);
            }
            catch (CommitFailedException refused)
            {
                return Error(409, "CommitFailedException", refused.Message);
            }
        }

        private (int, string) Loaded(TableMetadata metadata) => (200, new JsonObject
        {
            ["metadata-location"] = $"{metadata.Location}/metadata/current.json",
            ["metadata"] = JsonNode.Parse(IcebergJsonSerializer.Serialize(metadata)),
            ["config"] = Lend(),
        }.ToJsonString());

        private static (int, string) Missing(string type) => Error(404, type, type);

        private static (int, string) Error(int status, string type, string message)
            => (status, new JsonObject { ["error"] = new JsonObject { ["message"] = message, ["type"] = type, ["code"] = status } }.ToJsonString());
    }
}
