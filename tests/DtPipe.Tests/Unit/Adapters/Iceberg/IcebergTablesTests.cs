using System.Net;
using System.Text;
using AwesomeAssertions;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Iceberg;
using DtPipe.Adapters.S3;
using DtPipe.Tests.Helpers;
using EngineeredWood.Iceberg;
using Xunit;
using static DtPipe.Tests.Unit.Adapters.Iceberg.IcebergTestTables;
using Schema = EngineeredWood.Iceberg.Schema;

namespace DtPipe.Tests.Unit.Adapters.Iceberg;

/// <summary>
/// How an address and its options reach a table: the ones that name none are refused before anything is reached, a
/// credential is never printed, and a run and its sample give one answer and leave the catalog as it was.
/// </summary>
[Collection("console-serial")]
public sealed class IcebergTablesTests : IDisposable
{
    private readonly string _lake = Path.Combine(Directory.CreateTempSubdirectory("dtpipe-iceberg-tables-").FullName, "lake");

    public void Dispose()
    {
        try { Directory.Delete(Path.GetDirectoryName(_lake)!, recursive: true); } catch { /* best effort */ }
    }

    private static IcebergTables Of(string address, IcebergReaderOptions options) => IcebergTables.Of(address, options, new S3ReaderOptions(), new AzureReaderOptions(), null);

    [Theory]
    [InlineData("orders")]
    [InlineData("sales.")]
    [InlineData("./lake/sales")]
    [InlineData("s3://bucket/sales.orders")]
    public void An_Address_Without_A_Namespace_And_A_Table_Is_Refused(string address)
    {
        var open = () => Of(address, new IcebergReaderOptions { Catalog = "lake" });
        open.Should().Throw<InvalidOperationException>().WithMessage("*names no Iceberg table*iceberg:sales.orders*");
    }

    [Fact]
    public void The_Last_Part_Of_An_Address_Is_The_Table()
        => Of("prod.sales.orders", new IcebergReaderOptions { Catalog = "lake" }).Identifier
            .Should().Be(new TableIdentifier(new Namespace(["prod", "sales"]), "orders"));

    public static TheoryData<string, IcebergReaderOptions, string> Unusable() => new()
    {
        { "no catalog", new(), "*needs --iceberg-catalog*" },
        { "a store", new() { Catalog = "s3://key:hunter2@bucket/lake" }, "*neither a local directory nor an http(s) URI*" },
        { "a password in the URI", new() { Catalog = "https://me:hunter2@catalog/iceberg" }, "*--iceberg-credential*" },
        { "two ways to sign in", new() { Catalog = "https://catalog", Credential = "me:hunter2", Token = "hunter2" }, "*give one*" },
        { "a REST option with a directory", new() { Catalog = "lake", Token = "hunter2", Warehouse = "w" }, "--iceberg-warehouse, --iceberg-token are for a REST catalog*" },
    };

    [Theory]
    [MemberData(nameof(Unusable))]
    public void Options_That_Name_No_Catalog_Are_Refused_Without_Printing_A_Credential(string because, IcebergReaderOptions options, string message)
    {
        var open = () => Of("sales.orders", options);
        open.Should().Throw<InvalidOperationException>(because).WithMessage(message).Which.Message.Should().NotContain("hunter2");
    }

    /// <summary>A catalog may keep the creation of its namespaces to itself: the way out is there, not in the run.</summary>
    [Fact]
    public async Task A_Namespace_The_Catalog_Lets_No_Client_Create_Is_Named()
    {
        await using var tables = Of("sales.orders", new IcebergReaderOptions { Catalog = "https://catalog" });
        tables.CatalogTransport = new CatalogOfNoNamespace();
        (await tables.LoadAsync(TestContext.Current.CancellationToken)).Should().BeNull();

        var create = () => tables.CreateAsync(new Schema(0, []), TestContext.Current.CancellationToken);

        (await create.Should().ThrowAsync<InvalidOperationException>())
            .WithMessage("The namespace 'sales'*does not exist*lets no client create one*");
    }

    /// <summary>A REST catalog that lists what it answers, and no creation of a namespace.</summary>
    private sealed class CatalogOfNoNamespace : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var config = request.RequestUri!.AbsolutePath.EndsWith("/config", StringComparison.Ordinal);
            var body = config
                ? """{"defaults":{},"overrides":{},"endpoints":["GET /v1/{prefix}/namespaces/{namespace}","GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}"""
                : """{"error":{"message":"none","type":"NoSuchNamespaceException","code":404}}""";
            return Task.FromResult(new HttpResponseMessage(config ? HttpStatusCode.OK : HttpStatusCode.NotFound)
            {
                Content = new StringContent(body, Encoding.UTF8, "application/json")
            });
        }
    }

    [Fact]
    public async Task A_Table_Or_A_Snapshot_That_Is_Not_There_Is_Named()
    {
        var (code, output) = await PipeRun.RunAsync(["-i", "iceberg:sales.orders", "--iceberg-catalog", _lake, "-o", "null:-", "--no-stats"]);
        code.Should().Be(1);
        output.Should().Contain("There is no Iceberg table sales.orders");
        Directory.Exists(_lake).Should().BeFalse("a read creates nothing");

        await WriteAsync(_lake, "sales.orders", IcebergWriteStrategy.Append, [new("id", typeof(int), true)], [[1]]);
        var current = Load(_lake, "sales.orders").Metadata.CurrentSnapshotId;
        await using var reader = new IcebergStreamReader(Open(_lake, "sales.orders"), 12);
        var open = async () => await reader.OpenAsync();
        (await open.Should().ThrowAsync<InvalidOperationException>()).WithMessage($"*has no snapshot 12*Its current snapshot is {current}.");
    }

    /// <summary>A store that stops answering or cuts a connection is told with the table, and a write says what it committed.</summary>
    [Fact]
    public async Task A_Store_That_Times_Out_Or_Cuts_The_Connection_Is_Told_With_The_Table()
    {
        await using var tables = Open(_lake, "sales.orders");
        Exception[] faults = [new TimeoutException("The operation was canceled."), new HttpIOException(HttpRequestError.ResponseEnded)];

        foreach (var fault in faults)
        {
            tables.Explain("write", fault, default)!.Message.Should()
                .StartWith("Failed to write the Iceberg table sales.orders").And.Contain("its store").And.EndWith(IcebergTables.CommittedNothing);
            tables.Explain("read", fault, default)!.Message.Should().NotContain("committed");
        }
    }

    /// <summary>A sample answers as the run does, from the catalog alone: it creates no table and refuses the column the run refuses.</summary>
    [Fact]
    public async Task A_Sample_Creates_Nothing_And_Refuses_What_The_Run_Refuses()
    {
        string[] first = ["-i", "generate:3", "--fake", "id:random.number", "-o", "iceberg:sales.orders", "--iceberg-catalog", _lake, "--no-stats"];
        (await PipeRun.RunAsync([.. first, "--dry-run", "2"])).Code.Should().Be(0);
        Directory.Exists(_lake).Should().BeFalse();

        (await PipeRun.RunAsync(first)).Code.Should().Be(0);
        string[] other = ["-i", "duck::memory:", "--query", "SELECT 1 AS other", "-o", "iceberg:sales.orders", "--iceberg-catalog", _lake, "--no-stats"];
        foreach (var args in new[] { other, [.. other, "--dry-run", "2"] })
        {
            var (code, output) = await PipeRun.RunAsync(args);
            code.Should().Be(1);
            output.Should().Contain("'other'").And.Contain("which the table lacks");
        }
        Load(_lake, "sales.orders").Metadata.Snapshots.Should().ContainSingle();
    }
}
