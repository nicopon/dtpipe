using AwesomeAssertions;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Iceberg;
using DtPipe.Adapters.S3;
using EngineeredWood.IO;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Iceberg;

/// <summary>Which hosts a table's metadata may name for the user's own Azure credential, or this machine's identity, to be sent to.</summary>
public sealed class IcebergStoresTests
{
    private const string Key = "c2VjcmV0LWFjY291bnQta2V5LWZvci10ZXN0cw==";

    /// <summary>A catalog that lends no key.</summary>
    private static readonly IcebergDelegation Nothing = new(new Dictionary<string, string>(), []);

    public static TheoryData<AzureWriterOptions> Signed() =>
    [
        new AzureWriterOptions { SasToken = "sv=2025-11-05&sig=hunter2" },
        new AzureWriterOptions { AccountName = "x", AccountKey = Key },
        new AzureWriterOptions(),
    ];

    [Theory]
    [MemberData(nameof(Signed))]
    public void A_Host_That_Is_Not_Azures_Is_Refused_Before_Anything_Is_Sent(AzureWriterOptions azure)
    {
        var files = new StorageResolver();
        using var stores = Stores(azure, files);

        var reach = () => stores.Reach("abfss://c@x.dfs.attacker.test/p", Nothing);

        reach.Should().Throw<InvalidOperationException>().WithMessage("*'x.dfs.attacker.test'*--azure-connection-string*").Which.Message.Should().NotContain("hunter2");
        files.Prefixes.Should().BeEmpty("a store that is not registered receives no request");
    }

    [Theory]
    [InlineData("lake.dfs.core.windows.net", true)]
    [InlineData("LAKE.DFS.CORE.WINDOWS.NET", true)]
    [InlineData("lake.z12.dfs.storage.azure.net", true)]
    [InlineData("lake.dfs.core.usgovcloudapi.net", true)]
    [InlineData("lake.dfs.core.chinacloudapi.cn", true)]
    [InlineData("onelake.dfs.fabric.microsoft.com", true)]
    [InlineData("lake.dfs.core.windows.net.attacker.test", false)]
    [InlineData("lake.dfs.attackercore.windows.net", false)]
    [InlineData("dfs.core.windows.net.dfs.attacker.test", false)]
    [InlineData("lake.dfs.azurewebsites.net", false)]
    public void Azures_Storage_Domains_Are_Reached(string host, bool reached)
    {
        var files = new StorageResolver();
        using var stores = Stores(new AzureWriterOptions { SasToken = "sig=hunter2" }, files);

        var reach = () => stores.Reach($"abfss://c@{host}/p", Nothing);

        if (reached) reach.Should().NotThrow().Which.Should().BeTrue();
        else reach.Should().Throw<InvalidOperationException>().WithMessage("*--azure-connection-string*");
        files.Prefixes.Should().HaveCount(reached ? 1 : 0);
    }

    /// <summary>A connection string says where its requests go, so the metadata's host sends them nowhere else.</summary>
    [Fact]
    public void A_Connection_String_Reaches_A_Host_Of_Its_Own()
    {
        using var stores = Stores(new AzureWriterOptions
        {
            ConnectionString = $"DefaultEndpointsProtocol=https;AccountName=x;AccountKey={Key};BlobEndpoint=https://x.blob.lake.example;"
        }, new StorageResolver());

        stores.Reach("abfss://c@x.dfs.lake.example/p", Nothing).Should().BeTrue();
    }

    private static IcebergStores Stores(AzureConnectionOptions azure, StorageResolver files)
        => new(new S3WriterOptions(), azure, endpoint => AzureBlobClientFactory.Resolve(azure, endpoint), files,
            () => throw new InvalidOperationException("No key is asked for again."), TimeProvider.System);
}
