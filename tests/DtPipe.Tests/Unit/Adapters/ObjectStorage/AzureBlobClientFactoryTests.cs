using System;
using DtPipe.Adapters.Azure;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class AzureBlobClientFactoryTests
{
    private const string SampleKey = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

    [Fact]
    public void ConnectionString_Wins_Over_Sas_SharedKey_And_Endpoint()
    {
        var opts = new AzureWriterOptions
        {
            ConnectionString = $"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey={SampleKey};BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;",
            SasToken = "sv=2022-11-02&sig=secret",
            AccountName = "otheracct",
            AccountKey = "otherkey",
            Endpoint = "https://ignored.example.com"
        };

        var resolved = AzureBlobClientFactory.Resolve(opts);

        Assert.Equal(AzureAuthMode.ConnectionString, resolved.AuthMode);
        Assert.Equal("http://127.0.0.1:10000/devstoreaccount1", resolved.ServiceClient.Uri.ToString().TrimEnd('/'));
    }

    [Fact]
    public void Sas_Wins_Over_SharedKey_And_Uses_Explicit_Endpoint()
    {
        var opts = new AzureWriterOptions
        {
            SasToken = "?sv=2022-11-02&ss=b&srt=co&sp=rw&sig=my%2Bsecret%3D",
            AccountName = "acct",
            AccountKey = SampleKey,
            Endpoint = "https://custom.blob.example.net"
        };

        var resolved = AzureBlobClientFactory.Resolve(opts);

        Assert.Equal(AzureAuthMode.Sas, resolved.AuthMode);
        Assert.Equal("https://custom.blob.example.net/", resolved.ServiceClient.Uri.ToString());
        Assert.DoesNotContain("my%2Bsecret%3D", resolved.Redact("request ?sig=my%2Bsecret%3D failed"));
        Assert.DoesNotContain("my+secret=", resolved.Redact("decoded my+secret= leaked"));
    }

    [Fact]
    public void SharedKey_Uses_AccountName_Default_Endpoint_When_Endpoint_Omitted()
    {
        var opts = new AzureWriterOptions
        {
            AccountName = "myaccount",
            AccountKey = SampleKey
        };

        var resolved = AzureBlobClientFactory.Resolve(opts);

        Assert.Equal(AzureAuthMode.SharedKey, resolved.AuthMode);
        Assert.Equal("https://myaccount.blob.core.windows.net/", resolved.ServiceClient.Uri.ToString());
    }

    [Fact]
    public void SharedKey_Honors_Endpoint_Override()
    {
        var opts = new AzureWriterOptions
        {
            AccountName = "devstoreaccount1",
            AccountKey = SampleKey,
            Endpoint = "http://127.0.0.1:10000/devstoreaccount1"
        };

        var resolved = AzureBlobClientFactory.Resolve(opts);

        Assert.Equal(AzureAuthMode.SharedKey, resolved.AuthMode);
        Assert.Equal("http://127.0.0.1:10000/devstoreaccount1", resolved.ServiceClient.Uri.ToString().TrimEnd('/'));
    }

    [Theory]
    [InlineData("https://sovereign.blob.core.usgovcloudapi.net", null, "https://sovereign.blob.core.usgovcloudapi.net/")]
    [InlineData(null, "myaccount", "https://myaccount.blob.core.windows.net/")]
    public void DefaultCredential_Uses_Endpoint_Or_AccountName(string? endpoint, string? accountName, string expectedUri)
    {
        var opts = new AzureWriterOptions
        {
            Endpoint = endpoint,
            AccountName = accountName
        };

        var resolved = AzureBlobClientFactory.Resolve(opts);

        Assert.Equal(AzureAuthMode.DefaultCredential, resolved.AuthMode);
        Assert.Equal(expectedUri, resolved.ServiceClient.Uri.ToString());
    }

    [Fact]
    public void Refuses_When_ConnectionString_Endpoint_And_AccountName_Are_All_Absent()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => AzureBlobClientFactory.Resolve(new AzureWriterOptions()));

        Assert.Contains("--azure-connection-string", ex.Message);
        Assert.Contains("--azure-endpoint", ex.Message);
        Assert.Contains("--azure-account-name", ex.Message);
    }

    [Theory]
    [InlineData("myaccount.dfs.core.windows.net", "https://myaccount.blob.core.windows.net/")]
    [InlineData("onelake.dfs.fabric.microsoft.com", "https://onelake.blob.fabric.microsoft.com/")]
    public void TranslateDfsHostToBlobServiceUri_Replaces_Dfs_Label_With_Blob(string host, string expected)
    {
        var uri = AzureBlobClientFactory.TranslateDfsHostToBlobServiceUri(host);

        Assert.Equal(expected, uri.ToString());
    }

    [Fact]
    public void TranslateDfsHostToBlobServiceUri_Refuses_Host_Without_Dfs_Label()
    {
        var ex = Assert.Throws<InvalidOperationException>(
            () => AzureBlobClientFactory.TranslateDfsHostToBlobServiceUri("myaccount.blob.core.windows.net"));

        Assert.Contains("dfs", ex.Message);
    }

    [Fact]
    public void Abfss_Uri_Combined_With_Endpoint_Option_Is_Refused()
    {
        var descriptor = new AzureWriterDescriptor();
        var options = new AzureWriterOptions { Endpoint = "https://other.blob.core.windows.net" };
        var sp = new ServiceCollection().BuildServiceProvider();

        var ex = Assert.Throws<InvalidOperationException>(
            () => descriptor.Create("abfss://fs@myaccount.dfs.core.windows.net/path/out.parquet", options, new OptionsRegistry(), sp));

        Assert.Contains("--azure-endpoint", ex.Message);
        Assert.Contains("abfss://", ex.Message);
    }
}
