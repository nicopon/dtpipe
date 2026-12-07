using AwesomeAssertions;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Delta;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// How a location reaches the delta reader: as it reaches the writer, a local directory that holds a log is claimed
/// without a prefix, an Azure location binds the Azure options, and a location of another scheme is refused without
/// being printed.
/// </summary>
public sealed class DeltaReaderDescriptorTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-delta-reader-descriptor-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Fact]
    public void A_Directory_Holding_A_Log_Is_Claimed_And_Any_Other_Location_Is_Not()
    {
        var descriptor = new DeltaReaderDescriptor();
        var table = Path.Combine(_dir, "table.parquet");
        Directory.CreateDirectory(Path.Combine(table, "_delta_log"));
        var plain = Path.Combine(_dir, "plain");
        Directory.CreateDirectory(plain);
        var file = Path.Combine(_dir, "file.parquet");
        File.WriteAllText(file, "");

        descriptor.ComponentName.Should().Be("delta");
        descriptor.CanHandle(table).Should().BeTrue();
        descriptor.CanHandle(plain).Should().BeFalse();
        descriptor.CanHandle(file).Should().BeFalse();
        descriptor.CanHandle("abfss://fs@account.dfs.core.windows.net/Tables/sales").Should().BeFalse();
        descriptor.CanHandle("delta:" + table).Should().BeFalse("the prefix is the router's, never the provider's to read");
    }

    [Theory]
    [InlineData("az://container/sales")]
    [InlineData("delta:az://container/sales")]
    [InlineData("delta:abfss://fs@account.dfs.core.windows.net/Tables/sales")]
    public void An_Azure_Location_Binds_The_Azure_Options_Beside_Its_Own(string location)
    {
        var descriptor = new DeltaReaderDescriptor();

        descriptor.OptionTypesFor(location).Should().Equal(typeof(DeltaReaderOptions), typeof(AzureReaderOptions));
        descriptor.OptionTypesFor("delta:./lake/sales").Should().Equal(typeof(DeltaReaderOptions));
    }

    [Theory]
    [InlineData("s3://bucket/sales")]
    [InlineData("gs://user:secret@bucket/sales")]
    public void A_Location_Of_Another_Scheme_Is_Refused_Without_Being_Printed(string location)
    {
        var create = () => new DeltaReaderDescriptor().Create(location, new DeltaReaderOptions(), null!);

        var refusal = create.Should().Throw<NotSupportedException>().Which;
        refusal.Message.Should().Contain("reads from").And.NotContain(location[(location.IndexOf("://", StringComparison.Ordinal) + 3)..]);
    }

    [Fact]
    public void An_Azure_Location_Whose_Container_Carries_A_Credential_Is_Refused_Without_Being_Printed()
    {
        var create = () => new DeltaReaderDescriptor().Create("az://user:secret@container/sales", new DeltaReaderOptions(), null!);

        create.Should().Throw<InvalidOperationException>().Which.Message.Should().NotContain("secret");
    }

    [Fact]
    public void An_Azure_Location_Opens_A_Reader_Without_Calling_The_Service()
    {
        var registry = new OptionsRegistry();
        registry.Register(new AzureReaderOptions { ConnectionString = "UseDevelopmentStorage=true" });

        var reader = new DeltaReaderDescriptor().Create("az://container/sales", new DeltaReaderOptions { Version = 3 }, registry,
            new ServiceCollection().BuildServiceProvider());

        reader.Should().BeOfType<DeltaStreamReader>();
    }
}
