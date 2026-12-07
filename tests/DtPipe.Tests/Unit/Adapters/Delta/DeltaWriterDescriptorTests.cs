using AwesomeAssertions;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Delta;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// How a location reaches the delta writer: its prefix routes any location and is stripped intact, a local directory
/// that holds a log is claimed without it, and a remote location is refused without being printed.
/// </summary>
public sealed class DeltaWriterDescriptorTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-delta-descriptor-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData("delta:./lake/sales", "./lake/sales")]
    [InlineData("delta:abfss://fs@account.dfs.core.windows.net/Tables/sales", "abfss://fs@account.dfs.core.windows.net/Tables/sales")]
    [InlineData("delta:az://container/sales", "az://container/sales")]
    public void The_Prefix_Routes_Any_Location_And_Leaves_It_Intact(string raw, string location)
    {
        var selection = ComponentSelector.Select(raw, DeltaWriterDescriptor.Name);

        selection.Matched.Should().BeTrue();
        selection.Cleaned.Should().Be(location);
    }

    [Fact]
    public void A_Directory_Holding_A_Log_Is_Claimed_And_Any_Other_Location_Is_Not()
    {
        var descriptor = new DeltaWriterDescriptor();
        var table = Path.Combine(_dir, "table");
        Directory.CreateDirectory(Path.Combine(table, "_delta_log"));
        var plain = Path.Combine(_dir, "plain");
        Directory.CreateDirectory(plain);

        descriptor.CanHandle(table).Should().BeTrue();
        descriptor.CanHandle(plain).Should().BeFalse("a directory without a log is no table yet");
        descriptor.CanHandle(Path.Combine(_dir, "absent")).Should().BeFalse();
        descriptor.CanHandle("abfss://fs@account.dfs.core.windows.net/Tables/sales").Should().BeFalse();
        descriptor.CanHandle("delta:" + table).Should().BeFalse("the prefix is the router's, never the provider's to read");
    }

    [Theory]
    [InlineData("s3://bucket/sales")]
    [InlineData("gs://user:secret@bucket/sales")]
    public void A_Location_Of_Another_Scheme_Is_Refused_Without_Being_Printed(string location)
    {
        var create = () => new DeltaWriterDescriptor().Create(location, new DeltaWriterOptions(), null!);

        var refusal = create.Should().Throw<NotSupportedException>().Which;
        refusal.Message.Should().Contain("not supported yet").And.NotContain(location[(location.IndexOf("://", StringComparison.Ordinal) + 3)..]);
    }

    [Theory]
    [InlineData("az://user:secret@container/sales")]
    [InlineData("azure://key:secret@container/sales")]
    public void An_Azure_Location_Whose_Container_Carries_A_Credential_Is_Refused_Without_Being_Printed(string location)
    {
        var create = () => new DeltaWriterDescriptor().Create(location, new DeltaWriterOptions(), null!);

        create.Should().Throw<InvalidOperationException>().Which.Message.Should().NotContain("secret");
    }

    [Fact]
    public void An_Azure_Location_Never_Reads_As_A_Pattern()
    {
        var create = () => new DeltaWriterDescriptor().Create("az://container/sales/*", new DeltaWriterOptions(), null!);

        create.Should().Throw<NotSupportedException>().Which.Message.Should().Contain("never a pattern");
    }

    [Theory]
    [InlineData("az://container/sales")]
    [InlineData("azure://container/sales")]
    [InlineData("abfss://fs@account.dfs.core.windows.net/Tables/sales")]
    [InlineData("delta:az://container/sales")]
    [InlineData("delta:abfss://fs@account.dfs.core.windows.net/Tables/sales")]
    public void An_Azure_Location_Binds_The_Azure_Options_Beside_Its_Own(string location)
    {
        var descriptor = new DeltaWriterDescriptor();

        descriptor.OptionTypesFor(location).Should().Equal(typeof(DeltaWriterOptions), typeof(AzureWriterOptions));
        descriptor.OptionTypesFor("delta:./lake/sales").Should().Equal(typeof(DeltaWriterOptions));
        descriptor.OptionTypesFor("./lake/sales").Should().Equal(typeof(DeltaWriterOptions));
        descriptor.AllOptionTypes.Should().Contain(typeof(AzureWriterOptions));
    }

    [Fact]
    public void An_Azure_Location_Opens_A_Writer_Without_Calling_The_Service()
    {
        var registry = new OptionsRegistry();
        registry.Register(new AzureWriterOptions { ConnectionString = "UseDevelopmentStorage=true" });

        var writer = new DeltaWriterDescriptor().Create("az://container/sales", new DeltaWriterOptions(), registry, new ServiceCollection().BuildServiceProvider());

        writer.Should().BeOfType<DeltaDataWriter>();
    }
}
