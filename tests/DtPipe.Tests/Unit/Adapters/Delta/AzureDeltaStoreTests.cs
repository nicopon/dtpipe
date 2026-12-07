using AwesomeAssertions;
using DtPipe.Adapters.Delta;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// What the Azure store decides without a service: which refusals of a creation mean the name is taken, and which
/// listed entries are directories.
/// </summary>
public sealed class AzureDeltaStoreTests
{
    [Theory]
    [InlineData(409, "BlobAlreadyExists", true)]
    [InlineData(409, null, true)]
    [InlineData(412, "ConditionNotMet", true)]
    [InlineData(412, null, true)]
    [InlineData(409, "PathConflict", false)]
    [InlineData(409, "ContainerBeingDeleted", false)]
    [InlineData(403, "AuthorizationFailure", false)]
    [InlineData(404, "ContainerNotFound", false)]
    [InlineData(500, null, false)]
    public void A_Refused_Creation_Is_A_Lost_Race_Only_When_A_Blob_Has_The_Name(int status, string? errorCode, bool taken)
        => AzureDeltaStore.IsNameTaken(status, errorCode).Should().Be(taken);

    [Fact]
    public void A_Listed_Entry_Is_A_Directory_Only_When_Its_Metadata_Says_So()
    {
        AzureDeltaStore.IsDirectory(new Dictionary<string, string> { ["hdi_isfolder"] = "true" }).Should().BeTrue();
        AzureDeltaStore.IsDirectory(new Dictionary<string, string> { ["hdi_isfolder"] = "True" }).Should().BeTrue();
        AzureDeltaStore.IsDirectory(new Dictionary<string, string> { ["hdi_isfolder"] = "false" }).Should().BeFalse();
        AzureDeltaStore.IsDirectory(new Dictionary<string, string> { ["owner"] = "x" }).Should().BeFalse();
        AzureDeltaStore.IsDirectory(new Dictionary<string, string>()).Should().BeFalse();
        AzureDeltaStore.IsDirectory(null).Should().BeFalse();
    }
}
