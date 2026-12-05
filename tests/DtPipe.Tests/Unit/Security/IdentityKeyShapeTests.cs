using System.Text.RegularExpressions;
using DtPipe.Core.Security;
using DtPipe.Jobs.Coordinator;
using Xunit;

namespace DtPipe.Tests.Unit.Security;

/// <summary>
/// Core holds its own copy of an identity key's shape, since it cannot reference <c>DtPipe.Jobs</c>, where the distributed
/// family reads the shape from. A key the coordinator makes must be masked by both, so a change of format breaks here.
/// </summary>
public class IdentityKeyShapeTests
{
    [Theory]
    [InlineData("node-a")]
    [InlineData("a")]
    [InlineData("edge-01-eu")]
    public void A_Key_Made_By_NewKey_Is_Masked_By_The_Sanitizer_And_Found_By_The_Shared_Shape(string clientId)
    {
        var key = CoordinatorApi.NewKey(clientId);
        var secret = key[^CoordinatorApi.KeySecretLength..];

        Assert.DoesNotContain(secret, ConnectionStringSanitizer.Redact("Description=" + key));
        Assert.DoesNotContain(secret, ConnectionStringSanitizer.Sanitize($"note: {key} seen"));
        Assert.True(ConnectionStringSanitizer.CarriesLiteralSecret(key));

        var found = Regex.Match($"keyed{key}", CoordinatorApi.KeyShape);
        Assert.True(found.Success);
        Assert.EndsWith(key, found.Value);
    }
}
