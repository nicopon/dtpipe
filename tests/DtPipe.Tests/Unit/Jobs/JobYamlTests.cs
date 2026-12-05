using DtPipe.Jobs;
using Xunit;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Tests.Unit.Jobs;

public sealed class JobYamlTests
{
    private static YamlMappingNode Branch() =>
        new() { { "users", new YamlMappingNode { { "input", "brick:a/users" } } } };

    [Theory]
    [InlineData("\n")]
    [InlineData("\r\n")]
    public void A_Branch_Is_Written_Without_The_End_Marker_Under_Any_Line_Break(string newLine)
    {
        var text = JobYaml.Serialize(Branch(), newLine);

        Assert.Equal($"users:{newLine}  input: brick:a/users{newLine}", text);
    }

    [Fact]
    public void The_Default_Line_Break_Is_LF_Whatever_The_Host()
    {
        Assert.Equal("users:\n  input: brick:a/users\n", JobYaml.Serialize(Branch()));
    }
}
