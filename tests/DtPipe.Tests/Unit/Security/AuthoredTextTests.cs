using System.Text;
using DtPipe.Cli.Expressions;
using DtPipe.Cli.Studio;
using DtPipe.Configuration;
using DtPipe.Core.Expressions;
using DtPipe.Core.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Security;

/// <summary>
/// A file a person writes is read as the text it holds or refused by its name and line: decoded with U+FFFD, a filter
/// written in it finds no row, and the run succeeds.
/// </summary>
public class AuthoredTextTests
{
    public static TheoryData<string, string> Readings => new()
    {
        { "@file", "SELECT 1,\n'é'" },
        { "@file of Core", "SELECT 1,\n'é'" },
        { "--params", "a=x\nb='é'" },
        { "--job", "main:\n  input: \"csv:'é'\"\n  output: csv:o.csv\n" },
        { "studio", "main:\n  input: \"csv:'é'\"\n  output: csv:o.csv\n" },
    };

    private static async Task<string?> ReadAsync(string reading, string path) => reading switch
    {
        "@file" => await CompositeStringContentResolver.Standard(null).ResolveAsync("@" + path, TestContext.Current.CancellationToken),
        "@file of Core" => await DefaultStringContentResolver.Instance.ResolveAsync("@" + path, TestContext.Current.CancellationToken),
        "--params" => ParameterOverride.Parse("@" + path)!["b"],
        "--job" => JobFileParser.Parse(path)["main"].Input,
        _ => new StudioFolder(Path.GetDirectoryName(path)!).Read(Path.GetFileName(path)),
    };

    private static async Task<string?> ReadAsync(string reading, byte[] content)
    {
        var folder = Directory.CreateTempSubdirectory("authored-");
        try
        {
            var path = Path.Combine(folder.FullName, "written.yaml");
            await File.WriteAllBytesAsync(path, content, TestContext.Current.CancellationToken);
            return await ReadAsync(reading, path);
        }
        finally
        {
            folder.Delete(recursive: true);
        }
    }

    [Theory]
    [MemberData(nameof(Readings))]
    public async Task A_File_That_Is_Not_Utf8_Is_Refused_By_Its_Name_And_Line(string reading, string text)
    {
        var refusal = await Assert.ThrowsAnyAsync<Exception>(() => ReadAsync(reading, Encoding.Latin1.GetBytes(text)));

        Assert.Contains("Line 2 of ", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("written.yaml", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("UTF-8", refusal.Message, StringComparison.Ordinal);
    }

    [Theory]
    [MemberData(nameof(Readings))]
    public async Task A_Byte_Order_Mark_Says_The_Encoding_And_Is_No_Part_Of_The_Text(string reading, string text)
    {
        foreach (var encoding in new[] { Encoding.UTF8, Encoding.Unicode })
        {
            var read = await ReadAsync(reading, [.. encoding.GetPreamble(), .. encoding.GetBytes(text)]);

            Assert.Contains("'é'", read, StringComparison.Ordinal);
            Assert.DoesNotContain('\uFEFF', read!);
        }
    }
}
