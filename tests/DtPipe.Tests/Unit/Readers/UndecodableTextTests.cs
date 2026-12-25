using System.Text;
using Apache.Arrow;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.Xml;
using DtPipe.Core.Abstractions;
using Xunit;

namespace DtPipe.Tests.Unit.Readers;

/// <summary>
/// A byte the encoding does not decode stops every text reader, naming the line and the option that says the encoding: a
/// decoder left to its default hands on U+FFFD, a wrong value with exit code 0.
/// </summary>
public class UndecodableTextTests
{
    private static readonly Encoding Latin1 = Encoding.Latin1;

    public static TheoryData<string, string> Formats => new()
    {
        { "csv", "id,name\n1,ok\n2,café\n" },
        { "jsonl", "{\"id\":1,\"name\":\"ok\"}\n{\"id\":1,\"name\":\"ok\"}\n{\"id\":2,\"name\":\"café\"}\n" },
        { "json", "{\"rows\":[\n{\"id\":1,\"name\":\"ok\"},\n{\"id\":2,\"name\":\"café\"}]}" },
        { "xml", "<r>\n<row><id>1</id><name>ok</name></row>\n<row><id>2</id><name>café</name></row>\n</r>" },
    };

    private static IStreamReader Reader(string format, string path, string encoding) => format switch
    {
        "csv" => new CsvStreamReader(path, new CsvReaderOptions { Encoding = encoding, AutoColumnTypes = true, MaxSample = 100 }),
        "jsonl" => new JsonLStreamReader(path, new JsonLReaderOptions { Encoding = encoding }),
        "json" => new JsonLStreamReader(path, new JsonLReaderOptions { Encoding = encoding, Path = "rows" }),
        _ => new XmlStreamReader(path, new XmlReaderOptions { Encoding = encoding, Path = "r/row" }),
    };

    private static async Task<List<string?>> NamesAsync(string format, byte[] content, string encoding)
    {
        var path = Path.Combine(Path.GetTempPath(), $"undecodable_{Guid.NewGuid():N}.{format}");
        await File.WriteAllBytesAsync(path, content, TestContext.Current.CancellationToken);
        try
        {
            await using var reader = Reader(format, path, encoding);
            await reader.OpenAsync(TestContext.Current.CancellationToken);
            var names = new List<string?>();
            await foreach (var batch in reader.ReadRecordBatchesAsync(TestContext.Current.CancellationToken))
                using (batch)
                {
                    var column = (StringArray)batch.Column("name");
                    for (var i = 0; i < column.Length; i++) names.Add(column.GetString(i));
                }
            return names;
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public async Task A_Byte_The_Encoding_Does_Not_Decode_Is_Refused_And_The_Option_Reads_It(string format, string text)
    {
        var refusal = await Assert.ThrowsAsync<UndecodableTextException>(() => NamesAsync(format, Latin1.GetBytes(text), "UTF-8"));
        Assert.Contains("line 3 of ", refusal.Message, StringComparison.Ordinal);
        Assert.Contains("--encoding", refusal.Message, StringComparison.Ordinal);

        Assert.Equal("café", (await NamesAsync(format, Latin1.GetBytes(text), "ISO-8859-1"))[^1]);
    }

    /// <summary>
    /// A code page is an encoding like another, named by the option or by the document. ISO-8859-1 is no substitute for
    /// windows-1252: it reads the euro sign as a control character, with no fault to refuse.
    /// </summary>
    [Theory]
    [InlineData("csv", "windows-1252", "id,name\n1,3 \u0080\n")]
    [InlineData("xml", "windows-1252", "<r><row><id>1</id><name>3 \u0080</name></row></r>")]
    [InlineData("xml", "UTF-8", "<?xml version=\"1.0\" encoding=\"windows-1252\"?><r><row><id>1</id><name>3 \u0080</name></row></r>")]
    public async Task A_Code_Page_Is_Read(string format, string encoding, string text) =>
        Assert.Equal(["3 €"], await NamesAsync(format, Latin1.GetBytes(text), encoding));

    [Fact]
    public async Task A_Byte_The_Encoding_A_Document_Declares_Does_Not_Decode_Is_Refused()
    {
        var text = "<?xml version='1.0' encoding='us-ascii'?>\n<r><row><name>café</name></row></r>";
        var refusal = await Assert.ThrowsAsync<UndecodableTextException>(() => NamesAsync("xml", Latin1.GetBytes(text), "UTF-8"));

        Assert.Contains("line 2 of ", refusal.Message, StringComparison.Ordinal);
    }

    [Theory]
    [MemberData(nameof(Formats))]
    public async Task A_Replacement_Character_The_Text_Holds_Is_A_Value(string format, string text) =>
        Assert.Equal("caf\uFFFD", (await NamesAsync(format, Encoding.UTF8.GetBytes(text.Replace('é', '\uFFFD')), "UTF-8"))[^1]);

    /// <summary>
    /// The lines before the fault are handed on and the fault is placed on its own line, wherever the blocks the source
    /// delivers cut the text, a character included.
    /// </summary>
    [Theory]
    [InlineData("UTF-8", "61C3A90AC3A90A62E90A63", 3)]
    [InlineData("UTF-8", "EFBBBF61C3A90AC3A90A62E90A63", 3)]
    [InlineData("UTF-8", "61C3A90AC3A90A62C3", 3)]
    [InlineData("US-ASCII", "610A620AE9", 3)]
    [InlineData("gb18030", "610ABF353E0A39", 2)]
    [InlineData("UTF-8", "FFFE6100E9000A00E9000A00620000D80A006300", 3)]
    [InlineData("UTF-16", "6100E9000A00E9000A0062", 3)]
    public void The_Refusal_Names_The_Line_Whatever_The_Blocks(string encoding, string hex, int line)
    {
        var content = Convert.FromHexString(hex);
        for (var block = 1; block <= content.Length; block++)
        {
            using var reader = TextDecoding.Read(new BlockStream(content, block), encoding, "CSV", "x.csv");
            var read = new StringBuilder();
            var refusal = Assert.Throws<UndecodableTextException>(() =>
            {
                for (int c; (c = reader.Read()) >= 0;) read.Append((char)c);
            });

            Assert.Contains($"line {line} of x.csv", refusal.Message, StringComparison.Ordinal);
            Assert.Equal(line - 1, read.ToString().Count(c => c == '\n'));
            Assert.DoesNotContain('\uFFFD', read.ToString());
        }
    }

    private sealed class BlockStream(byte[] content, int block) : MemoryStream(content)
    {
        public override int Read(byte[] buffer, int offset, int count) => base.Read(buffer, offset, Math.Min(count, block));

        public override int Read(Span<byte> buffer) => base.Read(buffer[..Math.Min(buffer.Length, block)]);
    }
}
