using AwesomeAssertions;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.Xml;
using DtPipe.Core.Abstractions;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Common;

/// <summary>
/// A name <c>--column-types</c> declares is one the source has, in every text reader: misspelled, it made a column of nulls
/// and the value it was meant for was left out, in code 0.
/// </summary>
public sealed class DeclaredColumnNamesTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"declared_names_{Guid.NewGuid():N}");

    public void Dispose() => File.Delete(_path);

    [Theory]
    [InlineData("csv")]
    [InlineData("jsonl")]
    [InlineData("jsonl --path")]
    [InlineData("xml")]
    public async Task A_Name_The_Source_Does_Not_Have_Is_Refused_Before_Any_Row(string format)
    {
        await using var reader = Reader(format, "id:int32,amuont:decimal", [("id", "1"), ("amount", "5")], [("id", "2"), ("amount", "6")]);

        var open = () => reader.OpenAsync();

        (await open.Should().ThrowAsync<InvalidOperationException>()).Which.Message
            .Should().Contain("--column-types").And.Contain("'amuont'").And.Contain("amount").And.Contain(_path);
    }

    [Theory]
    [InlineData("id,amount:decimal", "'id' with no type")]
    [InlineData("id:int32,:decimal", "':decimal', which names no column")]
    public void An_Entry_That_Says_Half_Of_Its_Work_Is_Refused(string columnTypes, string said)
    {
        var read = () => TextColumnTypes.Declared(columnTypes);

        read.Should().Throw<InvalidOperationException>().Which.Message.Should().Contain("--column-types").And.Contain(said);
    }

    /// <summary>A field only some records hold, or none today, loses no value: it reads as null.</summary>
    [Theory]
    [InlineData("jsonl")]
    [InlineData("jsonl --path")]
    [InlineData("xml")]
    public async Task A_Field_Some_Records_Lack_Reads_As_Null(string format)
    {
        await using (var none = Reader(format, "id:int32,note:string", [("id", "1")], [("id", "2")]))
            (await RowsAsync(none)).Should().BeEquivalentTo(new object?[][] { [1, null], [2, null] });

        await using var late = Reader(format, "id:int32,note:string", [("id", "1"), ("other", "7")], [("id", "2"), ("note", "8")], [("id", "3")]);
        (await RowsAsync(late)).Should().BeEquivalentTo(new object?[][] { [1, null], [2, "8"], [3, null] });
    }

    /// <summary>The names are looked for in the sample alone, and a sample of zero takes them as they are.</summary>
    [Theory]
    [InlineData("jsonl")]
    [InlineData("jsonl --path")]
    [InlineData("xml")]
    public async Task A_Name_Past_The_Sample_Is_Refused_With_The_Way_Out(string format)
    {
        (string, string)[][] records = [[("id", "1"), ("other", "7")], [("id", "2"), ("note", "8")]];

        await using (var bounded = Reader(format, "id:int32,note:string", 1, records))
        {
            var open = () => bounded.OpenAsync();
            (await open.Should().ThrowAsync<InvalidOperationException>()).Which.Message
                .Should().Contain("'note'").And.Contain("first 1 record").And.Contain("'other'").And.Contain("--max-sample");
        }

        await using var free = Reader(format, "id:int32,note:string", 0, records);
        (await RowsAsync(free)).Should().BeEquivalentTo(new object?[][] { [1, null], [2, "8"] });
    }

    private IStreamReader Reader(string format, string columnTypes, params (string Key, string Value)[][] records)
        => Reader(format, columnTypes, 1000, records);

    private IStreamReader Reader(string format, string columnTypes, int maxSample, (string Key, string Value)[][] records)
    {
        var objects = records.Select(r => "{" + string.Join(",", r.Select(f => $"\"{f.Key}\":{f.Value}")) + "}");
        switch (format)
        {
            case "csv":
                File.WriteAllLines(_path, [string.Join(",", records[0].Select(f => f.Key)), .. records.Select(r => string.Join(",", r.Select(f => f.Value)))]);
                return new CsvStreamReader(_path, new CsvReaderOptions { MaxSample = maxSample, ColumnTypes = columnTypes });
            case "jsonl":
                File.WriteAllLines(_path, objects);
                return new JsonLStreamReader(_path, new JsonLReaderOptions { MaxSample = maxSample, ColumnTypes = columnTypes });
            case "jsonl --path":
                File.WriteAllText(_path, $"{{\"items\":[{string.Join(",", objects)}]}}");
                return new JsonLStreamReader(_path, new JsonLReaderOptions { Path = "items", MaxSample = maxSample, ColumnTypes = columnTypes });
            default:
                File.WriteAllText(_path, "<l>" + string.Concat(records.Select(r => "<o>" + string.Concat(r.Select(f => $"<{f.Key}>{f.Value}</{f.Key}>")) + "</o>")) + "</l>");
                return new XmlStreamReader(_path, new XmlReaderOptions { Path = "//o", MaxSample = maxSample, ColumnTypes = columnTypes });
        }
    }

    private static async Task<List<object?[]>> RowsAsync(IStreamReader reader)
    {
        await reader.OpenAsync();
        var rows = new List<object?[]>();
        await foreach (var batch in reader.ReadAsRowsAsync(10)) rows.AddRange(batch.ToArray());
        return rows;
    }
}
