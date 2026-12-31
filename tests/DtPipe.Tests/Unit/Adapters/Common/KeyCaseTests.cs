using Apache.Arrow;
using Apache.Arrow.Types;
using AwesomeAssertions;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.Xml;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Common;

/// <summary>
/// A key that differs from a column by case alone is that column, in every reader whose records name their own fields: read
/// under the column's exact name only, its value was a null in code 0.
/// </summary>
public sealed class KeyCaseTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"key_case_{Guid.NewGuid():N}");

    public void Dispose() => File.Delete(_path);

    [Theory]
    [InlineData("jsonl", 1000, "")]
    [InlineData("jsonl", 1, "")]
    [InlineData("jsonl", 1000, "Id:int64")]
    [InlineData("xml", 1000, "")]
    [InlineData("xml", 1, "")]
    [InlineData("xml", 1000, "Id:int64")]
    public async Task A_Key_Of_Another_Case_Fills_The_Column(string format, int maxSample, string columnTypes)
    {
        await using var reader = Reader(format, [[("Id", "1")], [("id", "2")], [("ID", "3")]], maxSample, columnTypes);

        (await RowsAsync(reader)).Select(r => r.Single()?.ToString()).Should().Equal("1", "2", "3");
        reader.Columns!.Select(c => c.Name).Should().Equal("Id");
    }

    [Theory]
    [InlineData("jsonl", "")]
    [InlineData("jsonl", "Id:int64")]
    [InlineData("xml", "")]
    [InlineData("xml", "Id:int64")]
    public async Task A_Record_That_Holds_Both_Is_Refused_By_Their_Names(string format, string columnTypes)
    {
        await using var reader = Reader(format, [[("Id", "1")], [("Id", "1"), ("id", "2")]], 1, columnTypes);

        var read = () => RowsAsync(reader);
        (await read.Should().ThrowAsync<InvalidOperationException>()).Which.Message
            .Should().Contain("record 2").And.Contain("'Id'").And.Contain("'id'").And.Contain("--schema-load");
    }

    /// <summary>The way out of the refusal: each key is the column spelled as it is, and is read as that column's type.</summary>
    [Theory]
    [InlineData("jsonl")]
    [InlineData("xml")]
    public async Task A_Schema_That_Declares_Both_Keeps_Them_Apart(string format)
    {
        var declared = new Schema([new Field("Id", Int64Type.Default, true), new Field("id", StringType.Default, true)], null);
        await using var reader = Reader(format, [[("Id", "1"), ("id", "\"007\"")]], 1000, "", ArrowSchemaSerializer.SerializeCompact(declared));

        (await RowsAsync(reader)).Single().Should().Equal(1L, "007");

        await using var between = Reader(format, [[("ID", "1")]], 1000, "", ArrowSchemaSerializer.SerializeCompact(declared));
        var read = () => RowsAsync(between);
        (await read.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should().Contain("'ID'").And.Contain("'Id'").And.Contain("'id'");
    }

    private IStreamReader Reader(string format, (string Key, string Value)[][] records, int maxSample, string columnTypes, string schema = "")
    {
        if (format == "jsonl")
        {
            File.WriteAllLines(_path, records.Select(r => "{" + string.Join(",", r.Select(f => $"\"{f.Key}\":{f.Value}")) + "}"));
            return new JsonLStreamReader(_path, new JsonLReaderOptions { MaxSample = maxSample, ColumnTypes = columnTypes, Schema = schema });
        }

        File.WriteAllText(_path, "<l>" + string.Concat(records.Select(r =>
            "<o>" + string.Concat(r.Select(f => $"<{f.Key}>{f.Value.Trim('"')}</{f.Key}>")) + "</o>")) + "</l>");
        return new XmlStreamReader(_path, new XmlReaderOptions { Path = "//o", MaxSample = maxSample, ColumnTypes = columnTypes, Schema = schema });
    }

    private static async Task<List<object?[]>> RowsAsync(IStreamReader reader)
    {
        await reader.OpenAsync();
        var rows = new List<object?[]>();
        await foreach (var batch in reader.ReadAsRowsAsync(10)) rows.AddRange(batch.ToArray());
        return rows;
    }
}
