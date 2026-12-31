using Apache.Arrow;
using Apache.Arrow.Types;
using AwesomeAssertions;
using DtPipe.Adapters.JsonL;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.JsonL;

/// <summary>
/// A key one object writes twice gives two values to what holds one: the last was kept and the other lost in code 0. It stops the
/// run by its path wherever both values would be read, and passes where nothing is lost.
/// </summary>
public sealed class JsonLRepeatedKeyTests : IDisposable
{
    private const string Clean = """{"a":0,"o":{"a":0},"l":[{"a":0}]}""";

    private static readonly string Contract = ArrowSchemaSerializer.SerializeCompact(new Schema(
    [
        new Field("a", Int64Type.Default, true),
        new Field("o", new StructType([new Field("a", Int64Type.Default, true)]), true),
        new Field("l", new ListType(new Field("item", new StructType([new Field("a", Int64Type.Default, true)]), true)), true),
    ], null));

    private readonly string _path = Path.Combine(Path.GetTempPath(), $"repeated_key_{Guid.NewGuid():N}");

    public void Dispose() => File.Delete(_path);

    [Theory]
    [InlineData("""{"a":1,"a":2}""", "'a'")]
    [InlineData("""{"a":1,"a":1}""", "'a'")]
    [InlineData("""{"o":{"a":1,"a":2}}""", "'o.a'")]
    [InlineData("""{"l":[{"a":1},{"a":1,"a":2}]}""", "'l[].a'")]
    public async Task Two_Values_Are_Refused_By_The_Record_And_The_Key(string record, string key)
    {
        // Read past the sample, in the sample, under a contract and as the elements of a path.
        JsonLReaderOptions[] ways = [new() { MaxSample = 1 }, new() { MaxSample = 1000 }, new() { Schema = Contract }, new() { Path = "p" }];
        foreach (var way in ways)
        {
            await File.WriteAllTextAsync(_path,
                way.Path.Length > 0 ? $$"""{"p":[{{Clean}},{{record}}]}""" : $"{Clean}\n{record}", TestContext.Current.CancellationToken);

            var read = () => RowsAsync(way);
            (await read.Should().ThrowAsync<InvalidOperationException>()).Which.Message
                .Should().Contain(way.Path.Length > 0 ? "JSONL record 2" : "JSONL line 2").And.Contain($"key {key}").And.Contain("twice");
        }
    }

    [Fact]
    public async Task A_Column_The_Command_Line_Types_Is_Held_To_One_Value_Too()
    {
        await File.WriteAllTextAsync(_path, """{"a":1,"a":2}""", TestContext.Current.CancellationToken);

        var read = () => RowsAsync(new() { ColumnTypes = "a:int32" });
        (await read.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should().Contain("JSONL line 1").And.Contain("key 'a'");
    }

    /// <summary>Null and absent are one thing in a column, whichever comes first.</summary>
    [Theory]
    [InlineData("""{"a":1,"a":null}""")]
    [InlineData("""{"a":null,"a":1}""")]
    public async Task A_Null_Beside_A_Value_Loses_Nothing(string record)
    {
        await File.WriteAllTextAsync(_path, $$"""{"a":0,"o":{{record}}}""", TestContext.Current.CancellationToken);
        foreach (var schema in new[] { "", Contract })
        {
            var held = (await RowsAsync(new() { Schema = schema })).Single()[1];
            held.Should().BeAssignableTo<IDictionary<string, object?>>().Which["a"].Should().Be(1L);
        }

        await File.WriteAllTextAsync(_path, record, TestContext.Current.CancellationToken);
        (await RowsAsync(new())).Single().Should().Equal(1L);
    }

    [Theory]
    [InlineData("""{"b":1,"a":1,"a":2}""", "b:int64", 1L)]
    [InlineData("""{"b":1,"o":{"a":1,"a":2}}""", "b:int64", 1L)]
    [InlineData("""{"o":{"a":1,"a":2}}""", "o:string", """{"a":1,"a":2}""")]
    public async Task A_Key_No_Column_Reads_And_A_Text_That_Holds_Both_Pass(string record, string columnTypes, object expected)
    {
        await File.WriteAllTextAsync(_path, record, TestContext.Current.CancellationToken);

        (await RowsAsync(new() { ColumnTypes = columnTypes })).Single().Should().Equal(expected);
    }

    private async Task<List<object?[]>> RowsAsync(JsonLReaderOptions options)
    {
        await using var reader = new JsonLStreamReader(_path, options);
        await reader.OpenAsync(TestContext.Current.CancellationToken);
        var rows = new List<object?[]>();
        await foreach (var batch in reader.ReadAsRowsAsync(10)) rows.AddRange(batch.ToArray());
        return rows;
    }
}
