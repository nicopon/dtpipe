using System.Text;
using System.Text.Json.Nodes;
using AwesomeAssertions;
using DtPipe.Adapters.Delta;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>The JSON of the log, the names of its files and the paths its actions name.</summary>
public sealed class DeltaLogJsonTests
{
    public static TheoryData<string> CommitFiles => new(
        Directory.EnumerateFiles(DeltaFixtures.PathOf(""), "*.json", SearchOption.AllDirectories)
            .Where(f => DeltaLogFile.Parse("_delta_log/" + Path.GetFileName(f)) is { Kind: DeltaLogFileKind.Commit })
            .Select(f => Path.GetRelativePath(DeltaFixtures.PathOf(""), f).Replace('\\', '/'))
            .Order(StringComparer.Ordinal));

    [Theory]
    [MemberData(nameof(CommitFiles))]
    public void An_Engine_Written_Action_Writes_Back_With_Every_Field_It_Holds(string commit)
    {
        var lines = File.ReadAllText(Path.Combine(DeltaFixtures.PathOf(""), commit)).Split('\n', StringSplitOptions.RemoveEmptyEntries);

        var actions = DeltaLogJson.ReadActions(Encoding.UTF8.GetBytes(string.Join('\n', lines)), commit);
        var written = Encoding.UTF8.GetString(DeltaLogJson.WriteActions(actions)).Split('\n', StringSplitOptions.RemoveEmptyEntries);

        written.Should().HaveCount(lines.Length);
        for (var i = 0; i < lines.Length; i++)
            JsonNode.DeepEquals(WithoutNulls(JsonNode.Parse(written[i])), WithoutNulls(JsonNode.Parse(lines[i]))).Should().BeTrue(written[i]);
    }

    [Fact]
    public void A_Commit_Ends_Each_Line_With_A_Newline()
    {
        var bytes = DeltaLogJson.WriteActions([new DeltaAction { Transaction = new DeltaTransaction { AppId = "a", Version = 1 } }, new DeltaAction { Protocol = new DeltaProtocol { MinReaderVersion = 1, MinWriterVersion = 2 } }]);

        Encoding.UTF8.GetString(bytes).Should().Be("""{"txn":{"appId":"a","version":1}}""" + "\n" + """{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}""" + "\n");
    }

    [Fact]
    public void An_Unknown_Action_Or_Field_Is_Ignored_And_A_Last_Line_May_Lack_Its_Newline()
    {
        var actions = DeltaLogJson.ReadActions(
            "{\"futureAction\":{\"x\":1}}\r\n{\"add\":{\"path\":\"a.parquet\",\"partitionValues\":{},\"size\":1,\"modificationTime\":2,\"dataChange\":true,\"futureField\":[1]}}"u8,
            "commit");

        actions.Should().HaveCount(2);
        actions[0].Add.Should().BeNull();
        actions[1].Add!.Path.Should().Be("a.parquet");
    }

    [Fact]
    public void A_Version_Beyond_An_Int_Reads_As_A_Long()
        => DeltaLogJson.ReadActions("""{"txn":{"appId":"a","version":5000000000}}"""u8, "commit")[0].Transaction!.Version.Should().Be(5_000_000_000);

    [Theory]
    [InlineData("{\"add\":{\"path\":1}}")]
    [InlineData("[]")]
    [InlineData("null")]
    public void A_Line_That_Is_Not_An_Action_Is_Refused_With_Its_Place(string line)
    {
        var read = () => DeltaLogJson.ReadActions(Encoding.UTF8.GetBytes("{\"txn\":{\"appId\":\"a\",\"version\":1}}\n" + line), "_delta_log/x.json");

        read.Should().Throw<InvalidDataException>().WithMessage("Delta log file '_delta_log/x.json', line 2:*");
    }

    [Theory]
    [InlineData("""{"version":12,"size":40,"parts":3}""", 12L, 3)]
    [InlineData("""{"version":12,"size":40,"sizeInBytes":1,"checksum":"x","v2Checkpoint":{"path":"p"}}""", 12L, null)]
    public void Last_Checkpoint_Reads_Its_Version_And_Parts(string json, long version, int? parts)
    {
        var hint = DeltaLogJson.ReadLastCheckpoint(Encoding.UTF8.GetBytes(json));

        hint!.Version.Should().Be(version);
        hint.Parts.Should().Be(parts);
    }

    [Theory]
    [InlineData("""{"version":12,"si""")]
    [InlineData("")]
    public void A_Half_Written_Last_Checkpoint_Is_No_Hint(string json)
        => DeltaLogJson.ReadLastCheckpoint(Encoding.UTF8.GetBytes(json)).Should().BeNull();

    [Theory]
    [InlineData("_delta_log/00000000000000000000.json", "Commit", 0L, 0, 0)]
    [InlineData("_delta_log/00000000000005000000.json", "Commit", 5_000_000L, 0, 0)]
    [InlineData("_delta_log/00000000000000000010.checkpoint.parquet", "ClassicCheckpoint", 10L, 0, 0)]
    [InlineData("_delta_log/00000000000000000003.checkpoint.0000000002.0000000003.parquet", "CheckpointPart", 3L, 2, 3)]
    [InlineData("_delta_log/00000000000000000002.checkpoint.04914183-43fb-478c-963c-b1fd6f95449b.json", "UuidCheckpoint", 2L, 0, 0)]
    [InlineData("_delta_log/00000000000000000002.checkpoint.04914183-43FB-478c-963c-b1fd6f95449b.parquet", "UuidCheckpoint", 2L, 0, 0)]
    public void A_Log_File_Name_Gives_Its_Kind_And_Version(string key, string kind, long version, int part, int parts)
        => DeltaLogFile.Parse(key).Should().Be(new DeltaLogFile(key, version, Enum.Parse<DeltaLogFileKind>(kind), part, parts));

    [Theory]
    [InlineData("_delta_log/00000000000000000000.crc")]
    [InlineData("_delta_log/00000000000000000000.00000000000000000003.compacted.json")]
    [InlineData("_delta_log/_last_checkpoint")]
    [InlineData("_delta_log/_sidecars/00000000000000000002.checkpoint.0000000001.0000000001.63c87cb3-9510-4446-a450-41f97e30f59d.parquet")]
    [InlineData("_delta_log/_staged_commits/00000000000000000001.3a0d65cd-4056-49b8-937b-95f9e3ee90e5.json")]
    [InlineData("_delta_log/_commits/00000000000000000001.json")]
    [InlineData("_delta_log/0000000000000000000.json")]
    [InlineData("_delta_log/99999999999999999999.json")]
    [InlineData("_delta_log/00000000000000000000.json.tmp")]
    [InlineData("_delta_log/.00000000000000000000.json.crc")]
    [InlineData("_delta_log/00000000000000000003.checkpoint.0000000004.0000000003.parquet")]
    [InlineData("_delta_log/00000000000000000003.checkpoint.0000000000.0000000003.parquet")]
    [InlineData("region=x/00000000000000000000.json")]
    public void Any_Other_Name_Is_No_Log_File(string key) => DeltaLogFile.Parse(key).Should().BeNull();

    [Fact]
    public void A_Version_Is_Spelled_On_Twenty_Digits()
    {
        DeltaLogFile.CommitKey(5_000_000_000).Should().Be("_delta_log/00000000005000000000.json");
        DeltaLogFile.VersionPrefix(long.MaxValue).Should().Be("_delta_log/09223372036854775807");
    }

    [Theory]
    [InlineData("region=south%2520east/part-0.parquet", "region=south%20east/part-0.parquet")]
    [InlineData("region=south%20east/part-0.parquet", "region=south east/part-0.parquet")]
    [InlineData("part-0.parquet", "part-0.parquet")]
    [InlineData("d=%C3%A9t%C3%A9/x.parquet", "d=été/x.parquet")]
    public void A_Relative_Path_Decodes_Once(string path, string key)
        => DeltaFilePath.RelativeKey(path).Should().Be(key);

    [Theory]
    [InlineData("s3://bucket/table/part-0.parquet")]
    [InlineData("file:///data/table/part-0.parquet")]
    [InlineData("abfss://container@account.dfs.core.windows.net/table/part-0.parquet")]
    public void An_Absolute_Path_Is_No_Key_Of_The_Store(string path)
    {
        DeltaFilePath.IsAbsolute(path).Should().BeTrue();
        DeltaFilePath.RelativeKey(path).Should().BeNull();
    }

    /// <summary>The fields whose value is a map, where a null is a value (a null partition) and stays.</summary>
    private static readonly HashSet<string> Maps = ["partitionValues", "configuration", "tags", "options"];

    /// <summary>The model writes no null field; an engine writes some (<c>"tags": null</c>).</summary>
    private static JsonNode? WithoutNulls(JsonNode? node, bool inMap = false)
    {
        if (node is JsonObject obj)
        {
            foreach (var (name, value) in obj.ToList())
            {
                if (value is null && !inMap) obj.Remove(name);
                else WithoutNulls(value, Maps.Contains(name));
            }
        }
        else if (node is JsonArray array)
        {
            foreach (var item in array) WithoutNulls(item);
        }
        return node;
    }
}
