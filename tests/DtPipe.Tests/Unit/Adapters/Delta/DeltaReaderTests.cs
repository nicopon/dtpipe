using System.Globalization;
using System.Text;
using AwesomeAssertions;
using DeltaLake;
using DeltaLake.Tests;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using DtPipe.Adapters.Delta;
using Xunit;
using DtPipe.Tests.Helpers;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// The native reader over the tables real engines wrote: each is read row by row against the content the script that
/// wrote it holds, as the version asked for, whatever the log's shape (checkpoints, deletion vectors, column mapping,
/// partitions).
/// </summary>
public sealed class DeltaReaderTests
{
    internal static async Task<List<string>> RowsAsync(IDeltaStore store, long? version = null)
    {
        await using var reader = new DeltaStreamReader(store, version);
        await reader.OpenAsync(TestContext.Current.CancellationToken);
        var rows = new List<string>();
        await foreach (var batch in reader.ReadAsRowsAsync(7, TestContext.Current.CancellationToken))
        {
            foreach (var row in batch.ToArray()) rows.Add(string.Join("|", row.Select(Spell)));
        }
        return rows;
    }

    private static Task<List<string>> RowsAsync(string table, long? version = null) => RowsAsync(DeltaFixtures.Store(table), version);

    private static string Spell(object? value) => value switch
    {
        null => "null",
        byte[] bytes => Convert.ToHexString(bytes),
        DateTimeOffset instant => instant.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.ffffffZ", CultureInfo.InvariantCulture),
        DateTime wall => wall.Kind + wall.ToString(":yyyy-MM-ddTHH:mm:ss.ffffff", CultureInfo.InvariantCulture),
        DateOnly day => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        System.Collections.IEnumerable list and not string => "[" + string.Join(",", list.Cast<object?>().Select(Spell)) + "]",
        IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
        _ => value.ToString()!
    };

    [Fact]
    public async Task A_Table_Of_Every_Accepted_Type_Reads_As_Its_Script_Wrote_It()
    {
        var rows = await RowsAsync("simple");

        rows.Should().Equal(
            "True|1|300|1|10000000000|1.5|3.25|12.34|alpha|0001|2024-02-29|2024-02-29T12:30:00.000000Z|[1,2]",
            "False|-2|-300|2|-1|-0.25|10000000000|-0.01|beta||1970-01-01|1970-01-01T00:00:00.000000Z|[]",
            "null|null|null|3|null|null|null|null|null|null|null|null|null");
    }

    [Fact]
    public async Task A_Table_With_A_Checkpoint_And_A_Delete_After_It_Reads_The_Rows_It_Holds()
    {
        var rows = await RowsAsync("checkpointed");

        var expected = Enumerable.Range(0, 10).Where(b => b != 3)
            .SelectMany(b => Enumerable.Range(0, 5).Select(i => $"{b * 10 + i}|{b}"))
            .Concat(["100|10", "101|10"]);
        rows.Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task A_Table_With_A_Multipart_Checkpoint_Reads_Every_Part()
        => (await RowsAsync("multipart_checkpoint")).Should().BeEquivalentTo("1", "2", "3", "4");

    /// <summary>The checkpoint at version 3 holds the first deletion vector, the commit of version 4 the second.</summary>
    [Fact]
    public async Task A_Deletion_Vector_Removes_Its_Rows_Whichever_Version_Holds_It()
    {
        (await RowsAsync("deletion_vectors")).Should().Equal("1|a", "3|c", "6|f", "7|g", "8|h");
        (await RowsAsync("deletion_vectors", 3)).Should().Equal("1|a", "3|c", "4|d", "5|e", "6|f", "7|g", "8|h");
        (await RowsAsync("deletion_vectors", 2)).Should().Equal("1|a", "2|b", "3|c", "4|d", "5|e", "6|f", "7|g", "8|h");
    }

    [Fact]
    public async Task Column_Mapping_By_Name_Reads_The_Logical_Names()
    {
        await using var reader = new DeltaStreamReader(DeltaFixtures.Store("column_mapping"), null);
        await reader.OpenAsync(TestContext.Current.CancellationToken);

        reader.Columns!.Select(c => c.Name).Should().Equal("id", "display name");
        (await RowsAsync("column_mapping")).Should().Equal("1|x", "2|y");
    }

    [Fact]
    public async Task A_Partition_Column_Takes_Its_Value_From_The_Log_Null_Included()
        => (await RowsAsync("partitioned")).Should().BeEquivalentTo("1|north", "2|south east", "3|south east", "4|null", "5|south east");

    [Fact]
    public async Task A_Wall_Clock_Reads_As_One_With_No_Zone()
        => (await RowsAsync("timestamp_ntz")).Should().Equal("1|Unspecified:2024-03-31T02:30:00.000000", "2|null");

    [Theory]
    [InlineData("append_only", "1", "2")]
    [InlineData("check_constraint", "1|10")]
    [InlineData("generated_column", "1|2", "2|4")]
    [InlineData("change_data_feed", "1|done", "2|new")]
    public async Task A_Feature_Only_A_Writer_Honors_Does_Not_Refuse_A_Read(string table, params string[] expected)
        => (await RowsAsync(table)).Should().BeEquivalentTo(expected);

    [Theory]
    [InlineData(0, 5)]
    [InlineData(5, 30)]
    [InlineData(9, 50)]
    [InlineData(10, 52)]
    [InlineData(11, 47)]
    public async Task A_Version_Reads_The_Table_As_It_Left_It(int version, int rows)
        => (await RowsAsync("checkpointed", version)).Should().HaveCount(rows);

    [Theory]
    [InlineData(12, "does not exist: the table is at version 11")]
    [InlineData(-1, "is no version")]
    public async Task A_Version_The_Table_Never_Had_Is_Refused_Naming_It(int version, string why)
    {
        var read = () => RowsAsync("checkpointed", version);

        (await read.Should().ThrowAsync<Exception>()).Which.Message.Should().Contain(why);
    }

    [Fact]
    public async Task A_Version_Whose_Log_Was_Cleaned_Up_Is_Refused_Naming_It()
    {
        var root = Directory.CreateTempSubdirectory("dtpipe-delta-read-").FullName;
        try
        {
            var table = DeltaFixtures.CopyTo("checkpointed", root);
            for (var old = 0; old <= 8; old++) File.Delete(Path.Combine(table, "_delta_log", $"{old:D20}.json"));

            var read = () => RowsAsync(new LocalDeltaStore(table), 4);

            (await read.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should().Contain("Version 4").And.Contain("is not there");
            (await RowsAsync(new LocalDeltaStore(table))).Should().HaveCount(47);
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public async Task A_Read_Writes_Nothing_Under_The_Table()
    {
        var root = Directory.CreateTempSubdirectory("dtpipe-delta-read-").FullName;
        try
        {
            var table = DeltaFixtures.CopyTo("deletion_vectors", root);
            string[] Files() => Directory.GetFiles(table, "*", SearchOption.AllDirectories).Select(f => f + new FileInfo(f).Length).Order().ToArray();
            var before = Files();

            await RowsAsync(new LocalDeltaStore(table));

            Files().Should().Equal(before);
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public async Task A_V2_Checkpoint_Reads_The_Files_Its_Sidecar_Holds()
        => (await RowsAsync("v2_checkpoint")).Should().BeEquivalentTo("1", "2");

    /// <summary>A log no engine leaves behind: a protocol that names a feature, over a table with one column.</summary>
    /// <summary>A table of columns <c>ts</c>, <c>moments</c> and <c>b</c> whose one data file is the batch, written as it is.</summary>
    private static async Task<string> TableOfAFileAsync(string parent, RecordBatch file)
    {
        var table = Path.Combine(parent, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(table, "_delta_log"));
        string[] fields =
        [
            """{"name":"ts","type":"timestamp","nullable":true,"metadata":{}}""",
            """{"name":"moments","type":{"type":"array","elementType":"timestamp","containsNull":true},"nullable":true,"metadata":{}}""",
            """{"name":"b","type":"binary","nullable":true,"metadata":{}}""",
        ];
        var schema = System.Text.Json.JsonSerializer.Serialize("""{"type":"struct","fields":[""" + string.Join(",", fields) + "]}");
        var data = Path.Combine(table, "part-0.parquet");
        await ParquetFixtures.FromEngineeredWoodAsync(data, file);
        File.WriteAllText(Path.Combine(table, "_delta_log", "00000000000000000000.json"),
            """{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}""" + "\n"
            + """{"metaData":{"id":"t","format":{"provider":"parquet","options":{}},"schemaString":""" + schema + ""","partitionColumns":[],"configuration":{}}}""" + "\n"
            + """{"add":{"path":"part-0.parquet","partitionValues":{},"size":""" + new FileInfo(data).Length + ""","modificationTime":0,"dataChange":true}}""" + "\n");
        return table;
    }

    private static RecordBatch FileOf(TimeUnit unit)
    {
        var moment = new TimestampType(unit, "UTC");
        var instant = DateTimeOffset.Parse("2024-01-02T03:04:05.123Z", CultureInfo.InvariantCulture);
        var elements = new TimestampArray.Builder(moment).Append(instant).AppendNull().Build();
        var list = new ListArray(new ListType(moment), 2, new ArrowBuffer.Builder<int>().Append(0).Append(2).Append(2).Build(), elements,
            new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build(), nullCount: 1);
        var schema = new Schema(
        [
            new Field("ts", moment, true),
            new Field("moments", new ListType(moment), true),
            new Field("b", new FixedSizeBinaryType(4), true),
        ], null);
        return new RecordBatch(schema,
        [
            new TimestampArray.Builder(moment).Append(instant).AppendNull().Build(),
            list,
            new FixedSizeBinaryArray(new ArrayData(new FixedSizeBinaryType(4), 2, 1, 0,
                [new ArrowBuffer.BitmapBuilder().Append(true).Append(false).Build(), new ArrowBuffer(new byte[] { 1, 2, 3, 4, 0, 0, 0, 0 })])),
        ], 2);
    }

    /// <summary>The table's column is the field of the batch, whatever unit or width the file stores it in.</summary>
    [Fact]
    public async Task A_Data_File_In_Another_Unit_Or_Width_Reads_As_The_Tables_Column()
    {
        var root = Directory.CreateTempSubdirectory("dtpipe-delta-read-").FullName;
        try
        {
            using var file = FileOf(TimeUnit.Millisecond);
            var table = await TableOfAFileAsync(root, file);
            await using var reader = new DeltaStreamReader(new LocalDeltaStore(table), null);
            await reader.OpenAsync(TestContext.Current.CancellationToken);

            var rows = new List<string>();
            await foreach (var batch in reader.ReadRecordBatchesAsync(TestContext.Current.CancellationToken))
            {
                using (batch)
                {
                    batch.Column(0).Data.DataType.Should().BeEquivalentTo(new TimestampType(TimeUnit.Microsecond, "UTC"));
                    batch.Column(1).Data.DataType.Should().BeOfType<ListType>().Which.ValueDataType.Should().BeEquivalentTo(new TimestampType(TimeUnit.Microsecond, "UTC"));
                    batch.Column(2).Data.DataType.Should().BeOfType<BinaryType>();
                    for (var row = 0; row < batch.Length; row++)
                        rows.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount).Select(c =>
                            Spell(DtPipe.Core.Infrastructure.Arrow.ArrowTypeMapper.GetValueForField(batch.Column(c), batch.Schema.GetFieldByIndex(c), row)))));
                }
            }

            rows.Should().Equal("2024-01-02T03:04:05.123000Z|[2024-01-02T03:04:05.123000Z,null]|01020304", "null|null|null");
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public async Task A_Data_File_In_Nanoseconds_Is_Refused_Naming_The_File()
    {
        var root = Directory.CreateTempSubdirectory("dtpipe-delta-read-").FullName;
        try
        {
            using var file = FileOf(TimeUnit.Nanosecond);
            var table = await TableOfAFileAsync(root, file);
            await using var reader = new DeltaStreamReader(new LocalDeltaStore(table), null);
            await reader.OpenAsync(TestContext.Current.CancellationToken);

            var read = async () =>
            {
                await foreach (var batch in reader.ReadRecordBatchesAsync(TestContext.Current.CancellationToken)) batch.Dispose();
            };

            (await read.Should().ThrowAsync<NotSupportedException>()).Which.Message.Should().Contain("part-0.parquet").And.Contain("'ts'");
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    internal static string TableWithProtocol(string parent, string protocol, string configuration = "{}", string metadataExtra = "")
    {
        var table = Path.Combine(parent, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.Combine(table, "_delta_log"));
        var schema = "{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[{\\\"name\\\":\\\"id\\\",\\\"type\\\":\\\"integer\\\",\\\"nullable\\\":true,\\\"metadata\\\":{}}]}";
        File.WriteAllText(Path.Combine(table, "_delta_log", "00000000000000000000.json"), new StringBuilder()
            .AppendLine("{\"protocol\":" + protocol + "}")
            .AppendLine("{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":\"" + schema + "\",\"partitionColumns\":[],\"configuration\":" + configuration + metadataExtra + "}}")
            .ToString());
        return table;
    }

    [Theory]
    [InlineData("typeWidening")]
    [InlineData("variantType")]
    [InlineData("variantShredding")]
    [InlineData("catalogManaged")]
    [InlineData("aFutureFeature")]
    public async Task A_Reader_Feature_Dtpipe_Does_Not_Honor_Is_Refused_Naming_It(string feature)
    {
        var root = Directory.CreateTempSubdirectory("dtpipe-delta-read-").FullName;
        try
        {
            var table = TableWithProtocol(root, $"{{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":[\"{feature}\"],\"writerFeatures\":[\"{feature}\"]}}");
            await using var reader = new DeltaStreamReader(new LocalDeltaStore(table), null);

            var open = () => reader.OpenAsync(TestContext.Current.CancellationToken);

            var refusal = (await open.Should().ThrowAsync<DeltaFeatureRefusedException>()).Which;
            refusal.Features.Should().Equal(feature);
            refusal.Message.Should().Contain($"'{feature}'").And.Contain("delta_scan");
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public async Task Column_Mapping_By_Id_Is_Refused_Naming_It()
    {
        var root = Directory.CreateTempSubdirectory("dtpipe-delta-read-").FullName;
        try
        {
            var table = TableWithProtocol(root, "{\"minReaderVersion\":2,\"minWriterVersion\":5}", "{\"delta.columnMapping.mode\":\"id\"}");
            await using var reader = new DeltaStreamReader(new LocalDeltaStore(table), null);

            var open = () => reader.OpenAsync(TestContext.Current.CancellationToken);

            (await open.Should().ThrowAsync<DeltaFeatureRefusedException>()).Which.Message.Should().Contain("'columnMapping'").And.Contain("by column name only");
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public async Task A_Directory_With_No_Commit_Is_Not_A_Table()
    {
        var root = Directory.CreateTempSubdirectory("dtpipe-delta-read-").FullName;
        try
        {
            await using var reader = new DeltaStreamReader(new LocalDeltaStore(root), null);

            var open = () => reader.OpenAsync(TestContext.Current.CancellationToken);

            (await open.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should().Contain("holds no Delta table");
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }
}
