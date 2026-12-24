using Apache.Arrow;
using AwesomeAssertions;
using DtPipe.Adapters.Iceberg;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using EngineeredWood.Iceberg;
using EngineeredWood.Iceberg.Expressions;
using Xunit;
using static DtPipe.Tests.Unit.Adapters.Iceberg.IcebergTestTables;
using Schema = EngineeredWood.Iceberg.Schema;
using Table = EngineeredWood.Iceberg.Table;

namespace DtPipe.Tests.Unit.Adapters.Iceberg;

/// <summary>
/// What each strategy leaves of an Iceberg table, in how many snapshots; what a run does when another writer commits
/// first or when the answer to its commit is lost; and what stops a run before it creates anything.
/// </summary>
public sealed class IcebergDataWriterTests : IDisposable
{
    private readonly string _lake = Path.Combine(Directory.CreateTempSubdirectory("dtpipe-iceberg-").FullName, "lake");

    public void Dispose()
    {
        try { Directory.Delete(Path.GetDirectoryName(_lake)!, recursive: true); } catch { /* best effort */ }
    }

    private const string Orders = "sales.orders";

    private static readonly PipeColumnInfo[] IdLabel = [new("id", typeof(int), true), new("label", typeof(string), true)];

    private Task RunAsync(IcebergWriteStrategy strategy, params object?[][] rows)
        => WriteAsync(_lake, Orders, strategy, IdLabel, rows, IcebergWritePlan.IsKeyed(strategy) ? "id" : null);

    private TableMetadata Metadata() => Load(_lake, Orders).Metadata;

    [Fact]
    public async Task Each_Strategy_Leaves_Its_Rows_In_One_Snapshot()
    {
        await RunAsync(IcebergWriteStrategy.Append, [1, "a"], [2, "b"]);
        await RunAsync(IcebergWriteStrategy.Append, [3, "c"]);
        (await RowsAsync(_lake, Orders)).Should().Equal("1 | a", "2 | b", "3 | c");

        await RunAsync(IcebergWriteStrategy.Upsert, [2, "B"], [4, "d"]);
        (await RowsAsync(_lake, Orders)).Should().Equal("1 | a", "2 | B", "3 | c", "4 | d");

        await RunAsync(IcebergWriteStrategy.Ignore, [4, "D"], [5, "e"]);
        (await RowsAsync(_lake, Orders)).Should().Equal("1 | a", "2 | B", "3 | c", "4 | d", "5 | e");

        await RunAsync(IcebergWriteStrategy.Truncate, [6, "f"]);
        (await RowsAsync(_lake, Orders)).Should().Equal("6 | f");

        await RunAsync(IcebergWriteStrategy.DeleteThenInsert, [7, "g"]);
        (await RowsAsync(_lake, Orders)).Should().Equal("7 | g");

        Metadata().Snapshots.Should().HaveCount(6);
        Metadata().Properties.Should().NotContainKey("write.parquet.row-group-size-bytes", "the size of our row groups is not the table's to keep");
    }

    /// <summary>
    /// A key of every form, a UUID and a time among the columns: a key the table holds twice is replaced once, a file no key
    /// falls in is not read into a new one, and an Ignore with nothing to add commits nothing.
    /// </summary>
    [Fact]
    public async Task A_Keyed_Run_Matches_By_Every_Column_Of_Its_Key()
    {
        var (one, two) = (new Guid("6f9619ff-8b86-d011-b42d-00c04fc964ff"), new Guid("6f9619ff-8b86-d011-b42d-00c04fc964fe"));
        PipeColumnInfo[] columns = [new("ref", typeof(Guid), true), new("place", typeof(string), true), new("ratio", typeof(double), true),
            new("at", typeof(TimeOnly), true), new("note", typeof(string), true)];
        object?[] Row(Guid id, string place, double ratio, string note) => [id, place, ratio, new TimeOnly(8, 30), note];
        Task KeyedAsync(IcebergWriteStrategy strategy, params object?[][] rows) => WriteAsync(_lake, Orders, strategy, columns, rows, "ref,place,ratio");
        async Task<IEnumerable<string>> NotesAsync() => (await RowsAsync(_lake, Orders)).Select(r => r.Split(" | ")[^1]).Order(StringComparer.Ordinal);

        await KeyedAsync(IcebergWriteStrategy.Append, Row(one, "a", 0.0, "first"), Row(one, "a", 0.0, "again"), Row(two, "a", 0.0, "kept"), Row(one, "b", double.NaN, "nan"));
        await KeyedAsync(IcebergWriteStrategy.Append, Row(one, "y", 0.0, "far"));
        var far = DataFiles(_lake, Orders).Count;

        await KeyedAsync(IcebergWriteStrategy.Upsert, Row(one, "a", -0.0, "replaced"), Row(one, "b", double.NaN, "replaced nan"), Row(two, "b", 1.5, "added"));
        (await NotesAsync()).Should().Equal("added", "far", "kept", "replaced", "replaced nan");
        DataFiles(_lake, Orders).Should().HaveCount(far + 1, "only the file whose bounds hold a key is written again");

        await KeyedAsync(IcebergWriteStrategy.Ignore, Row(one, "a", 0.0, "left out"), Row(two, "z", 0.0, "new"));
        (await NotesAsync()).Should().Equal("added", "far", "kept", "new", "replaced", "replaced nan");
        var snapshots = Metadata().Snapshots.Count;
        await KeyedAsync(IcebergWriteStrategy.Ignore, Row(two, "z", 0.0, "left out"));
        Metadata().Snapshots.Should().HaveCount(snapshots);
    }

    /// <summary>
    /// An Ignore reads its own files back, one for each batch here: one that holds a key of the table is written again without
    /// it or dropped, the others are committed as they are, and a table whose rows have ids gives the added ones theirs.
    /// </summary>
    [Fact]
    public async Task An_Ignore_Leaves_Only_The_Files_It_Commits()
    {
        var catalog = Catalog(_lake);
        await catalog.CreateNamespaceAsync(new Namespace(["sales"]));
        await catalog.CreateTableAsync(Identifier(Orders),
            new Schema(0, [new(1, "id", IcebergType.Int, false), new(2, "label", IcebergType.String, false)]),
            properties: new Dictionary<string, string>
            {
                ["format-version"] = "3", ["write.target-file-size-bytes"] = "1", ["write.parquet.row-group-size-bytes"] = "1",
            });
        await RunAsync(IcebergWriteStrategy.Append, [1, "a"], [2, "b"]);
        var before = DataFiles(_lake, Orders);

        await using (var writer = Writer(_lake, Orders, IcebergWriteStrategy.Ignore, "id"))
        {
            await writer.InitializeAsync(IdLabel);
            await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(IdLabel, [3, "ours"]));
            await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(IdLabel, [2, "ours"], [4, "ours"]));
            await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(IdLabel, [1, "ours"]));
            DataFiles(_lake, Orders).Count.Should().BeGreaterThan(before.Count, "the rows are written as they come");
            await writer.CompleteAsync();
        }

        (await RowsAsync(_lake, Orders)).Should().Equal("1 | a", "2 | b", "3 | ours", "4 | ours");
        var table = Load(_lake, Orders);
        Assert.NotNull(table.Resolver);
        var named = (await new TableScan(table.Metadata, table.Resolver).PlanFilesAsync()).Tasks;
        DataFiles(_lake, Orders).Select(Path.GetFileName).Should().BeEquivalentTo(named.Select(t => Path.GetFileName(t.File.FilePath)));
        named.Select(t => t.FirstRowId).Should().OnlyHaveUniqueItems().And.NotContainNulls();
        table.Metadata.FormatVersion.Should().Be(3);
    }

    [Fact]
    public async Task A_Run_With_No_Row_Changes_Only_What_Its_Strategy_Says()
    {
        await RunAsync(IcebergWriteStrategy.Upsert);
        await RunAsync(IcebergWriteStrategy.Ignore);
        Directory.Exists(_lake).Should().BeFalse("a keyed run with no row does nothing at all");

        await RunAsync(IcebergWriteStrategy.Append);
        Metadata().Snapshots.Should().BeEmpty("the table is created, and nothing committed to it");
        IcebergWritePlan.SparkNotice(Metadata(), Metadata().Schemas[^1].Fields).Should().BeNull("a table dtpipe creates tells Spark how to read it");
        (await RowsAsync(_lake, Orders)).Should().BeEmpty();

        await RunAsync(IcebergWriteStrategy.Append, [1, "a"]);
        await RunAsync(IcebergWriteStrategy.Append);
        Metadata().Snapshots.Should().ContainSingle();

        await RunAsync(IcebergWriteStrategy.Truncate);
        (await RowsAsync(_lake, Orders)).Should().BeEmpty();
    }

    /// <summary>The columns change, the layout goes, and the earlier snapshot still reads under its own columns.</summary>
    [Fact]
    public async Task A_Recreate_Gives_A_Partitioned_Table_The_Source_s_Columns_In_One_Commit()
    {
        var catalog = Catalog(_lake);
        await catalog.CreateNamespaceAsync(new Namespace(["sales"]));
        var created = await catalog.CreateTableAsync(Identifier(Orders),
            new Schema(0, [new(1, "id", IcebergType.Int, true), new(2, "label", IcebergType.String, false)], [1]),
            new PartitionSpec(0, [new PartitionField(1, 1000, "id_part", Transform.Identity)]),
            new SortOrder(1, [new SortField(1, Transform.Identity, SortDirection.Asc, NullOrder.NullsFirst)]),
            properties: new Dictionary<string, string> { ["owner"] = "sales" });
        await RunAsync(IcebergWriteStrategy.Append, [1, "a"], [2, "b"]);
        DataFiles(_lake, Orders).Should().HaveCount(2, "each partition has its file").And.OnlyContain(f => f.Contains("id_part="));
        var before = Metadata();
        IcebergWritePlan.SparkNotice(before, before.Schemas[^1].Fields).Should().Contain("read.parquet.vectorization.enabled");

        PipeColumnInfo[] columns = [new("label", typeof(long), true), new("seen", typeof(DateOnly), true)];
        await WriteAsync(_lake, Orders, IcebergWriteStrategy.Recreate, columns, [[7L, new DateOnly(2024, 1, 2)]]);

        var after = Metadata();
        after.TableUuid.Should().Be(created.Metadata.TableUuid);
        after.Properties.Should().Contain("owner", "sales");
        after.Snapshots.Should().HaveCount(2);
        after.PartitionSpecs.Single(s => s.SpecId == after.DefaultSpecId).Fields.Should().BeEmpty();
        after.DefaultSortOrderId.Should().Be(SortOrder.Unsorted.OrderId);
        (await RowsAsync(_lake, Orders)).Should().Equal("7 | 01/02/2024");
        (await RowsAsync(_lake, Orders, before.CurrentSnapshotId)).Should().Equal("1 | a", "2 | b");
    }

    /// <summary>
    /// Two columns of one type in the other order, and a struct whose fields have other ids: matched by the ids of the
    /// source's table, the columns would trade values and the struct would find no field.
    /// </summary>
    [Fact]
    public async Task A_Table_Copied_Into_Another_Is_Matched_By_Name()
    {
        PipeColumnInfo[] columns =
        [
            new("a", typeof(string), true), new("b", typeof(string), true),
            new(new Field("s", new Apache.Arrow.Types.StructType([new Field("x", Apache.Arrow.Types.Int32Type.Default, true)]), true)),
        ];
        var from = await SourceAsync("sales.first", columns);
        await WriteAsync(_lake, "sales.second", IcebergWriteStrategy.Append, [columns[2], columns[1], columns[0]], []);

        foreach (var strategy in new[] { IcebergWriteStrategy.Append, IcebergWriteStrategy.Upsert })
        {
            await using var writer = Writer(_lake, "sales.second", strategy, "a");
            await CopyAsync(from, writer);

            await using var reader = new IcebergStreamReader(Open(_lake, "sales.second"), null);
            await reader.OpenAsync();
            var rows = new List<object?[]>();
            await foreach (var batch in reader.ReadRecordBatchesAsync()) using (batch) rows.AddRange(TestBatchBuilder.ToRows(batch));
            rows.Should().ContainSingle().Which.Skip(1).Should().Equal("in b", "in a");
            rows[0][0].Should().BeEquivalentTo(new Dictionary<string, object?> { ["x"] = 5 });
        }

        async Task<string> SourceAsync(string table, PipeColumnInfo[] of)
        {
            var schema = new Apache.Arrow.Schema(of.Select(c => c.Field), null);
            var cells = of.Select(c => ArrowTypeMapper.CreateAppender(c.Field)).ToArray();
            object?[] row = ["in a", "in b", new Dictionary<string, object?> { ["x"] = 5 }];
            for (var i = 0; i < cells.Length; i++) cells[i].Append(row[i]);
            await using var writer = Writer(_lake, table, IcebergWriteStrategy.Append);
            await writer.InitializeAsync(of);
            await writer.WriteRecordBatchAsync(new RecordBatch(schema, cells.Select(c => c.Build()), 1));
            await writer.CompleteAsync();
            return table;
        }

        async Task CopyAsync(string table, IcebergDataWriter writer)
        {
            await using var reader = new IcebergStreamReader(Open(_lake, table), null);
            await reader.OpenAsync();
            await writer.InitializeAsync(reader.Columns!);
            await foreach (var batch in reader.ReadRecordBatchesAsync()) await writer.WriteRecordBatchAsync(batch);
            await writer.CompleteAsync();
        }
    }

    // ---- Another writer, and a lost answer ------------------------------------------------------------------------

    [Theory]
    [InlineData(IcebergWriteStrategy.Append, null)]
    [InlineData(IcebergWriteStrategy.Truncate, "a Truncate")]
    [InlineData(IcebergWriteStrategy.Recreate, "a Recreate")]
    [InlineData(IcebergWriteStrategy.Upsert, "an Upsert")]
    [InlineData(IcebergWriteStrategy.Ignore, "an Ignore")]
    public async Task A_Commit_Made_Meanwhile_Stops_Every_Run_But_An_Append(IcebergWriteStrategy strategy, string? refused)
    {
        await RunAsync(IcebergWriteStrategy.Append, [1, "a"]);

        await using (var writer = Writer(_lake, Orders, strategy, "id"))
        {
            await writer.InitializeAsync(IdLabel);
            await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(IdLabel, [1, "a"], [2, "ours"]));
            await RunAsync(IcebergWriteStrategy.Append, [2, "theirs"]);

            var complete = async () => await writer.CompleteAsync();
            if (refused is null) await complete.Should().NotThrowAsync();
            else (await complete.Should().ThrowAsync<InvalidOperationException>()).WithMessage($"*Another writer committed*{refused}*committed nothing*");
        }

        (await RowsAsync(_lake, Orders)).Should().Equal(refused is null ? ["1 | a", "1 | a", "2 | ours", "2 | theirs"] : ["1 | a", "2 | theirs"]);
        DataFiles(_lake, Orders).Should().HaveCount(refused is null ? 3 : 2, "a run the catalog refused leaves no file");
    }

    /// <summary>
    /// A Recreate that brings the table's own columns gives them no other id: the table keeps one schema however often it runs,
    /// and an Append under way adds its rows after it. One that brings another column stops that Append.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Recreate_Stops_An_Append_Only_When_It_Changes_The_Columns(bool changes)
    {
        await RunAsync(IcebergWriteStrategy.Append, [1, "a"]);

        await using (var writer = Writer(_lake, Orders, IcebergWriteStrategy.Append))
        {
            await writer.InitializeAsync(IdLabel);
            await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(IdLabel, [2, "ours"]));
            for (var i = 0; i < 2; i++)
                await WriteAsync(_lake, Orders, IcebergWriteStrategy.Recreate, changes ? [.. IdLabel, new("extra", typeof(string), true)] : IdLabel,
                    [changes ? [3, "theirs", "x"] : [3, "theirs"]]);

            var complete = async () => await writer.CompleteAsync();
            if (!changes) await complete.Should().NotThrowAsync();
            else (await complete.Should().ThrowAsync<InvalidOperationException>()).WithMessage("*changed the table's columns*committed nothing*");
        }

        (await RowsAsync(_lake, Orders)).Should().Equal(changes ? ["3 | theirs | x"] : ["2 | ours", "3 | theirs"]);
        Metadata().Schemas.Should().HaveCount(changes ? 2 : 1);
    }

    /// <summary>
    /// The commit was made and its answer lost: a snapshot names the run's files, so the run deletes none, but the one an
    /// Ignore wrote again without a row, which no snapshot can name.
    /// </summary>
    [Theory]
    [InlineData(IcebergWriteStrategy.Append)]
    [InlineData(IcebergWriteStrategy.Truncate)]
    [InlineData(IcebergWriteStrategy.Upsert)]
    [InlineData(IcebergWriteStrategy.Ignore)]
    public async Task A_Lost_Answer_To_A_Commit_Fails_The_Run_And_Keeps_Its_Files(IcebergWriteStrategy strategy)
    {
        await RunAsync(IcebergWriteStrategy.Append, [1, "a"]);

        var tables = Open(_lake, Orders);
        tables.CatalogDecorator = catalog => new LosesTheAnswer(catalog);
        await using (var writer = new IcebergDataWriter(tables, new IcebergWriterOptions { Strategy = strategy, Key = "id" }))
        {
            await writer.InitializeAsync(IdLabel);
            await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(IdLabel, [1, "ours"], [2, "ours"]));

            var complete = async () => await writer.CompleteAsync();
            (await complete.Should().ThrowAsync<InvalidOperationException>()).WithMessage("*was lost*Look at the table's snapshots*");
        }

        (await RowsAsync(_lake, Orders)).Should().Contain("2 | ours", "the snapshot the catalog holds is whole");
        if (strategy == IcebergWriteStrategy.Ignore) DataFiles(_lake, Orders).Should().HaveCount(2, "the table's file and the run's");
    }

    /// <summary>A run stopped before its end leaves no file, and a table it created empty.</summary>
    [Fact]
    public async Task A_Run_That_Does_Not_Complete_Leaves_No_File()
    {
        await using (var writer = Writer(_lake, Orders, IcebergWriteStrategy.Append))
        {
            await writer.InitializeAsync(IdLabel);
            await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(IdLabel, [1, "a"]));
        }

        Metadata().Snapshots.Should().BeEmpty();
        DataFiles(_lake, Orders).Should().BeEmpty();
    }

    // ---- What stops a run ----------------------------------------------------------------------------------------

    [Fact]
    public async Task A_Source_No_Merge_Can_Match_Stops_The_Run_Naming_The_Key()
    {
        var twice = () => RunAsync(IcebergWriteStrategy.Upsert, [1, "a"], [2, "b"], [1, "c"]);
        (await twice.Should().ThrowAsync<InvalidOperationException>()).WithMessage("Record 3 carries the key of an earlier record*'id'*");

        var none = () => RunAsync(IcebergWriteStrategy.Ignore, [1, "a"], [null, "b"]);
        (await none.Should().ThrowAsync<ColumnValueRefusedException>()).WithMessage("Record 2: column 'id'*null in a column of --key*");

        await using var small = new IcebergDataWriter(Open(_lake, Orders), new IcebergWriterOptions { Strategy = IcebergWriteStrategy.Upsert, Key = "id" }, keyBudgetBytes: 100);
        await small.InitializeAsync(IdLabel);
        var past = async () => await small.WriteRecordBatchAsync(TestBatchBuilder.FromRows(IdLabel, [1, new string('x', 1000)], [2, "b"]));
        (await past.Should().ThrowAsync<InvalidOperationException>()).WithMessage("The keys of the source, in --key 'id', take more than 100 bytes by record 2*", "a row counts for its key, however wide it is");

        Directory.Exists(_lake).Should().BeFalse("each run stopped before it created anything");
    }

    /// <summary>The rows are written as they come, so a key refused later finds files: the run deletes them and commits nothing.</summary>
    [Fact]
    public async Task A_Key_Refused_Once_Rows_Are_Written_Leaves_The_Table_As_It_Was()
    {
        await RunAsync(IcebergWriteStrategy.Append, [1, "a"]);

        await using (var writer = Writer(_lake, Orders, IcebergWriteStrategy.Upsert, "id"))
        {
            await writer.InitializeAsync(IdLabel);
            await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(IdLabel, [1, "ours"], [2, "ours"]));
            var twice = async () => await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(IdLabel, [3, "ours"], [2, "again"]));
            (await twice.Should().ThrowAsync<InvalidOperationException>()).WithMessage("Record 4 carries the key*");
        }

        (await RowsAsync(_lake, Orders)).Should().Equal("1 | a");
        Metadata().Snapshots.Should().ContainSingle();
        DataFiles(_lake, Orders).Should().ContainSingle();
    }

    [Fact]
    public async Task What_The_Table_Refuses_Is_Named_Before_Anything_Is_Written()
    {
        PipeColumnInfo[] table = [new("id", typeof(int), true), new("at", typeof(DateTime), true), new("note", typeof(string), true)];
        await WriteAsync(_lake, Orders, IcebergWriteStrategy.Append, table, []);

        PipeColumnInfo[] source = [new("id", typeof(long), true), new("at", typeof(DateTimeOffset), true), new("extra", typeof(string), true)];
        (await RefusalsAsync(IcebergWriteStrategy.Append, null, source)).Should().Equal(
            "note: the table has this column, which the source lacks",
            "extra: the source has this column, which the table lacks",
            "id: long; the table's column is int",
            "at: timestamptz; the table's column is timestamp");
        (await RefusalsAsync(IcebergWriteStrategy.Recreate, null, source)).Should().BeEmpty();

        (await RefusalsAsync(IcebergWriteStrategy.Upsert, null, table)).Should().Equal(": --strategy Upsert needs --key");
        (await RefusalsAsync(IcebergWriteStrategy.Ignore, "id,nope", table)).Should().Equal("nope: is a column of --key, which the source lacks");
        (await RefusalsAsync(IcebergWriteStrategy.Append, null, [new("a", typeof(int), true), new("A", typeof(int), true)]))
            .Should().Equal("A: differs from 'a' only by case");

        async Task<IEnumerable<string>> RefusalsAsync(IcebergWriteStrategy strategy, string? key, PipeColumnInfo[] columns)
        {
            await using var writer = Writer(_lake, Orders, strategy, key);
            var refusals = await writer.RefuseAgainstTargetAsync(ArrowSchemaFactory.Create(columns));
            return refusals.Select(r => $"{r.Column}: {r.Reason.Split([", the columns", ", which most", ". ", ", and dtpipe", ": id,"], StringSplitOptions.None)[0]}");
        }
    }

    [Fact]
    public async Task A_Null_In_A_Column_The_Table_Requires_Is_Refused_Naming_It()
    {
        var catalog = Catalog(_lake);
        await catalog.CreateNamespaceAsync(new Namespace(["sales"]));
        await catalog.CreateTableAsync(Identifier(Orders),
            new Schema(0, [new(1, "id", IcebergType.Int, true), new(2, "label", IcebergType.String, false)]));

        var run = () => RunAsync(IcebergWriteStrategy.Append, [1, "a"], [null, "b"]);
        (await run.Should().ThrowAsync<ColumnValueRefusedException>()).WithMessage("Record 2: column 'id'*holds a null*");
        DataFiles(_lake, Orders).Should().BeEmpty();
    }

    /// <summary>A catalog whose answer to a commit it made never arrives.</summary>
    private sealed class LosesTheAnswer(ICatalog catalog) : DelegatingCatalog(catalog)
    {
        protected override async Task<Table> Committed(Task<Table> commit)
        {
            var table = await commit;
            throw new CommitStateUnknownException(table.Identifier, "the connection was closed", new IOException("closed"));
        }
    }
}
