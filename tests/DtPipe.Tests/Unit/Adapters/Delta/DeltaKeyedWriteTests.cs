using System.Text.Json;
using AwesomeAssertions;
using Apache.Arrow;
using Apache.Arrow.Types;
using DeltaLake;
using DeltaLake.Tests;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Delta;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Xunit;
using static DtPipe.Tests.Unit.Adapters.Delta.DeltaDataWriterTests;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// Upsert, Ignore and DeleteThenInsert into a Delta table: the rows each leaves, read by the log's replay and by DuckDB
/// row by row; the files an Upsert reads and rewrites; what refuses a keyed run, before a file and while it runs; and a
/// keyed run that changes nothing or loses its version, which creates none.
/// </summary>
public sealed class DeltaKeyedWriteTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-delta-keyed-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private static readonly PipeColumnInfo[] IdLabel = [new("id", typeof(int), true), new("label", typeof(string), true)];

    private string Table(string name = "t") => Path.Combine(_dir, name);

    [Fact]
    public async Task An_Upsert_Replaces_The_Rows_Whose_Key_Matches_And_Adds_The_Others()
    {
        var table = Table();
        await AppendAsync(table, [1, "a"], [2, "b"], [3, "c"]);
        var before = (await Replay(table))!.Files.Values.Single();

        await RunAsync(table, DeltaWriteStrategy.Upsert, IdLabel, [[2, "B"], [4, "d"]]);

        var actions = Commit(table, 1);
        var info = actions[0].CommitInfo!;
        info.Operation.Should().Be("MERGE");
        info.IsBlindAppend.Should().BeFalse();
        info.OperationParameters!["predicate"].GetString().Should().Be("target.id = source.id");
        info.OperationParameters["matchedPredicates"].GetString().Should().Be("""[{"actionType":"update"}]""");
        info.OperationParameters["notMatchedPredicates"].GetString().Should().Be("""[{"actionType":"insert"}]""");
        actions.Should().NotContain(a => a.Protocol != null || a.Metadata != null);
        actions.Where(a => a.Remove != null).Select(a => a.Remove!.Path).Should().Equal(before.Path);

        var adds = actions.Where(a => a.Add != null).Select(a => a.Add!).ToList();
        var rewrite = adds.Single(a => Stat(a, "maxValues", "id") == "3");
        (Stat(rewrite, "numRecords"), Stat(rewrite, "minValues", "id")).Should().Be(("2", "1"), "a rewritten file's statistics are its own");
        (await Replay(table))!.Files.Keys.Should().BeEquivalentTo(adds.Select(a => a.Path));
        (await Rows(table)).Should().Equal("1 | a", "2 | B", "3 | c", "4 | d");
    }

    [Fact]
    public async Task An_Upsert_Replaces_Every_Row_Of_A_Key_The_Table_Holds_Twice()
    {
        var table = Table();
        await AppendAsync(table, [1, "a"], [2, "b"]);
        await AppendAsync(table, [1, "a again"]);

        await RunAsync(table, DeltaWriteStrategy.Upsert, IdLabel, [[1, "one"]]);

        Commit(table, 2).Count(a => a.Remove != null).Should().Be(2);
        (await Rows(table)).Should().Equal("1 | one", "2 | b");
    }

    [Fact]
    public async Task An_Upsert_Reads_Only_The_Files_Whose_Statistics_May_Hold_A_Key_And_Rewrites_Those_That_Do()
    {
        var table = Table();
        await AppendAsync(table, [1, "a"], [3, "c"]);
        await AppendAsync(table, [10, "j"], [12, "l"]);
        await AppendAsync(table, [20, "t"], [22, "v"]);
        var byLowest = (await Replay(table))!.Files.Values.ToDictionary(f => Stat(f, "minValues", "id"), f => f.Path);

        var store = new RecordingDeltaStore(new LocalDeltaStore(table));
        await RunAsync(table, DeltaWriteStrategy.Upsert, IdLabel, [[11, "k"], [12, "L"]], store: store);

        store.Read.Where(IsData).Distinct().Should().Equal(byLowest["10"]);
        Commit(table, 3).Where(a => a.Remove != null).Select(a => a.Remove!.Path).Should().Equal(byLowest["10"]);

        store = new RecordingDeltaStore(new LocalDeltaStore(table));
        await RunAsync(table, DeltaWriteStrategy.Upsert, IdLabel, [[2, "b"]], store: store);

        store.Read.Where(IsData).Distinct().Should().Equal([byLowest["1"]], "1 and 3 bound 2, and the file holds neither");
        Commit(table, 4).Should().NotContain(a => a.Remove != null);
        (await Rows(table)).Should().Equal("1 | a", "2 | b", "3 | c", "10 | j", "11 | k", "12 | L", "20 | t", "22 | v");
    }

    [Fact]
    public async Task A_Key_Of_Text_Is_Looked_For_In_Every_File()
    {
        var table = Table();
        await AppendAsync(table, [1, "a"]);
        await AppendAsync(table, [2, "b"]);
        await AppendAsync(table, [3, "c"]);

        var store = new RecordingDeltaStore(new LocalDeltaStore(table));
        await RunAsync(table, DeltaWriteStrategy.Upsert, IdLabel, [[4, "zz"]], key: "label", store: store);

        store.Read.Where(IsData).Distinct().Should().HaveCount(3, "a text has no bounds in the statistics");
        Commit(table, 3).Should().NotContain(a => a.Remove != null);
        (await Rows(table)).Should().Equal("1 | a", "2 | b", "3 | c", "4 | zz");
    }

    [Fact]
    public async Task A_Key_Of_Several_Columns_Matches_On_All_Of_Them()
    {
        var table = Table();
        await AppendAsync(table, [1, "a"], [1, "b"], [2, "a"]);

        await RunAsync(table, DeltaWriteStrategy.Upsert, IdLabel, [[1, "b"], [2, "b"]], key: "id, LABEL");

        Commit(table, 1)[0].CommitInfo!.OperationParameters!["predicate"].GetString()
            .Should().Be("target.id = source.id AND target.label = source.label");
        (await Rows(table, "concat(id, ' | ', label)")).Should().Equal("1 | a", "1 | b", "2 | a", "2 | b");
        DeltaFixtures.Records((await Replay(table))!).Should().Be(4);
    }

    [Fact]
    public async Task An_Ignore_Adds_Only_The_Rows_Whose_Key_The_Table_Lacks_And_Changes_None_Of_Its_Files()
    {
        var table = Table();
        await AppendAsync(table, [1, "a"], [2, "b"]);
        var before = (await Replay(table))!.Files.Keys.ToList();

        await RunAsync(table, DeltaWriteStrategy.Ignore, IdLabel, [[2, "B"], [3, "c"]]);

        var actions = Commit(table, 1);
        var info = actions[0].CommitInfo!;
        info.Operation.Should().Be("MERGE");
        info.IsBlindAppend.Should().BeFalse();
        info.OperationParameters!["matchedPredicates"].GetString().Should().Be("[]");
        actions.Should().NotContain(a => a.Remove != null);
        Stat(actions.Single(a => a.Add != null).Add!, "numRecords").Should().Be("1");
        (await Replay(table))!.Files.Keys.Should().Contain(before);
        (await Rows(table)).Should().Equal("1 | a", "2 | b", "3 | c");
        DataFiles(table).Should().HaveCount(2, "the run's own file that held key 2 is deleted once rewritten without it");
    }

    [Fact]
    public async Task An_Ignore_Whose_Every_Key_The_Table_Holds_Creates_No_Version_And_Leaves_No_File()
    {
        var table = Table();
        await AppendAsync(table, [1, "a"], [2, "b"]);

        await RunAsync(table, DeltaWriteStrategy.Ignore, IdLabel, [[1, "A"], [2, "B"]]);

        Log(table).Should().ContainSingle();
        DataFiles(table).Should().ContainSingle();
        (await Rows(table)).Should().Equal("1 | a", "2 | b");
    }

    [Fact]
    public async Task A_DeleteThenInsert_Is_A_Truncate()
    {
        var table = Table();
        await AppendAsync(table, [1, "a"]);
        await AppendAsync(table, [2, "b"]);
        var before = (await Replay(table))!.Files.Keys.ToList();

        await RunAsync(table, DeltaWriteStrategy.DeleteThenInsert, IdLabel, [[3, "c"]], key: null);

        var actions = Commit(table, 2);
        actions[0].CommitInfo!.Operation.Should().Be("WRITE");
        actions[0].CommitInfo!.OperationParameters!["mode"].GetString().Should().Be("Overwrite");
        actions.Where(a => a.Remove != null).Select(a => a.Remove!.Path).Should().BeEquivalentTo(before);
        (await Rows(table)).Should().Equal("3 | c");
    }

    [Theory]
    [InlineData(DeltaWriteStrategy.Upsert)]
    [InlineData(DeltaWriteStrategy.Ignore)]
    public async Task A_Keyed_Run_With_No_Row_Creates_No_Version_Nor_A_Table(DeltaWriteStrategy strategy)
    {
        var absent = Table("absent");
        await RunAsync(absent, strategy, IdLabel, []);
        Log(absent).Should().BeEmpty();
        DataFiles(absent).Should().BeEmpty();

        var table = Table();
        await AppendAsync(table, [1, "a"]);
        await RunAsync(table, strategy, IdLabel, []);
        Log(table).Should().ContainSingle();
        DataFiles(table).Should().ContainSingle();
    }

    [Theory]
    [InlineData(DeltaWriteStrategy.Upsert)]
    [InlineData(DeltaWriteStrategy.Ignore)]
    public async Task A_Keyed_Run_Into_An_Absent_Table_Creates_It_With_Its_Rows(DeltaWriteStrategy strategy)
    {
        var table = Table();

        await RunAsync(table, strategy, IdLabel, [[1, "a"], [2, "b"]]);

        var actions = Commit(table, 0);
        actions[0].CommitInfo!.Operation.Should().Be("MERGE");
        actions.Should().Contain(a => a.Protocol != null).And.Contain(a => a.Metadata != null);
        (await Rows(table)).Should().Equal("1 | a", "2 | b");
    }

    [Theory]
    [InlineData(DeltaWriteStrategy.Upsert)]
    [InlineData(DeltaWriteStrategy.Ignore)]
    public async Task A_Keyed_Run_Without_A_Key_Is_Refused_By_The_Gate(DeltaWriteStrategy strategy)
    {
        var refusals = await RefusalsAsync(Table(), IdLabel, strategy, key: null);

        refusals.Should().ContainSingle().Which.Should().BeEquivalentTo(new { Column = (string?)null });
        refusals[0].Reason.Should().StartWith($"--strategy {strategy} needs --key, the columns that match a row");
    }

    [Fact]
    public async Task A_Key_Column_The_Source_Or_The_Table_Lacks_Is_Refused_Naming_It()
    {
        var absent = await RefusalsAsync(Table("absent"), IdLabel, DeltaWriteStrategy.Upsert, key: "id,code");
        absent.Should().ContainSingle().Which.Column.Should().Be("code");
        absent[0].Reason.Should().Be(
            "is a column of --key, which the source lacks: id, label. Name a column of the source, or select it in --sql.");

        var table = Table();
        await AppendAsync(table, [1, "a"]);
        PipeColumnInfo[] withCode = [.. IdLabel, new("code", typeof(int), true)];
        var existing = await RefusalsAsync(table, withCode, DeltaWriteStrategy.Upsert, key: "code");
        existing.Should().ContainSingle().Which.Column.Should().Be("code");
        existing[0].Reason.Should().StartWith("the source has this column, which the table lacks");
    }

    [Fact]
    public async Task A_List_Cannot_Be_A_Key_Column()
    {
        await using var writer = Writer(new LocalDeltaStore(Table()), DeltaWriteStrategy.Upsert, "scores");
        var schema = new Schema([new Field("id", Int32Type.Default, true), new Field("scores", new ListType(Int32Type.Default), true)], null);

        var refusals = await writer.RefuseAgainstTargetAsync(schema, Ct);

        refusals.Should().ContainSingle().Which.Should().BeEquivalentTo(new TargetRefusal("scores",
            "is a list, which cannot be a column of --key. Key the rows by scalar columns."));
    }

    [Theory]
    [InlineData(DeltaWriteStrategy.Upsert, "upsert into")]
    [InlineData(DeltaWriteStrategy.Ignore, "match the keys of")]
    public async Task A_Keyed_Run_Into_A_Table_Whose_Files_Carry_Deletion_Vectors_Is_Refused_Naming_The_Feature(
        DeltaWriteStrategy strategy, string verb)
    {
        var table = DeltaFixtures.CopyTo("deletion_vectors", _dir);
        var snapshot = (await Replay(table))!;
        var marked = snapshot.Files.Values.Count(f => f.DeletionVector != null);

        var refusals = await RefusalsAsync(table, IdLabel, strategy);

        refusals.Should().ContainSingle().Which.Reason.Should().Be(
            $"dtpipe cannot {verb} this table, for 'deletionVectors': {marked} of its {snapshot.Files.Count} files carry a " +
            $"deletion vector, which an {strategy} does not apply to the table's rows it reads. Have the engine that wrote " +
            "them purge them (REORG TABLE … APPLY (PURGE) " +
            "in Spark), or replace the table's rows with --strategy Truncate.");
    }

    [Theory]
    [InlineData("append_only", "appendOnly", "--strategy Ignore adds the rows whose key it lacks.")]
    [InlineData("change_data_feed", "changeDataFeed", "--strategy Ignore adds the rows whose key it lacks, and --strategy Truncate replaces its rows.")]
    public async Task An_Upsert_Into_A_Table_That_Keeps_Its_Rows_Is_Refused_And_An_Ignore_Is_Not(string fixture, string feature, string wayOut)
    {
        var table = DeltaFixtures.CopyTo(fixture, _dir);
        var columns = DeltaColumns.ToPipeColumns((await Replay(table))!.Schema);

        var upsert = await RefusalsAsync(table, columns, DeltaWriteStrategy.Upsert);
        var ignore = await RefusalsAsync(table, columns, DeltaWriteStrategy.Ignore);

        upsert.Should().ContainSingle().Which.Reason.Should().StartWith($"dtpipe cannot rewrite rows of this table, for '{feature}'")
            .And.EndWith(wayOut);
        ignore.Should().BeEmpty();
    }

    [Fact]
    public async Task An_Ignore_Into_A_Table_Spark_Wrote_Reads_Its_Keys()
    {
        var table = DeltaFixtures.CopyTo("change_data_feed", _dir);
        var version = (await Replay(table))!.Version;
        PipeColumnInfo[] columns = [new("id", typeof(int), true), new("status", typeof(string), true)];

        await RunAsync(table, DeltaWriteStrategy.Ignore, columns, [[1, "again"], [3, "new"]]);

        Log(table).Should().Contain(Path.GetFileName(DeltaLogFile.CommitKey(version + 1)));
        (await Rows(table, "id, status")).Should().Equal("1 | done", "2 | new", "3 | new");
    }

    [Fact]
    public async Task An_Upsert_Into_A_Table_Delta_Rs_Wrote_Rewrites_The_One_File_That_Holds_The_Key()
    {
        var table = DeltaFixtures.CopyTo("checkpointed", _dir);
        var before = (await Replay(table))!;
        var holder = before.Files.Values.Single(f => Stat(f, "minValues", "id") == "50");
        PipeColumnInfo[] columns = [new("id", typeof(long), true), new("batch", typeof(int), true)];

        await RunAsync(table, DeltaWriteStrategy.Upsert, columns, [[51L, 99]]);

        Commit(table, before.Version + 1).Where(a => a.Remove != null).Select(a => a.Remove!.Path).Should().Equal(holder.Path);
        var rows = await Rows(table);
        rows.Where(r => r.EndsWith("| 5", StringComparison.Ordinal) || r.EndsWith("| 99", StringComparison.Ordinal))
            .Should().Equal("50 | 5", "51 | 99", "52 | 5", "53 | 5", "54 | 5");
        rows.Should().HaveCount((int)DeltaFixtures.Records(before));
    }

    [Fact]
    public async Task An_Upsert_Keeps_The_Wall_Clock_Of_A_Row_It_Rewrites_From_A_Table_Delta_Rs_Wrote()
    {
        var table = DeltaFixtures.CopyTo("timestamp_ntz", _dir);
        PipeColumnInfo[] columns = [new("id", typeof(int), true), new("local_at", typeof(DateTime), true)];

        await RunAsync(table, DeltaWriteStrategy.Upsert, columns, [[2, new DateTime(2024, 7, 2, 9, 0, 0)]]);

        (await Rows(table, "id, local_at::VARCHAR")).Should().Equal("1 | 2024-03-31 02:30:00", "2 | 2024-07-02 09:00:00");
    }

    [Fact]
    public async Task A_Null_In_A_Binary_Column_Of_A_Row_An_Upsert_Would_Rewrite_Is_Refused_And_Nothing_Is_Committed()
    {
        var table = DeltaFixtures.CopyTo("simple", _dir);
        var snapshot = (await Replay(table))!;
        var columns = DeltaColumns.ToPipeColumns(snapshot.Schema);
        object?[] row =
        [
            true, (sbyte)1, (short)1, 2, 1L, 1f, 1d, 1.00m, "x", new byte[] { 1 }, new DateOnly(2024, 1, 2),
            new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.Zero), new List<int> { 1 },
        ];

        var run = () => RunAsync(table, DeltaWriteStrategy.Upsert, columns, [row]);

        var refusal = (await run.Should().ThrowAsync<ColumnValueRefusedException>()).Which;
        refusal.Message.Should().Contain("'payload'").And.Contain("Data file").And.Contain("--strategy Truncate");
        (await Replay(table))!.Version.Should().Be(snapshot.Version);
        DataFiles(table).Should().HaveCount(snapshot.Files.Count);
    }

    [Fact]
    public async Task A_Null_Key_Stops_The_Run_Naming_The_Column_And_Leaves_No_File()
    {
        var table = Table();
        await AppendAsync(table, [1, "a"]);

        var run = () => RunBatchesAsync(table, DeltaWriteStrategy.Upsert, [[2, "b"]], [[3, "c"], [null, "d"]]);

        var refusal = (await run.Should().ThrowAsync<ColumnValueRefusedException>()).Which;
        refusal.Message.Should().Contain("Record 3").And.Contain("'id'")
            .And.Contain("holds a null in a column of --key, which matches no row: an Upsert needs a key in every row");
        Log(table).Should().ContainSingle();
        DataFiles(table).Should().ContainSingle();
    }

    [Theory]
    [InlineData(DeltaWriteStrategy.Upsert)]
    [InlineData(DeltaWriteStrategy.Ignore)]
    public async Task A_Key_The_Source_Gives_Twice_Stops_The_Run_Naming_The_Key(DeltaWriteStrategy strategy)
    {
        var table = Table();
        await AppendAsync(table, [1, "a"]);

        var run = () => RunBatchesAsync(table, strategy, [[1, "b"], [2, "c"]], [[1, "again"]]);

        (await run.Should().ThrowAsync<DeltaKeyRefusedException>()).Which.Message.Should().Be(
            $"Record 3 carries the key of an earlier record of the source, in --key 'id': an {strategy} takes one row per key, " +
            "since each of two would match the same rows of the table, and this run committed nothing. Keep one row per key " +
            "in --sql before the writer, as in QUALIFY row_number() OVER (PARTITION BY id) = 1.");
        Log(table).Should().ContainSingle();
        DataFiles(table).Should().ContainSingle();
    }

    [Fact]
    public async Task Keys_Past_The_Budget_Stop_The_Run_With_The_Way_Out_And_Leave_No_File()
    {
        var table = Table();
        await AppendAsync(table, [1, "a"]);
        var budget = 2 * DeltaKeyColumns.Footprint(DeltaKey.Of(1L), 1);

        var run = () => RunBatchesAsync(table, DeltaWriteStrategy.Upsert, [[1, "b"], [2, "c"]], [[3, "d"]], keyBudgetBytes: budget);

        (await run.Should().ThrowAsync<DeltaKeyRefusedException>()).Which.Message.Should().Be(
            $"The keys of the source, in --key 'id', take more than {budget} bytes by record 3, the memory an Upsert holds them in, " +
            "and this run committed nothing. Split the source into runs of fewer keys, a range of the key in --sql each, or " +
            "replace the table's rows with --strategy Truncate.");
        Log(table).Should().ContainSingle();
        DataFiles(table).Should().ContainSingle();
    }

    [Theory]
    [InlineData(DeltaWriteStrategy.Upsert, "an Upsert chose the rows it replaces from the version before it")]
    [InlineData(DeltaWriteStrategy.Ignore, "an Ignore chose the rows it leaves out from the version before it")]
    public async Task A_Keyed_Run_That_Another_Writer_Commits_Before_Fails_And_Leaves_No_File(DeltaWriteStrategy strategy, string reason)
    {
        var table = Table();
        await AppendAsync(table, [1, "a"]);

        var writer = Writer(new LocalDeltaStore(table), strategy);
        await using (writer)
        {
            (await writer.RefuseAgainstTargetAsync(ArrowSchemaFactory.Create(IdLabel), Ct)).Should().BeEmpty();
            await writer.InitializeAsync(IdLabel, Ct);
            await writer.WriteRecordBatchAsync(Batch(IdLabel, [1, "A"], [2, "b"]), Ct);
            await AppendAsync(table, [3, "c"]);

            var complete = async () => await writer.CompleteAsync(Ct);

            (await complete.Should().ThrowAsync<DeltaCommitConflictException>()).Which.Message.Should().Be(
                $"Another writer committed version 1 of the Delta table at '{table}' first, and {reason}: this run " +
                "committed nothing. Run it again.");
        }

        Log(table).Should().HaveCount(2);
        DataFiles(table).Should().HaveCount(2, "the run's files, a rewrite included, are deleted");
        (await Rows(table)).Should().Equal("1 | a", "3 | c");
    }

    [Fact]
    public async Task The_Writer_Tells_The_Engine_Its_Strategy_And_Its_Key()
    {
        await using var upsert = Writer(new LocalDeltaStore(Table()), DeltaWriteStrategy.Upsert, "id, region");
        await using var append = Writer(new LocalDeltaStore(Table()), DeltaWriteStrategy.Append, null);

        (upsert.GetWriteStrategy(), upsert.RequiresPrimaryKey()).Should().Be(("Upsert", true));
        upsert.GetRequestedPrimaryKeys().Should().Equal("id", "region");
        (append.GetWriteStrategy(), append.RequiresPrimaryKey(), append.GetRequestedPrimaryKeys()).Should().Be(("Append", false, null));
    }

    private static DeltaDataWriter Writer(IDeltaStore store, DeltaWriteStrategy strategy, string? key = "id",
        long rowGroupBytes = DeltaDataWriter.RowGroupBytes, long keyBudgetBytes = DeltaDataWriter.KeyBudgetBytes)
        => new(store, new DeltaWriterOptions { Strategy = strategy, Key = key }, rowGroupBytes, DeltaDataWriter.TargetFileBytes,
            keyBudgetBytes: keyBudgetBytes);

    private static async Task<IReadOnlyList<TargetRefusal>> RefusalsAsync(
        string table, IReadOnlyList<PipeColumnInfo> columns, DeltaWriteStrategy strategy, string? key = "id")
    {
        await using var writer = Writer(new LocalDeltaStore(table), strategy, key);
        return await writer.RefuseAgainstTargetAsync(ArrowSchemaFactory.Create(columns), Ct);
    }

    private static Task AppendAsync(string table, params object?[][] rows)
        => RunAsync(table, DeltaWriteStrategy.Append, IdLabel, rows, key: null);

    /// <summary>A run as the engine makes one: the gate asked and refusing nothing, then the rows in one batch.</summary>
    private static async Task RunAsync(
        string table, DeltaWriteStrategy strategy, IReadOnlyList<PipeColumnInfo> columns, object?[][] rows,
        string? key = "id", IDeltaStore? store = null)
    {
        await using var writer = Writer(store ?? new LocalDeltaStore(table), strategy, key);
        (await writer.RefuseAgainstTargetAsync(ArrowSchemaFactory.Create(columns), Ct)).Should().BeEmpty();
        await writer.InitializeAsync(columns, Ct);
        if (rows.Length > 0) await writer.WriteRecordBatchAsync(Batch(columns, rows), Ct);
        await writer.CompleteAsync(Ct);
    }

    /// <summary>A run of <see cref="IdLabel"/> keyed by id, one batch per list of rows, each written to a file as it comes.</summary>
    private static async Task RunBatchesAsync(
        string table, DeltaWriteStrategy strategy, object?[][] first, object?[][] second, long keyBudgetBytes = DeltaDataWriter.KeyBudgetBytes)
    {
        await using var writer = Writer(new LocalDeltaStore(table), strategy, rowGroupBytes: 1, keyBudgetBytes: keyBudgetBytes);
        (await writer.RefuseAgainstTargetAsync(ArrowSchemaFactory.Create(IdLabel), Ct)).Should().BeEmpty();
        await writer.InitializeAsync(IdLabel, Ct);
        await writer.WriteRecordBatchAsync(Batch(IdLabel, first), Ct);
        DataFiles(table).Should().HaveCount(2, "the first batch is in a file of the run, beside the table's own, before the second arrives");
        await writer.WriteRecordBatchAsync(Batch(IdLabel, second), Ct);
        await writer.CompleteAsync(Ct);
    }

    private static string[] DataFiles(string table) => DeltaDataWriterTests.Parquet(table);

    private static bool IsData(string key) => key.EndsWith(".parquet", StringComparison.Ordinal) && !key.StartsWith("_delta_log", StringComparison.Ordinal);

    /// <summary>A value of a file's statistics, as its JSON spells it.</summary>
    private static string Stat(DeltaAddFile file, string section, string? column = null)
    {
        using var stats = JsonDocument.Parse(file.Stats!);
        var value = stats.RootElement.GetProperty(section);
        return (column is null ? value : value.GetProperty(column)).GetRawText();
    }
}
