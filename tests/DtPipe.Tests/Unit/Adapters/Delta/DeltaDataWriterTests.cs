using System.Globalization;
using System.Text.Json;
using AwesomeAssertions;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DeltaLake;
using DeltaLake.Tests;
using DtPipe.Adapters.Delta;
using DtPipe.Tests.Helpers;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DuckDB.NET.Data;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// The local Delta writer: a run creates at most one version, at its end, and a failed or cancelled run none; the
/// columns and the wall clock are judged before a file is written; runs that commit at once lose no row.
/// </summary>
public sealed class DeltaDataWriterTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-delta-writer-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    internal static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly PipeColumnInfo[] IdLabel = [new("id", typeof(int), true), new("label", typeof(string), true)];

    private static readonly PipeColumnInfo[] WallClock = [new("id", typeof(int), true), new("seen", typeof(DateTime), true)];

    private static readonly PipeColumnInfo[] Instant = [new("id", typeof(int), true), new("seen", typeof(DateTimeOffset), true)];

    private static readonly DateTime NineOClock = new(2024, 7, 2, 9, 0, 0, 123, 456, DateTimeKind.Unspecified);

    private string Table(string name = "t") => Path.Combine(_dir, name);

    [Fact]
    public async Task A_First_Run_Creates_Version_Zero_With_Its_Protocol_Its_Schema_And_Its_File()
    {
        var table = Table();

        await WriteAsync(table, IdLabel, [[1, "a"], [2, "b"], [3, null]]);

        Log(table).Should().Equal("00000000000000000000.json");
        var actions = Commit(table, 0);
        var info = actions[0].CommitInfo!;
        info.Operation.Should().Be("WRITE");
        info.IsBlindAppend.Should().BeTrue();
        info.EngineInfo.Should().StartWith("dtpipe/");
        info.OperationParameters!["mode"].GetString().Should().Be("Append");
        actions.Single(a => a.Protocol is not null).Protocol!.Should().BeEquivalentTo(new { MinReaderVersion = 1, MinWriterVersion = 2 });
        var metadata = actions.Single(a => a.Metadata is not null).Metadata!;
        metadata.PartitionColumns.Should().BeEmpty();
        DeltaSchema.Parse(metadata.SchemaString).Fields.Select(f => $"{f.Name}:{f.Type.Spell()}").Should().Equal("id:integer", "label:string");

        var add = actions.Single(a => a.Add is not null).Add!;
        add.DataChange.Should().BeTrue();
        add.Size.Should().Be(new FileInfo(Path.Combine(table, add.Path)).Length);
        using var stats = JsonDocument.Parse(add.Stats!);
        stats.RootElement.GetProperty("numRecords").GetInt64().Should().Be(3);
        stats.RootElement.GetProperty("minValues").GetProperty("id").GetInt32().Should().Be(1);
        stats.RootElement.GetProperty("maxValues").GetProperty("id").GetInt32().Should().Be(3);
        stats.RootElement.GetProperty("minValues").TryGetProperty("label", out _).Should().BeFalse("a text has no bounds");
        stats.RootElement.GetProperty("nullCount").GetProperty("label").GetInt32().Should().Be(1);

        (await Rows(table)).Should().Equal("1 | a", "2 | b", "3 | null");
    }

    [Fact]
    public async Task An_Append_Creates_The_Next_Version_With_Its_Files_Alone()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);

        await WriteAsync(table, IdLabel, [[2, "b"]]);

        Log(table).Should().Equal("00000000000000000000.json", "00000000000000000001.json");
        var actions = Commit(table, 1);
        actions.Should().OnlyContain(a => a.CommitInfo != null || a.Add != null);
        actions.Should().ContainSingle(a => a.Add != null);
        (await Rows(table)).Should().Equal("1 | a", "2 | b");
    }

    [Fact]
    public async Task A_Truncate_Removes_Every_File_In_The_Version_That_Adds_The_New_Ones()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);
        await WriteAsync(table, IdLabel, [[2, "b"]]);
        var before = (await Replay(table))!.Files.Values.ToList();

        await WriteAsync(table, IdLabel, [[3, "c"]], DeltaWriteStrategy.Truncate);

        var actions = Commit(table, 2);
        actions[0].CommitInfo!.IsBlindAppend.Should().BeFalse();
        actions[0].CommitInfo!.OperationParameters!["mode"].GetString().Should().Be("Overwrite");
        actions.Should().NotContain(a => a.Protocol != null || a.Metadata != null);
        actions.Where(a => a.Remove != null).Select(a => a.Remove!).Should().BeEquivalentTo(
            before.Select(f => new { f.Path, DataChange = true, Size = (long?)f.Size }));
        actions.Where(a => a.Remove != null).Should().OnlyContain(a => a.Remove!.DeletionTimestamp > 0);
        (await Rows(table)).Should().Equal("3 | c");
        Parquet(table).Should().HaveCount(3, "a removed file stays until a vacuum deletes it");
    }

    [Fact]
    public async Task A_Truncate_Removes_A_File_With_The_Deletion_Vector_Of_Its_Add()
    {
        var table = DeltaFixtures.CopyTo("deletion_vectors", _dir);
        var before = (await Replay(table))!;
        before.Files.Values.Should().Contain(f => f.DeletionVector != null);

        await WriteAsync(table, IdLabel, [[100, "new"]], DeltaWriteStrategy.Truncate);

        var after = (await Replay(table))!;
        after.Version.Should().Be(before.Version + 1);
        var removes = Commit(table, after.Version).Where(a => a.Remove != null).Select(a => a.Remove!).ToList();
        removes.Select(r => r.Path).Should().BeEquivalentTo(before.Files.Keys);
        foreach (var remove in removes)
            remove.DeletionVector.Should().BeEquivalentTo(before.Files[remove.Path].DeletionVector);
        after.Files.Should().ContainSingle();
        (await Rows(table)).Should().Equal("100 | new");
    }

    [Fact]
    public async Task A_Recreate_Gives_The_Table_The_New_Columns_And_Keeps_Its_Identity()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);
        var id = (await Replay(table))!.Metadata.Id;
        PipeColumnInfo[] code = [new("code", typeof(long), true)];

        await WriteAsync(table, code, [[7L]], DeltaWriteStrategy.Recreate);

        var actions = Commit(table, 1);
        actions.Should().NotContain(a => a.Protocol != null, "the protocol holds the new columns");
        actions.Should().ContainSingle(a => a.Remove != null);
        var snapshot = (await Replay(table))!;
        snapshot.Metadata.Id.Should().Be(id);
        snapshot.Schema.Fields.Select(f => $"{f.Name}:{f.Type.Spell()}").Should().Equal("code:long");
        (await Rows(table)).Should().Equal("7");
    }

    [Fact]
    public async Task A_Recreate_That_Brings_A_Wall_Clock_Raises_The_Protocol_Keeping_The_Features_It_Implied()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);

        await WriteAsync(table, WallClock, [[1, NineOClock]], DeltaWriteStrategy.Recreate, DeltaWallClock.Ntz);

        var protocol = Commit(table, 1).Single(a => a.Protocol != null).Protocol!;
        protocol.MinReaderVersion.Should().Be(3);
        protocol.MinWriterVersion.Should().Be(7);
        protocol.ReaderFeatures.Should().BeEquivalentTo("timestampNtz");
        protocol.WriterFeatures.Should().BeEquivalentTo("appendOnly", "invariants", "timestampNtz");
    }

    [Fact]
    public async Task An_Append_With_No_Row_Into_An_Existing_Table_Creates_No_Version()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);

        await WriteAsync(table, IdLabel, []);

        Log(table).Should().Equal("00000000000000000000.json");
        Parquet(table).Should().ContainSingle();
    }

    [Fact]
    public async Task A_Truncate_With_No_Row_Creates_A_Version_That_Only_Removes()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);

        await WriteAsync(table, IdLabel, [], DeltaWriteStrategy.Truncate);

        Commit(table, 1).Should().OnlyContain(a => a.CommitInfo != null || a.Remove != null);
        (await Replay(table))!.Files.Should().BeEmpty();
    }

    [Fact]
    public async Task A_Run_With_No_Row_Creates_The_Table_At_Version_Zero_With_No_File()
    {
        var table = Table();

        await WriteAsync(table, IdLabel, []);

        Commit(table, 0).Should().NotContain(a => a.Add != null);
        var snapshot = (await Replay(table))!;
        snapshot.Version.Should().Be(0);
        snapshot.Files.Should().BeEmpty();
        snapshot.Schema.Fields.Should().HaveCount(2);
    }

    [Fact]
    public async Task A_Wall_Clock_With_No_Option_Is_Refused_Before_Anything_Is_Created()
    {
        var table = Table();

        var refusal = (await RefusalsAsync(table, WallClock)).Should().ContainSingle().Which;

        refusal.Column.Should().Be("seen");
        refusal.Reason.Should().Contain("new Delta table").And.Contain("--delta-wall-clock").And.Contain("'ntz'").And.Contain("'utc'");
        Directory.Exists(table).Should().BeFalse("judging an absent table creates nothing");
    }

    [Fact]
    public async Task The_Gate_Reads_An_Existing_Table_And_Changes_Nothing()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);
        var before = Directory.GetFiles(table, "*", SearchOption.AllDirectories).Select(f => (f, File.GetLastWriteTimeUtc(f))).ToList();

        (await RefusalsAsync(table, IdLabel)).Should().BeEmpty();
        (await RefusalsAsync(table, WallClock)).Should().NotBeEmpty();

        Directory.GetFiles(table, "*", SearchOption.AllDirectories).Select(f => (f, File.GetLastWriteTimeUtc(f))).Should().Equal(before);
    }

    [Fact]
    public async Task A_Writer_The_Gate_Was_Not_Asked_Of_Judges_The_Table_When_It_Starts()
    {
        var table = Table();
        await using var writer = Writer(table);

        var start = async () => await writer.InitializeAsync(WallClock, Ct);

        var refused = (await start.Should().ThrowAsync<TargetRefusedException>()).Which;
        refused.Refusals.Should().ContainSingle().Which.Column.Should().Be("seen");
        refused.Message.Should().Contain("'seen': a timestamp without a time zone");
        Directory.Exists(table).Should().BeFalse();
    }

    [Fact]
    public async Task Names_A_Table_Cannot_Hold_Are_Refused_Together()
    {
        PipeColumnInfo[] columns = [new("two words", typeof(int), true), new("Id", typeof(int), true), new("id", typeof(int), true)];

        var refusals = await RefusalsAsync(Table(), columns);

        refusals.Select(r => r.Column).Should().Equal("two words", "id");
        refusals[1].Reason.Should().StartWith("differs from 'Id' only by case");
    }

    [Fact]
    public async Task Ntz_Keeps_The_Wall_Clock_In_A_Timestamp_Ntz_Column_Under_Reader_3_And_Writer_7()
    {
        var table = Table();

        await WriteAsync(table, WallClock, [[1, NineOClock], [2, null]], wallClock: DeltaWallClock.Ntz);

        var snapshot = (await Replay(table))!;
        snapshot.Protocol.Should().BeEquivalentTo(new
        {
            MinReaderVersion = 3, MinWriterVersion = 7, ReaderFeatures = new[] { "timestampNtz" }, WriterFeatures = new[] { "timestampNtz" }
        });
        snapshot.Schema.Fields[1].Type.Spell().Should().Be("timestamp_ntz");
        using var stats = JsonDocument.Parse(snapshot.Files.Values.Single().Stats!);
        stats.RootElement.GetProperty("minValues").GetProperty("seen").GetString().Should().Be("2024-07-02T09:00:00.123");
        stats.RootElement.GetProperty("maxValues").GetProperty("seen").GetString().Should().Be("2024-07-02T09:00:00.124");
        (await PhysicalType(table, "seen")).Should().Be("INT64", "never INT96, which a reader takes for a timestamp too");
    }

    [Fact]
    public async Task Utc_Stores_The_Same_Digits_As_A_Utc_Instant()
    {
        var table = Table();

        await WriteAsync(table, WallClock, [[1, NineOClock]], wallClock: DeltaWallClock.Utc);

        var snapshot = (await Replay(table))!;
        snapshot.Protocol.Should().BeEquivalentTo(new { MinReaderVersion = 1, MinWriterVersion = 2 });
        snapshot.Schema.Fields[1].Type.Spell().Should().Be("timestamp");
        using var stats = JsonDocument.Parse(snapshot.Files.Values.Single().Stats!);
        stats.RootElement.GetProperty("minValues").GetProperty("seen").GetString().Should().Be("2024-07-02T09:00:00.123Z");
        (await PhysicalType(table, "seen")).Should().Be("INT64");
    }

    /// <summary>A1 on an existing table: the column's type decides, and an option it contradicts is refused.</summary>
    [Theory]
    [InlineData("timestamp_ntz", "wall clock", null, null)]
    [InlineData("timestamp_ntz", "wall clock", DeltaWallClock.Ntz, null)]
    [InlineData("timestamp_ntz", "wall clock", DeltaWallClock.Utc, "--delta-wall-clock utc stores a timestamp without a time zone as an instant, but the table's column is timestamp_ntz")]
    [InlineData("timestamp", "wall clock", DeltaWallClock.Utc, null)]
    [InlineData("timestamp", "wall clock", DeltaWallClock.Ntz, "--delta-wall-clock ntz keeps a timestamp without a time zone as a wall clock, but the table's column is timestamp")]
    [InlineData("timestamp", "wall clock", null, "Pass --delta-wall-clock utc")]
    [InlineData("timestamp_ntz", "instant", null, "an instant, which the table's timestamp_ntz column, a wall clock, does not hold")]
    [InlineData("timestamp", "instant", null, null)]
    public async Task A_Timestamp_Goes_Into_An_Existing_Column_As_Its_Type_Says(
        string column, string source, DeltaWallClock? option, string? refusal)
    {
        var table = Table();
        if (column == "timestamp_ntz")
            await WriteAsync(table, WallClock, [[1, NineOClock]], wallClock: DeltaWallClock.Ntz);
        else
            await WriteAsync(table, Instant, [[1, new DateTimeOffset(NineOClock, TimeSpan.Zero)]]);

        var run = () => source == "wall clock"
            ? WriteAsync(table, WallClock, [[2, NineOClock]], wallClock: option)
            : WriteAsync(table, Instant, [[2, new DateTimeOffset(NineOClock, TimeSpan.Zero)]], wallClock: option);

        if (refusal is null)
        {
            await run();
            (await Rows(table, "id, seen::VARCHAR")).Should().HaveCount(2).And.OnlyContain(r => r.Contains("09:00:00.123456"));
        }
        else
        {
            var refused = (await RefusalsAsync(table, source == "wall clock" ? WallClock : Instant, wallClock: option)).Should().ContainSingle().Which;
            refused.Column.Should().Be("seen");
            refused.Reason.Should().Contain(refusal);
            (await run.Should().ThrowAsync<TargetRefusedException>()).Which.Message.Should().Contain(refusal);
            Log(table).Should().ContainSingle();
            Parquet(table).Should().ContainSingle();
        }
    }

    [Fact]
    public async Task A_Wall_Clock_Goes_Into_The_Timestamp_Ntz_Column_An_Engine_Wrote_With_No_Option()
    {
        var table = DeltaFixtures.CopyTo("timestamp_ntz", _dir);
        var version = (await Replay(table))!.Version;
        PipeColumnInfo[] columns = [new("id", typeof(int), true), new("local_at", typeof(DateTime), true)];

        await WriteAsync(table, columns, [[100, NineOClock]]);

        (await Replay(table))!.Version.Should().Be(version + 1);
    }

    [Fact]
    public async Task A_Column_Missing_Or_Added_Is_Refused_Naming_Both()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);
        PipeColumnInfo[] other = [new("id", typeof(int), true), new("extra", typeof(string), true)];

        var refusals = await RefusalsAsync(table, other);

        refusals.Select(r => (r.Column, r.Reason.Split('.')[0])).Should().Equal(
            ("label", "the table has this column, which the source lacks"),
            ("extra", "the source has this column, which the table lacks, and a Delta table gains a column only by a Recreate: leave it out in --sql, or --strategy Recreate to give the table the source's columns"));
        Log(table).Should().ContainSingle();
    }

    [Theory]
    [InlineData(typeof(long), null, null, "id", "long; the table's column is integer. Cast it to integer in --sql")]
    [InlineData(typeof(decimal), 12, 4, "amount", "decimal(12,4); the table's column is decimal(10,2). Cast it to decimal(10,2) in --sql")]
    public async Task A_Column_Of_Another_Type_Is_Refused_Naming_The_Tables(Type type, int? precision, int? scale, string column, string expected)
    {
        var table = Table();
        PipeColumnInfo[] first = [new("id", typeof(int), true), new("amount", typeof(decimal), true, Precision: 10, Scale: 2)];
        await WriteAsync(table, first, [[1, 1.25m]]);
        PipeColumnInfo[] second = type == typeof(decimal)
            ? [new("id", typeof(int), true), new("amount", type, true, Precision: precision, Scale: scale)]
            : [new("id", type, true), new("amount", typeof(decimal), true, Precision: 10, Scale: 2)];

        var refusal = (await RefusalsAsync(table, second)).Should().ContainSingle().Which;

        refusal.Column.Should().Be(column);
        refusal.Reason.Should().StartWith(expected);
        Log(table).Should().ContainSingle();
    }

    [Fact]
    public async Task A_Truncate_Of_An_Append_Only_Table_Is_Refused_And_An_Append_Is_Not()
    {
        var table = DeltaFixtures.CopyTo("append_only", _dir);
        PipeColumnInfo[] columns = [new("id", typeof(int), true)];
        var version = (await Replay(table))!.Version;

        var refusal = (await RefusalsAsync(table, columns, DeltaWriteStrategy.Truncate)).Should().ContainSingle().Which;
        refusal.Column.Should().BeNull();
        refusal.Reason.Should().StartWith("dtpipe cannot overwrite this table, for 'appendOnly'").And.EndWith("--strategy Append adds to it.");
        await WriteAsync(table, columns, [[9]]);

        (await Replay(table))!.Version.Should().Be(version + 1);
    }

    [Fact]
    public async Task An_Append_Into_A_Partitioned_Table_Is_Refused_And_Recreate_Rewrites_It_Unpartitioned()
    {
        var table = DeltaFixtures.CopyTo("partitioned", _dir);
        PipeColumnInfo[] columns = [new("id", typeof(int), true), new("region", typeof(string), true)];

        var refusal = (await RefusalsAsync(table, columns)).Should().ContainSingle().Which;
        refusal.Reason.Should().StartWith("the table is partitioned by 'region'").And.Contain("--strategy Recreate");
        await WriteAsync(table, columns, [[9, "north"]], DeltaWriteStrategy.Recreate);

        var snapshot = (await Replay(table))!;
        snapshot.Metadata.PartitionColumns.Should().BeEmpty();
        (await Rows(table)).Should().Equal("9 | north");
    }

    [Fact]
    public async Task Appends_That_Commit_At_Once_Take_Consecutive_Versions_And_Lose_No_Row()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[0, "first"]]);
        const int writers = 8;
        var opened = new List<DeltaDataWriter>();
        try
        {
            for (var i = 1; i <= writers; i++)
            {
                var writer = Writer(table);
                opened.Add(writer);
                await writer.InitializeAsync(IdLabel, Ct);
                await writer.WriteRecordBatchAsync(Batch(IdLabel, [i, $"w{i}"]), Ct);
            }

            using var start = new ManualResetEventSlim();
            var commits = opened.Select(w => Task.Run(async () =>
            {
                start.Wait(Ct);
                await w.CompleteAsync(Ct);
            }, Ct)).ToList();
            start.Set();
            await Task.WhenAll(commits);
        }
        finally
        {
            foreach (var writer in opened) await writer.DisposeAsync();
        }

        Log(table).Should().Equal(Enumerable.Range(0, writers + 1).Select(v => $"{v:D20}.json"));
        (await Rows(table, "id")).Should().Equal(Enumerable.Range(0, writers + 1).Select(i => i.ToString(CultureInfo.InvariantCulture)));
    }

    [Fact]
    public async Task A_Truncate_Beaten_To_Its_Version_Fails_Naming_It_And_Leaves_No_File()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);
        var truncate = Writer(table, DeltaWriteStrategy.Truncate);
        try
        {
            await truncate.InitializeAsync(IdLabel, Ct);
            await truncate.WriteRecordBatchAsync(Batch(IdLabel, [2, "truncate"]), Ct);
            await WriteAsync(table, IdLabel, [[3, "append"]]);

            var complete = async () => await truncate.CompleteAsync(Ct);

            (await complete.Should().ThrowAsync<DeltaCommitConflictException>()).Which.Message.Should().Contain("version 1");
        }
        finally
        {
            await truncate.DisposeAsync();
        }

        Log(table).Should().HaveCount(2);
        Parquet(table).Should().HaveCount(2, "the beaten run's file is deleted");
        (await Rows(table)).Should().Equal("1 | a", "3 | append");
    }

    [Fact]
    public async Task An_Append_Fails_When_The_Version_That_Beat_It_Changed_The_Schema()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);
        var append = Writer(table);
        try
        {
            await append.InitializeAsync(IdLabel, Ct);
            await append.WriteRecordBatchAsync(Batch(IdLabel, [2, "b"]), Ct);
            await WriteAsync(table, [new("code", typeof(long), true)], [[7L]], DeltaWriteStrategy.Recreate);

            var complete = async () => await append.CompleteAsync(Ct);

            (await complete.Should().ThrowAsync<DeltaCommitConflictException>()).Which.Message.Should().Contain("version 1");
        }
        finally
        {
            await append.DisposeAsync();
        }

        Log(table).Should().HaveCount(2);
    }

    /// <summary>
    /// The commit is created and its answer is lost: the store throws, or sends the creation again and finds the name taken by
    /// the run's own commit. The run committed either way, once, and its files stay.
    /// </summary>
    [Theory]
    [InlineData(DeltaWriteStrategy.Truncate, LostAnswer.NameTaken)]
    [InlineData(DeltaWriteStrategy.Truncate, LostAnswer.Fault)]
    [InlineData(DeltaWriteStrategy.Append, LostAnswer.NameTaken)]
    [InlineData(DeltaWriteStrategy.Append, LostAnswer.Fault)]
    public async Task A_Commit_Whose_Answer_Is_Lost_Is_The_Runs_Own(DeltaWriteStrategy strategy, LostAnswer lost)
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);

        await using (var writer = Writer(new LostAnswerStore(new LocalDeltaStore(table), lost), strategy))
        {
            await writer.InitializeAsync(IdLabel, Ct);
            await writer.WriteRecordBatchAsync(Batch(IdLabel, [2, "b"]), Ct);
            await writer.CompleteAsync(Ct);
        }

        Log(table).Should().HaveCount(2, "the run commits once");
        (await Rows(table)).Should().Equal(strategy == DeltaWriteStrategy.Truncate ? ["2 | b"] : ["1 | a", "2 | b"]);
    }

    /// <summary>
    /// Whether the version was created stays unknown, since it cannot be read back or is not there yet: the run fails saying so
    /// and deletes no file, which a version may name.
    /// </summary>
    [Theory]
    [InlineData(LostAnswer.FaultThenUnreadable, 2)]
    [InlineData(LostAnswer.FaultBeforeCreation, 1)]
    public async Task A_Commit_Whose_Outcome_Is_Unknown_Fails_And_Keeps_The_Files(LostAnswer lost, int versions)
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);

        var writer = Writer(new LostAnswerStore(new LocalDeltaStore(table), lost), DeltaWriteStrategy.Truncate);
        try
        {
            await writer.InitializeAsync(IdLabel, Ct);
            await writer.WriteRecordBatchAsync(Batch(IdLabel, [2, "b"]), Ct);

            var complete = async () => await writer.CompleteAsync(Ct);

            (await complete.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should()
                .Contain("version 1").And.Contain("may be in the table or not").And.Contain("the connection was closed");
        }
        finally
        {
            await writer.DisposeAsync();
        }

        Log(table).Should().HaveCount(versions);
        Parquet(table).Should().HaveCount(2, "a version may name the run's file");
        (await Rows(table)).Should().Equal(versions == 2 ? "2 | b" : "1 | a");
    }

    public enum LostAnswer
    {
        NameTaken,
        Fault,
        FaultThenUnreadable,
        FaultBeforeCreation,
    }

    /// <summary>A store that loses the answer to the creation of a commit, as a remote one does when its connection drops.</summary>
    private sealed class LostAnswerStore(IDeltaStore inner, LostAnswer lost) : IDeltaStore
    {
        private bool _asked;

        public string Location => inner.Location;
        public IAsyncEnumerable<DeltaStoreFile> ListAsync(string prefix, string startFrom, CancellationToken ct) => inner.ListAsync(prefix, startFrom, ct);
        public DeltaStoreInput OpenRead(string key) => inner.OpenRead(key);
        public DeltaStoreOutput OpenWrite(string key) => inner.OpenWrite(key);
        public Task DeleteAsync(string key, CancellationToken ct) => inner.DeleteAsync(key, ct);

        public Task<byte[]?> ReadAllBytesAsync(string key, CancellationToken ct)
            => _asked && lost == LostAnswer.FaultThenUnreadable
                ? throw new IOException("the store does not answer")
                : inner.ReadAllBytesAsync(key, ct);

        public async Task<bool> CreateIfAbsentAsync(string key, ReadOnlyMemory<byte> content, CancellationToken ct)
        {
            if (_asked) return await inner.CreateIfAbsentAsync(key, content, ct);
            _asked = true;
            if (lost != LostAnswer.FaultBeforeCreation) (await inner.CreateIfAbsentAsync(key, content, ct)).Should().BeTrue();
            return lost == LostAnswer.NameTaken ? false : throw new IOException("the connection was closed");
        }
    }

    [Fact]
    public async Task A_Run_Beaten_To_The_Creation_Of_The_Table_Fails()
    {
        var table = Table();
        var late = Writer(table);
        try
        {
            await late.InitializeAsync(IdLabel, Ct);
            await late.WriteRecordBatchAsync(Batch(IdLabel, [2, "late"]), Ct);
            await WriteAsync(table, IdLabel, [[1, "first"]]);

            var complete = async () => await late.CompleteAsync(Ct);

            (await complete.Should().ThrowAsync<DeltaCommitConflictException>()).Which.Message.Should().Contain("created the Delta table");
        }
        finally
        {
            await late.DisposeAsync();
        }

        (await Rows(table)).Should().Equal("1 | first");
        Parquet(table).Should().ContainSingle();
    }

    [Fact]
    public async Task A_Run_That_Never_Completes_Leaves_No_Version_And_No_File()
    {
        var table = Table();
        await using (var writer = Writer(table, rowGroupBytes: 1, targetFileBytes: 1))
        {
            await writer.InitializeAsync(IdLabel, Ct);
            for (var i = 0; i < 3; i++)
                await writer.WriteRecordBatchAsync(Batch(IdLabel, [i, "x"]), Ct);
            Parquet(table).Should().HaveCount(3, "each batch closed a file");
        }

        Directory.Exists(Path.Combine(table, "_delta_log")).Should().BeFalse();
        Parquet(table).Should().BeEmpty();
    }

    [Fact]
    public async Task A_Cancelled_Completion_Leaves_No_Version_And_No_File()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);
        using var cancel = new CancellationTokenSource();

        await using (var writer = Writer(table))
        {
            await writer.InitializeAsync(IdLabel, Ct);
            await writer.WriteRecordBatchAsync(Batch(IdLabel, [2, "b"]), Ct);
            await cancel.CancelAsync();

            var complete = async () => await writer.CompleteAsync(cancel.Token);

            await complete.Should().ThrowAsync<OperationCanceledException>();
        }

        Log(table).Should().ContainSingle();
        Parquet(table).Should().ContainSingle();
    }

    [Fact]
    public async Task Batches_Gather_Into_Row_Groups_And_Files_Close_At_Their_Budgets()
    {
        var gathered = Table("gathered");
        var grouped = Table("grouped");
        var split = Table("split");

        await WriteBatchesAsync(Writer(gathered), 3);
        await WriteBatchesAsync(Writer(grouped, rowGroupBytes: 1), 3);
        await WriteBatchesAsync(Writer(split, rowGroupBytes: 1, targetFileBytes: 1), 3);

        (await RowGroups(gathered)).Should().Equal(1);
        (await RowGroups(grouped)).Should().Equal(3);
        (await RowGroups(split)).Should().Equal(1, 1, 1);
        foreach (var table in new[] { gathered, grouped, split })
            (await Rows(table, "id")).Should().Equal("0", "1", "2");
        (await Replay(split))!.Files.Values.Select(f => JsonDocument.Parse(f.Stats!).RootElement.GetProperty("minValues").GetProperty("id").GetInt32())
            .Should().BeEquivalentTo([0, 1, 2]);
    }

    /// <summary>
    /// The writer hands bytes to the file only as a row group closes, so a file closes between two batches once what it
    /// holds and the row group still open reach the target: it is never cut inside a batch, and a row is neither lost nor
    /// written twice.
    /// </summary>
    [Fact]
    public async Task A_File_Closes_Once_Its_Open_Row_Group_Takes_It_To_The_Target()
    {
        var table = Table();
        const int rowsPerBatch = 1000;

        // One batch of labels no dictionary holds takes about 100 KB: the target lies between one and two of them.
        await using (var writer = Writer(table, targetFileBytes: 150_000))
        {
            await writer.InitializeAsync(IdLabel, Ct);
            for (var batch = 0; batch < 3; batch++)
                await writer.WriteRecordBatchAsync(
                    Batch(IdLabel, Enumerable.Range(batch * rowsPerBatch, rowsPerBatch).Select(i => new object?[] { i, $"{Guid.NewGuid():N}{Guid.NewGuid():N}{Guid.NewGuid():N}" }).ToArray()), Ct);
            await writer.CompleteAsync(Ct);
        }

        var files = (await Replay(table))!.Files.Values.ToList();
        files.Should().HaveCount(2);
        var counts = files.Select(f => JsonDocument.Parse(f.Stats!).RootElement.GetProperty("numRecords").GetInt64()).OrderByDescending(n => n).ToList();
        counts.Should().Equal(2 * rowsPerBatch, rowsPerBatch);
        (await Rows(table, "id")).Should().HaveCount(3 * rowsPerBatch).And.OnlyHaveUniqueItems();
        foreach (var file in files)
        {
            using var stats = JsonDocument.Parse(file.Stats!);
            var (min, max) = (stats.RootElement.GetProperty("minValues").GetProperty("id").GetInt32(), stats.RootElement.GetProperty("maxValues").GetProperty("id").GetInt32());
            (max - min + 1).Should().Be((int)stats.RootElement.GetProperty("numRecords").GetInt64(), "a file holds whole batches in a run");
        }
    }

    /// <summary>A batch the writer was given is released once written: nothing of it waits for the row group to close.</summary>
    [Fact]
    public async Task A_Batch_Is_Released_Once_Written()
    {
        var table = Table();
        var pool = new TrackingMemoryPool();
        var schema = ArrowSchemaFactory.Create(IdLabel);
        var batch = new RecordBatch(schema,
            [new Int32Array.Builder().Append(1).Append(2).Build(pool), new StringArray.Builder().Append("a").Append("b").Build(pool)], 2);

        await using var writer = Writer(table);
        await writer.InitializeAsync(IdLabel, Ct);
        await writer.WriteRecordBatchAsync(batch, Ct);

        pool.ActiveAllocations.Should().Be(0, "the row group is still open, and the batch is no longer held");
        await writer.CompleteAsync(Ct);
        (await Rows(table, "id")).Should().Equal("1", "2");
    }

    [Fact]
    public async Task Columns_Arriving_In_Another_Order_Go_To_The_Tables()
    {
        var table = Table();
        await WriteAsync(table, IdLabel, [[1, "a"]]);
        PipeColumnInfo[] reversed = [IdLabel[1], IdLabel[0]];

        await WriteAsync(table, reversed, [["b", 2]]);

        (await Rows(table)).Should().Equal("1 | a", "2 | b");
    }

    [Fact]
    public async Task Statistics_Bound_Numbers_Dates_And_Instants_To_The_Millisecond()
    {
        var table = Table();
        PipeColumnInfo[] columns =
        [
            new("n", typeof(long), true), new("x", typeof(double), true), new("d", typeof(decimal), true, Precision: 10, Scale: 3),
            new("day", typeof(DateOnly), true), new("seen", typeof(DateTimeOffset), true), new("nan", typeof(double), true),
        ];
        var early = new DateTimeOffset(2024, 1, 2, 3, 4, 5, 6, 789, TimeSpan.Zero);

        await WriteAsync(table, columns,
        [
            [-5L, 2.5, -1.250m, new DateOnly(2024, 1, 2), early, 1.0],
            [7L, -0.5, 3.125m, new DateOnly(1969, 12, 31), early.AddDays(1), double.NaN],
            [null, null, null, null, null, null],
        ]);

        using var stats = JsonDocument.Parse((await Replay(table))!.Files.Values.Single().Stats!);
        var min = stats.RootElement.GetProperty("minValues");
        var max = stats.RootElement.GetProperty("maxValues");
        (min.GetProperty("n").GetInt64(), max.GetProperty("n").GetInt64()).Should().Be((-5L, 7L));
        (min.GetProperty("x").GetDouble(), max.GetProperty("x").GetDouble()).Should().Be((-0.5, 2.5));
        (min.GetProperty("d").GetDecimal(), max.GetProperty("d").GetDecimal()).Should().Be((-1.25m, 3.125m));
        (min.GetProperty("day").GetString(), max.GetProperty("day").GetString()).Should().Be(("1969-12-31", "2024-01-02"));
        (min.GetProperty("seen").GetString(), max.GetProperty("seen").GetString()).Should().Be(("2024-01-02T03:04:05.006Z", "2024-01-03T03:04:05.007Z"));
        min.TryGetProperty("nan", out _).Should().BeFalse("a NaN orders nothing");
        stats.RootElement.GetProperty("nullCount").EnumerateObject().Should().OnlyContain(p => p.Value.GetInt32() == 1);
    }

    /// <summary>
    /// A branch of <c>--merge</c> hands its batches on under their own fields: a decimal of another scale or a timestamp of
    /// another unit goes into the column the first batch fixed, its bounds counted in that
    /// column's unit. The engine has refused, before the writer, a value the column would not keep.
    /// </summary>
    [Fact]
    public async Task A_Batch_Of_Another_Decimal_Scale_Or_Time_Unit_Goes_Into_The_Announced_Column()
    {
        var table = Table();
        PipeColumnInfo[] columns = [new("id", typeof(int), true), new("d", typeof(decimal), true, Precision: 10, Scale: 3), new("seen", typeof(DateTimeOffset), true)];
        var at = new DateTimeOffset(2024, 1, 2, 3, 4, 5, 6, 789, TimeSpan.Zero);

        await using (var writer = Writer(table))
        {
            await writer.InitializeAsync(columns, Ct);
            await writer.WriteRecordBatchAsync(Batch(columns, [1, 1.125m, at]), Ct);
            await writer.WriteRecordBatchAsync(Other(2, new Decimal128Type(10, 2), 1.25m, TimeUnit.Nanosecond, "Europe/Paris", at), Ct);
            await writer.CompleteAsync(Ct);
        }

        (await Rows(table, "id, d::VARCHAR, seen::VARCHAR")).Should().Equal(
            "1 | 1.125 | 2024-01-02 03:04:05.006789+00", "2 | 1.250 | 2024-01-02 03:04:05.006789+00");
        (await RowGroups(table)).Should().Equal(1);
        using var stats = JsonDocument.Parse((await Replay(table))!.Files.Values.Single().Stats!);
        stats.RootElement.GetProperty("maxValues").GetProperty("seen").GetString().Should().Be("2024-01-02T03:04:05.007Z");
    }

    /// <summary>A wall clock where the column holds instants is refused naming the column, as the plan refuses it from a schema.</summary>
    [Fact]
    public async Task A_Batch_Of_Wall_Clocks_Into_A_Column_Of_Instants_Is_Refused_Naming_It()
    {
        var table = Table();
        await using var writer = Writer(table);
        await writer.InitializeAsync(Instant, Ct);
        await writer.WriteRecordBatchAsync(Batch(Instant, [1, new DateTimeOffset(NineOClock, TimeSpan.Zero)]), Ct);

        var write = async () => await writer.WriteRecordBatchAsync(Batch(WallClock, [2, NineOClock]), Ct);

        (await write.Should().ThrowAsync<ColumnTypeRefusedException>()).Which.Refusals.Should().ContainSingle(r => r.Received.Name == "seen");
    }

    // One row of the columns id, d and seen, d and seen under the given decimal type and time unit and zone.
    private static RecordBatch Other(int id, Decimal128Type decimals, decimal d, TimeUnit unit, string zone, DateTimeOffset seen)
    {
        var moment = new TimestampType(unit, zone);
        var schema = new Schema([new Field("id", Int32Type.Default, true), new Field("d", decimals, true), new Field("seen", moment, true)], null);
        IArrowArray[] arrays =
        [
            new Int32Array.Builder().Append(id).Build(),
            new Decimal128Array.Builder(decimals).Append(d).Build(),
            new TimestampArray.Builder(moment).Append(seen).Build(),
        ];
        return new RecordBatch(schema, arrays, 1);
    }

    [Fact]
    public async Task A_Null_In_A_Binary_Column_Is_Written_As_A_Null_Not_As_An_Empty_Binary()
    {
        var table = Table();
        PipeColumnInfo[] columns = [new("id", typeof(int), true), new("payload", typeof(byte[]), true)];

        await WriteAsync(table, columns, [[1, new byte[] { 1 }], [2, null], [3, System.Array.Empty<byte>()]]);

        (await Rows(table, "id, (payload is null)::VARCHAR, octet_length(payload)::VARCHAR")).Should().Equal("1 | false | 1", "2 | true | null", "3 | false | 0");
    }

    [Fact]
    public async Task A_Null_Into_A_Column_The_Table_Declares_Not_Nullable_Is_Refused()
    {
        var table = Table();
        await WriteAsync(table, [new("id", typeof(int), false), new("label", typeof(string), true)], [[1, "a"]]);

        var run = () => WriteAsync(table, IdLabel, [[2, "b"], [null, "c"]]);

        (await run.Should().ThrowAsync<ColumnValueRefusedException>()).Which.Message.Should().Contain("'id'").And.Contain("Record 2");
        Log(table).Should().ContainSingle();
        Parquet(table).Should().ContainSingle();
    }

    [Fact]
    public async Task The_Target_Is_The_Tables_Columns_With_Their_Width_And_Rows_Read_From_The_Log_Alone()
    {
        var absent = Table("absent");
        var info = await Writer(absent).InspectTargetAsync(Ct);
        info!.Exists.Should().BeFalse();
        Directory.Exists(absent).Should().BeFalse();

        var table = Table();
        PipeColumnInfo[] columns = [new("id", typeof(int), false), new("amount", typeof(decimal), true, Precision: 10, Scale: 2)];
        await WriteAsync(table, columns, [[1, 1.25m], [2, 2.5m]]);

        info = await Writer(table).InspectTargetAsync(Ct);

        info!.Exists.Should().BeTrue();
        info.RowCount.Should().Be(2);
        info.Columns.Select(c => (c.Name, c.NativeType, c.IsNullable, ArrowTypeMap.Spell(c.Field!))).Should().Equal(
            ("id", "integer", false, "int32"), ("amount", "decimal(10,2)", true, "decimal(10, 2)"));
    }

    [Fact]
    public async Task The_Rows_Of_A_Target_Leave_Out_Those_Its_Deletion_Vectors_Mark()
    {
        var table = DeltaFixtures.CopyTo("deletion_vectors", _dir);
        var snapshot = (await Replay(table))!;

        var info = await Writer(table).InspectTargetAsync(Ct);

        info!.RowCount.Should().Be(DeltaFixtures.Records(snapshot) - snapshot.Files.Values.Sum(f => f.DeletionVector?.Cardinality ?? 0));
    }

    [Fact]
    public async Task A_Hook_Is_Refused()
    {
        await using var writer = Writer(Table());

        var hook = async () => await writer.ExecuteCommandAsync("VACUUM", Ct);

        await hook.Should().ThrowAsync<NotSupportedException>();
    }

    /// <summary>A table whose features dtpipe does not honor is refused by the gate, naming each, before its data is read.</summary>
    [Theory]
    [InlineData("column_mapping", "columnMapping")]
    [InlineData("check_constraint", "checkConstraints")]
    [InlineData("v2_checkpoint", "v2Checkpoint")]
    public async Task A_Table_Using_A_Feature_Dtpipe_Does_Not_Honor_Is_Refused_Naming_It(string fixture, string feature)
    {
        var table = DeltaFixtures.CopyTo(fixture, _dir);

        var refusals = await RefusalsAsync(table, [new("id", typeof(int), true)]);

        refusals.Should().Contain(r => r.Column == null && r.Reason.Contains($"'{feature}'"));
    }

    /// <summary>What the gate refuses of a run of <paramref name="columns"/> into <paramref name="table"/>.</summary>
    private static async Task<IReadOnlyList<TargetRefusal>> RefusalsAsync(
        string table, IReadOnlyList<PipeColumnInfo> columns, DeltaWriteStrategy? strategy = null, DeltaWallClock? wallClock = null)
    {
        await using var writer = Writer(table, strategy, wallClock);
        return await writer.RefuseAgainstTargetAsync(ArrowSchemaFactory.Create(columns), Ct);
    }

    private static DeltaDataWriter Writer(
        string table, DeltaWriteStrategy? strategy = null, DeltaWallClock? wallClock = null,
        long rowGroupBytes = DeltaDataWriter.RowGroupBytes, long targetFileBytes = DeltaDataWriter.TargetFileBytes)
        => new(new LocalDeltaStore(table), new DeltaWriterOptions { Strategy = strategy, WallClock = wallClock }, rowGroupBytes, targetFileBytes);

    private static DeltaDataWriter Writer(IDeltaStore store, DeltaWriteStrategy strategy) => new(store, new DeltaWriterOptions { Strategy = strategy });

    private static async Task WriteAsync(
        string table, IReadOnlyList<PipeColumnInfo> columns, object?[][] rows,
        DeltaWriteStrategy? strategy = null, DeltaWallClock? wallClock = null)
    {
        await using var writer = Writer(table, strategy, wallClock);
        await writer.InitializeAsync(columns, Ct);
        if (rows.Length > 0) await writer.WriteRecordBatchAsync(Batch(columns, rows), Ct);
        await writer.CompleteAsync(Ct);
    }

    /// <summary>Rows 0 to <paramref name="count"/> - 1, one batch each.</summary>
    private static async Task WriteBatchesAsync(DeltaDataWriter writer, int count)
    {
        await using (writer)
        {
            await writer.InitializeAsync(IdLabel, Ct);
            for (var i = 0; i < count; i++)
                await writer.WriteRecordBatchAsync(Batch(IdLabel, [i, "x"]), Ct);
            await writer.CompleteAsync(Ct);
        }
    }

    /// <summary>A batch as the engine hands one over: its fields are those of the columns, its values the rows'.</summary>
    internal static RecordBatch Batch(IReadOnlyList<PipeColumnInfo> columns, params object?[][] rows)
    {
        var schema = ArrowSchemaFactory.Create(columns);
        var appenders = schema.FieldsList.Select(ArrowTypeMapper.CreateAppender).ToArray();
        foreach (var row in rows)
            for (var i = 0; i < appenders.Length; i++)
                appenders[i].Append(row[i]);
        return new RecordBatch(schema, appenders.Select(a => a.Build()), rows.Length);
    }

    internal static string[] Log(string table)
    {
        var log = Path.Combine(table, "_delta_log");
        return Directory.Exists(log)
            ? Directory.GetFiles(log).Select(f => Path.GetFileName(f)).Order(StringComparer.Ordinal).ToArray()
            : [];
    }

    internal static string[] Parquet(string table)
        => Directory.Exists(table) ? Directory.GetFiles(table, "*.parquet").Select(f => Path.GetFileName(f)).ToArray() : [];

    internal static IReadOnlyList<DeltaAction> Commit(string table, long version)
        => DeltaLogJson.ReadActions(File.ReadAllBytes(Path.Combine(table, DeltaLogFile.CommitKey(version))), "test");

    internal static Task<DeltaSnapshot?> Replay(string table) => DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(table), Ct);

    /// <summary>
    /// The rows of the table's active files as DuckDB reads them, ordered by the first column, cells joined by <c> | </c>.
    /// Columns are matched by name: Spark leaves a column of its own in a file it writes under a change data feed.
    /// </summary>
    internal static async Task<List<string>> Rows(string table, string select = "*")
    {
        var files = await ActiveFiles(table);
        if (files.Count == 0) return [];
        using var duck = Duck();
        using var command = duck.CreateCommand();
        command.CommandText = $"SELECT {select} FROM read_parquet([{string.Join(", ", files.Select(f => $"'{f}'"))}], union_by_name = true) ORDER BY 1";
        using var reader = command.ExecuteReader();
        var rows = new List<string>();
        while (reader.Read())
            rows.Add(string.Join(" | ", Enumerable.Range(0, reader.FieldCount).Select(i =>
                reader.IsDBNull(i) ? "null" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
        return rows;
    }

    /// <summary>The number of row groups of each active file.</summary>
    private static async Task<List<long>> RowGroups(string table)
    {
        var groups = new List<long>();
        using var duck = Duck();
        foreach (var file in await ActiveFiles(table))
        {
            using var command = duck.CreateCommand();
            command.CommandText = $"SELECT count(DISTINCT row_group_id) FROM parquet_metadata('{file}')";
            groups.Add(Convert.ToInt64(command.ExecuteScalar(), CultureInfo.InvariantCulture));
        }
        return groups;
    }

    private static async Task<string> PhysicalType(string table, string column)
    {
        using var duck = Duck();
        using var command = duck.CreateCommand();
        command.CommandText = $"SELECT type FROM parquet_schema('{(await ActiveFiles(table)).First()}') WHERE name = '{column}'";
        return (string)command.ExecuteScalar()!;
    }

    internal static async Task<List<string>> ActiveFiles(string table)
        => (await Replay(table))!.Files.Keys.Select(k => Path.Combine(table, k)).ToList();

    internal static DuckDBConnection Duck()
    {
        var duck = new DuckDBConnection("DataSource=:memory:");
        duck.Open();
        using var command = duck.CreateCommand();
        command.CommandText = "SET TimeZone = 'UTC'";
        command.ExecuteNonQuery();
        return duck;
    }
}
