using AwesomeAssertions;
using DtPipe.Adapters.Delta;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// The replay of a log into its latest snapshot, over tables delta-rs and Spark wrote, and over logs a test changes to
/// reach the cases no engine leaves behind.
/// </summary>
public sealed class DeltaLogReplayTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-delta-replay-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("simple", 0, 1, 3)]
    [InlineData("checkpointed", 11, 10, 47)]
    [InlineData("timestamp_ntz", 0, 1, 2)]
    [InlineData("partitioned", 1, 4, 5)]
    [InlineData("append_only", 0, 1, 2)]
    [InlineData("deletion_vectors", 4, 2, 8)]
    [InlineData("column_mapping", 1, 1, 2)]
    [InlineData("check_constraint", 2, 1, 1)]
    [InlineData("generated_column", 1, 1, 2)]
    [InlineData("change_data_feed", 2, 1, 2)]
    [InlineData("multipart_checkpoint", 4, 4, 4)]
    public async Task A_Table_Replays_To_Its_Last_Version_And_Live_Files(string table, long version, int files, long records)
    {
        var snapshot = await DeltaFixtures.ReplayAsync(table);

        snapshot.Version.Should().Be(version);
        snapshot.Files.Should().HaveCount(files);
        DeltaFixtures.Records(snapshot).Should().Be(records);
    }

    [Theory]
    [InlineData("checkpointed", "00000000000000000009.checkpoint.parquet", "00000000000000000010.json", "00000000000000000011.json")]
    [InlineData("multipart_checkpoint", "00000000000000000003.checkpoint.0000000001.0000000003.parquet",
        "00000000000000000003.checkpoint.0000000002.0000000003.parquet",
        "00000000000000000003.checkpoint.0000000003.0000000003.parquet", "00000000000000000004.json")]
    [InlineData("partitioned", "00000000000000000000.checkpoint.parquet", "00000000000000000001.json")]
    [InlineData("deletion_vectors", "00000000000000000003.checkpoint.parquet", "00000000000000000004.json")]
    public async Task The_Replay_Starts_At_The_Checkpoint_Last_Checkpoint_Names(string table, params string[] logFiles)
    {
        var store = new RecordingDeltaStore(DeltaFixtures.Store(table));

        await DeltaLogReplay.ReadLatestAsync(store, Ct);

        store.Read.Should().Equal([DeltaLogFile.LastCheckpointKey, .. logFiles.Select(f => DeltaLogFile.Directory + f)]);
        store.ListedFrom.Should().Equal(DeltaLogFile.Directory + logFiles[0][..20]);
    }

    [Fact]
    public async Task A_Newer_Checkpoint_Than_Last_Checkpoint_Names_Wins()
    {
        var table = DeltaFixtures.CopyTo("checkpointed", _dir);
        await File.WriteAllTextAsync(Path.Combine(table, "_delta_log", "_last_checkpoint"), """{"version":0,"size":1}""", Ct);
        var store = new RecordingDeltaStore(new LocalDeltaStore(table));

        var snapshot = await DeltaLogReplay.ReadLatestAsync(store, Ct);

        snapshot!.Version.Should().Be(11);
        store.Read.Should().Contain(DeltaLogFile.Directory + "00000000000000000009.checkpoint.parquet")
            .And.NotContain(DeltaLogFile.CommitKey(9));
    }

    [Fact]
    public async Task A_Missing_Checkpoint_Falls_Back_To_The_Whole_Log()
    {
        var table = DeltaFixtures.CopyTo("checkpointed", _dir);
        File.Delete(Path.Combine(table, "_delta_log", "00000000000000000009.checkpoint.parquet"));
        var store = new RecordingDeltaStore(new LocalDeltaStore(table));

        var snapshot = await DeltaLogReplay.ReadLatestAsync(store, Ct);

        snapshot!.Version.Should().Be(11);
        snapshot.Files.Should().HaveCount(10);
        DeltaFixtures.Records(snapshot).Should().Be(47);
        store.ListedFrom.Should().Equal(DeltaLogFile.VersionPrefix(9), DeltaLogFile.Directory);
        store.Read.Should().Contain(DeltaLogFile.CommitKey(0));
    }

    [Fact]
    public async Task A_Multi_Part_Checkpoint_Missing_A_Part_Is_Passed_Over()
    {
        var table = DeltaFixtures.CopyTo("multipart_checkpoint", _dir);
        File.Delete(Path.Combine(table, "_delta_log", "00000000000000000003.checkpoint.0000000002.0000000003.parquet"));
        var store = new RecordingDeltaStore(new LocalDeltaStore(table));

        var snapshot = await DeltaLogReplay.ReadLatestAsync(store, Ct);

        snapshot!.Version.Should().Be(4);
        snapshot.Files.Should().HaveCount(4);
        store.Read.Should().NotContain(key => key.Contains(".checkpoint."));
    }

    [Fact]
    public async Task A_Deletion_Vector_Is_The_One_Of_The_Latest_Add()
    {
        var snapshot = await DeltaFixtures.ReplayAsync("deletion_vectors");

        var withVector = snapshot.Files.Values.Where(f => f.DeletionVector is not null).ToList();
        withVector.Should().ContainSingle().Which.DeletionVector!.Cardinality.Should().Be(3);
    }

    [Fact]
    public async Task A_Remove_Naming_Another_Deletion_Vector_Leaves_The_File()
    {
        var store = new LocalDeltaStore(_dir);
        var vector = new DeltaDeletionVector { StorageType = "u", PathOrInlineDv = "ab^-aqEH.-t@S}K{vb[*k^", Offset = 1, SizeInBytes = 36, Cardinality = 1 };
        var other = new DeltaDeletionVector { StorageType = "u", PathOrInlineDv = "ab^-aqEH.-t@S}K{vb[*k^", Offset = 50, SizeInBytes = 36, Cardinality = 2 };
        await Commit(store, 0, [Protocol(1, 2), Metadata(), Add("a.parquet"), Add("b.parquet")]);
        await Commit(store, 1, [Add("a.parquet", vector), Remove("a.parquet")]);
        await Commit(store, 2, [Remove("a.parquet", other), Remove("b.parquet")]);

        var snapshot = await DeltaLogReplay.ReadLatestAsync(store, Ct);

        snapshot!.Files.Keys.Should().Equal("a.parquet");
        snapshot.Files["a.parquet"].DeletionVector!.UniqueId.Should().Be(vector.UniqueId);
    }

    [Fact]
    public async Task The_Latest_Transaction_Of_An_Application_Wins()
    {
        var snapshot = await DeltaFixtures.ReplayAsync("checkpointed");

        snapshot.Transactions.Should().ContainKey("fixture-app").WhoseValue.Version.Should().Be(10);
    }

    [Fact]
    public async Task The_Latest_Domain_Action_Wins_And_A_Removed_Domain_Is_Gone()
    {
        var store = new LocalDeltaStore(_dir);
        await Commit(store, 0, [Protocol(1, 2), Metadata(), Domain("kept", "1"), Domain("dropped", "1")]);
        await Commit(store, 1, [Domain("kept", "2"), Domain("dropped", "1", removed: true)]);

        var snapshot = await DeltaLogReplay.ReadLatestAsync(store, Ct);

        snapshot!.Domains.Keys.Should().Equal("kept");
        snapshot.Domains["kept"].Configuration.Should().Be("2");
    }

    [Fact]
    public async Task A_Path_Decodes_Once_To_A_File_Of_The_Table_And_A_Null_Partition_Stays_Null()
    {
        var snapshot = await DeltaFixtures.ReplayAsync("partitioned");

        foreach (var path in snapshot.Files.Keys)
            File.Exists(Path.Combine(DeltaFixtures.PathOf("partitioned"), DeltaFilePath.RelativeKey(path)!)).Should().BeTrue(path);
        snapshot.Files.Values.Select(f => f.PartitionValues["region"])
            .Should().BeEquivalentTo(new string?[] { null, "north", "south east", "south east" });
    }

    [Fact]
    public async Task A_Missing_Commit_Stops_The_Replay()
    {
        var table = DeltaFixtures.CopyTo("checkpointed", _dir);
        File.Delete(Path.Combine(table, "_delta_log", "00000000000000000010.json"));

        var replay = () => DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(table), Ct);

        (await replay.Should().ThrowAsync<InvalidDataException>()).WithMessage("*no commit for version 10*");
    }

    [Fact]
    public async Task A_Log_Without_Version_Zero_Nor_Checkpoint_Is_Refused()
    {
        var table = DeltaFixtures.CopyTo("check_constraint", _dir);
        File.Delete(Path.Combine(table, "_delta_log", "00000000000000000000.json"));

        var replay = () => DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(table), Ct);

        (await replay.Should().ThrowAsync<InvalidDataException>()).WithMessage("*no version 0*");
    }

    /// <summary>The UUID-named checkpoint holds the protocol and the metadata, and its sidecar the files.</summary>
    [Fact]
    public async Task A_V2_Checkpoint_Is_Read_With_Its_Sidecar()
    {
        var store = new RecordingDeltaStore(DeltaFixtures.Store("v2_checkpoint"));

        var snapshot = (await DeltaLogReplay.ReadLatestAsync(store, Ct))!;

        snapshot.Version.Should().Be(2);
        snapshot.Files.Should().HaveCount(2);
        snapshot.Metadata.Configuration["delta.checkpointPolicy"].Should().Be("v2");
        store.Read.Should().Contain(k => k.StartsWith("_delta_log/_sidecars/", StringComparison.Ordinal));
        store.Read.Should().NotContain(k => k.EndsWith(".json", StringComparison.Ordinal) && k != "_delta_log/_last_checkpoint" && !k.Contains(".checkpoint."),
            "the checkpoint at the last version leaves no commit to replay");
    }

    [Fact]
    public async Task A_V2_Checkpoint_Table_Is_Refused_To_A_Writer()
    {
        var snapshot = (await DeltaFixtures.ReplayAsync("v2_checkpoint"))!;

        var append = () => snapshot.EnsureSupported(DeltaAccess.Append);

        snapshot.EnsureSupported(DeltaAccess.Read);
        append.Should().Throw<DeltaFeatureRefusedException>().Which.Features.Should().Equal("v2Checkpoint");
    }

    [Fact]
    public async Task A_Sidecar_The_Checkpoint_Names_And_The_Store_Lacks_Stops_The_Replay()
    {
        var table = DeltaFixtures.CopyTo("v2_checkpoint", _dir);
        foreach (var sidecar in Directory.EnumerateFiles(Path.Combine(table, "_delta_log", "_sidecars")))
            File.Delete(sidecar);

        var replay = () => DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(table), Ct);

        (await replay.Should().ThrowAsync<InvalidDataException>()).WithMessage("*names the sidecar file '_delta_log/_sidecars/*', which is not there.");
    }

    [Fact]
    public async Task A_Directory_Without_A_Log_Holds_No_Table()
    {
        Directory.CreateDirectory(Path.Combine(_dir, "_delta_log"));
        await File.WriteAllTextAsync(Path.Combine(_dir, "_delta_log", "00000000000000000000.crc"), "{}", Ct);

        (await DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(_dir), Ct)).Should().BeNull();
        (await DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(Path.Combine(_dir, "absent")), Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData("")]
    [InlineData("\n\n")]
    [InlineData("{\"add\":{\"path\":\"c.parquet\",\"partitionValues\":{},\"si")]
    public async Task An_Empty_Or_Cut_Commit_Is_Refused(string content)
    {
        var table = DeltaFixtures.CopyTo("simple", _dir);
        await File.WriteAllTextAsync(Path.Combine(table, "_delta_log", "00000000000000000001.json"), content, Ct);

        var replay = () => DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(table), Ct);

        (await replay.Should().ThrowAsync<InvalidDataException>()).WithMessage("*00000000000000000001.json*");
    }

    private static async Task Commit(LocalDeltaStore store, long version, IEnumerable<DeltaAction> actions)
        => (await store.CreateIfAbsentAsync(DeltaLogFile.CommitKey(version), DeltaLogJson.WriteActions(actions), Ct)).Should().BeTrue();

    private static DeltaAction Protocol(int reader, int writer)
        => new() { Protocol = new DeltaProtocol { MinReaderVersion = reader, MinWriterVersion = writer } };

    private static DeltaAction Metadata()
        => new() { Metadata = new DeltaMetadata { Id = "test", SchemaString = """{"type":"struct","fields":[{"name":"id","type":"integer","nullable":true,"metadata":{}}]}""" } };

    private static DeltaAction Add(string path, DeltaDeletionVector? vector = null)
        => new() { Add = new DeltaAddFile { Path = path, Size = 1, DataChange = true, DeletionVector = vector, Stats = """{"numRecords":1}""" } };

    private static DeltaAction Remove(string path, DeltaDeletionVector? vector = null)
        => new() { Remove = new DeltaRemoveFile { Path = path, DataChange = true, DeletionVector = vector } };

    private static DeltaAction Domain(string name, string configuration, bool removed = false)
        => new() { DomainMetadata = new DeltaDomainMetadata { Domain = name, Configuration = configuration, Removed = removed } };
}
