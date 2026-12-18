using AwesomeAssertions;
using EngineeredWood.Parquet;
using EngineeredWood.Parquet.Metadata;
using Xunit;

namespace DeltaLake.Tests;

/// <summary>
/// The checkpoint file: what a release of dtpipe wrote must read to the same state as a checkpoint written now, and a
/// checkpoint written now must replay to the state of the log it replaces over every table an engine wrote.
/// </summary>
public sealed class DeltaCheckpointFileTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("deltalake-checkpoint-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static string ReleaseTable => Path.Combine(AppContext.BaseDirectory, "Data", "dtpipe", "checkpointed");

    private static readonly DateTimeOffset KeepEveryTombstone = DateTimeOffset.FromUnixTimeMilliseconds(0);

    public static TheoryData<string> Tables => new(
        Directory.EnumerateDirectories(Path.Combine(AppContext.BaseDirectory, "Data", "delta")).Select(d => Path.GetFileName(d)!));

    private static async Task<List<string>> LinesAsync(IDeltaStore store, string key)
    {
        var lines = new List<string>();
        await foreach (var action in DeltaCheckpoint.ReadAsync(store, key, Ct))
            lines.Add(System.Text.Encoding.UTF8.GetString(DeltaLogJson.WriteActions([action])));
        lines.Sort(StringComparer.Ordinal);
        return lines;
    }

    [Fact]
    public async Task A_Checkpoint_A_Release_Wrote_Reads_To_The_Actions_A_New_One_Holds()
    {
        var table = Path.Combine(_dir, "release");
        Copy(ReleaseTable, table);
        var store = new LocalDeltaStore(table);
        var key = DeltaLogFile.VersionPrefix(10) + ".checkpoint.parquet";
        var released = await LinesAsync(store, key);

        var snapshot = await DeltaLogReplay.ReadLatestAsync(store, Ct);
        snapshot!.Version.Should().Be(11);
        File.Delete(Path.Combine(table, "_delta_log", "_last_checkpoint"));
        File.Delete(Path.Combine(table, key));
        var atTen = await DeltaLogReplay.ReadAtAsync(store, 10, Ct);
        await DeltaCheckpointWriter.WriteAsync(store, atTen!, KeepEveryTombstone, Ct);
        var rewritten = await LinesAsync(store, key);

        released.Should().HaveCount(13);
        rewritten.Should().Equal(released);
    }

    [Theory]
    [MemberData(nameof(Tables))]
    public async Task A_Checkpoint_Replays_To_The_State_Of_The_Log_It_Replaces(string name)
    {
        var table = DeltaFixtures.CopyTo(name, _dir);
        var store = new LocalDeltaStore(table);
        var expected = await DeltaLogReplay.ReadLatestAsync(store, Ct);
        if (DeltaCheckpointWriter.WhyNone(expected!.Protocol, expected.Metadata) is not null) return;

        // Only the checkpoint is left of the log up to this version: the replay can read nothing else.
        var log = Path.Combine(table, "_delta_log");
        foreach (var file in Directory.EnumerateFiles(log).Where(f => !f.EndsWith("_last_checkpoint")))
            File.Delete(file);
        await DeltaCheckpointWriter.WriteAsync(store, expected, KeepEveryTombstone, Ct);

        var actual = await DeltaLogReplay.ReadLatestAsync(store, Ct);

        actual!.Version.Should().Be(expected.Version);
        Serialize(actual).Should().Equal(Serialize(expected));
    }

    [Fact]
    public async Task A_Checkpoint_Carries_No_Schema_Of_Arrow_And_The_Pages_Every_Reader_Takes()
    {
        var table = DeltaFixtures.CopyTo("checkpointed", _dir);
        var store = new LocalDeltaStore(table);
        File.Delete(Path.Combine(table, "_delta_log", "_last_checkpoint"));
        var snapshot = await DeltaLogReplay.ReadLatestAsync(store, Ct);
        await DeltaCheckpointWriter.WriteAsync(store, snapshot!, DateTimeOffset.UtcNow, Ct);

        await using var stream = File.OpenRead(Path.Combine(table, DeltaLogFile.VersionPrefix(snapshot!.Version) + ".checkpoint.parquet"));
        using var file = new StreamRandomAccessFile(stream);
        await using var reader = new ParquetFileReader(file, ownsFile: false);
        var metadata = await reader.ReadMetadataAsync(cancellationToken: Ct);

        (metadata.KeyValueMetadata ?? []).Select(k => k.Key).Should().NotContain("ARROW:schema");
        var encodings = metadata.RowGroups.SelectMany(g => g.Columns).SelectMany(c => c.MetaData!.Encodings).Distinct().ToList();
        encodings.Should().NotContain([Encoding.DeltaBinaryPacked, Encoding.DeltaLengthByteArray, Encoding.DeltaByteArray, Encoding.ByteStreamSplit]);
    }

    private static List<string> Serialize(DeltaSnapshot snapshot)
    {
        var actions = new List<DeltaAction> { new() { Protocol = snapshot.Protocol }, new() { Metadata = snapshot.Metadata } };
        actions.AddRange(snapshot.Files.Values.Select(f => new DeltaAction { Add = f }));
        actions.AddRange(snapshot.Tombstones.Values.Select(r => new DeltaAction
        {
            // A checkpoint leaves a tombstone's statistics and tags to the commit that removed the file.
            Remove = new DeltaRemoveFile
            {
                Path = r.Path, DeletionTimestamp = r.DeletionTimestamp, DataChange = r.DataChange, ExtendedFileMetadata = r.ExtendedFileMetadata,
                PartitionValues = r.PartitionValues, Size = r.Size, DeletionVector = r.DeletionVector, BaseRowId = r.BaseRowId,
                DefaultRowCommitVersion = r.DefaultRowCommitVersion,
            },
        }));
        actions.AddRange(snapshot.Transactions.Values.Select(t => new DeltaAction { Transaction = t }));
        actions.AddRange(snapshot.Domains.Values.Select(d => new DeltaAction { DomainMetadata = d }));
        return actions.Select(a => System.Text.Encoding.UTF8.GetString(DeltaLogJson.WriteActions([a]))).Order(StringComparer.Ordinal).ToList();
    }

    private static void Copy(string source, string target)
    {
        foreach (var file in Directory.EnumerateFiles(source, "*", SearchOption.AllDirectories))
        {
            var copy = Path.Combine(target, Path.GetRelativePath(source, file));
            Directory.CreateDirectory(Path.GetDirectoryName(copy)!);
            File.Copy(file, copy);
        }
    }
}
