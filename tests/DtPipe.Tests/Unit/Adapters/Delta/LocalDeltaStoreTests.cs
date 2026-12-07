using System.Text;
using AwesomeAssertions;
using DtPipe.Adapters.Delta;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// The local store: a file is created once, a listing holds files only in key order from a key on, and a key never
/// leaves the table's directory.
/// </summary>
public sealed class LocalDeltaStoreTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-delta-store-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>Each case runs through a hard link and through the path of a file system that takes none.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_File_Is_Created_Once_And_Keeps_Its_First_Content(bool hardLinks)
    {
        var store = new LocalDeltaStore(_dir, hardLinks);
        var key = DeltaLogFile.CommitKey(0);

        (await store.CreateIfAbsentAsync(key, "first"u8.ToArray(), Ct)).Should().BeTrue();
        (await store.CreateIfAbsentAsync(key, "second"u8.ToArray(), Ct)).Should().BeFalse();

        Encoding.UTF8.GetString((await store.ReadAllBytesAsync(key, Ct))!).Should().Be("first");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Of_Creators_Racing_For_One_Key_One_Wins(bool hardLinks)
    {
        var store = new LocalDeltaStore(_dir, hardLinks);
        var key = DeltaLogFile.CommitKey(7);
        using var start = new ManualResetEventSlim();

        var racers = Enumerable.Range(0, 16).Select(i => Task.Run(async () =>
        {
            start.Wait(Ct);
            return (Racer: i, Won: await store.CreateIfAbsentAsync(key, Encoding.UTF8.GetBytes($"racer {i}"), Ct));
        }, Ct)).ToList();
        start.Set();
        var results = await Task.WhenAll(racers);

        var winner = results.Should().ContainSingle(r => r.Won).Subject;
        Encoding.UTF8.GetString((await store.ReadAllBytesAsync(key, Ct))!).Should().Be($"racer {winner.Racer}");
        Directory.GetFiles(Path.Combine(_dir, "_delta_log")).Should().ContainSingle("no temporary stays behind");
    }

    [Fact]
    public async Task A_Temporary_Left_Behind_Is_Never_A_Commit()
    {
        var table = DeltaFixtures.CopyTo("simple", _dir);
        var store = new LocalDeltaStore(table);
        var version = (await DeltaLogReplay.ReadLatestAsync(store, Ct))!.Version;
        var next = DeltaLogFile.CommitKey(version + 1);
        var commit = await store.ReadAllBytesAsync(DeltaLogFile.CommitKey(version), Ct);
        // What a writer that stopped between writing its temporary and linking it leaves behind.
        File.WriteAllBytes(Path.Combine(table, "_delta_log", $".{Path.GetFileName(next)}.{Guid.NewGuid():N}.tmp"), commit!);

        (await DeltaLogReplay.ReadLatestAsync(store, Ct))!.Version.Should().Be(version);
        (await store.CreateIfAbsentAsync(next, commit!, Ct)).Should().BeTrue("the temporary does not take the version");
        (await DeltaLogReplay.ReadLatestAsync(store, Ct))!.Version.Should().Be(version + 1);
    }

    [Fact]
    public async Task A_Listing_Holds_Files_At_Any_Depth_In_Key_Order_From_A_Key_On()
    {
        var store = new LocalDeltaStore(_dir);
        foreach (var key in new[]
                 {
                     "_delta_log/00000000000000000002.json", "_delta_log/00000000000000000000.json",
                     "_delta_log/00000000000000000001.json", "_delta_log/_sidecars/a.parquet",
                     "_delta_log/.00000000000000000001.json.crc", "part-0.parquet"
                 })
            await store.CreateIfAbsentAsync(key, "x"u8.ToArray(), Ct);
        Directory.CreateDirectory(Path.Combine(_dir, "_delta_log", "_commits"));

        var fromOne = await List(store, "_delta_log/", DeltaLogFile.VersionPrefix(1));
        var whole = await List(store, "_delta_log/", "_delta_log/");

        fromOne.Should().Equal(
            "_delta_log/00000000000000000001.json", "_delta_log/00000000000000000002.json", "_delta_log/_sidecars/a.parquet");
        whole.Should().Equal(
            "_delta_log/.00000000000000000001.json.crc", "_delta_log/00000000000000000000.json",
            "_delta_log/00000000000000000001.json", "_delta_log/00000000000000000002.json", "_delta_log/_sidecars/a.parquet");
    }

    [Fact]
    public async Task A_Listing_Gives_Each_File_Its_Size()
    {
        var store = new LocalDeltaStore(_dir);
        await store.CreateIfAbsentAsync("_delta_log/00000000000000000000.json", "12345"u8.ToArray(), Ct);

        var files = new List<DeltaStoreFile>();
        await foreach (var file in store.ListAsync("_delta_log/", "", Ct))
            files.Add(file);

        files.Should().ContainSingle().Which.Size.Should().Be(5);
    }

    [Fact]
    public async Task A_Missing_File_Reads_As_Null_And_Deletes_Without_Fault()
    {
        var store = new LocalDeltaStore(_dir);

        (await store.ReadAllBytesAsync("_delta_log/00000000000000000000.json", Ct)).Should().BeNull();
        (await store.ReadAllBytesAsync("absent/dir/file", Ct)).Should().BeNull();
        await store.DeleteAsync("_delta_log/00000000000000000000.json", Ct);
        await store.DeleteAsync("absent/dir/file", Ct);
        (await List(store, "_delta_log/", "")).Should().BeEmpty();
    }

    [Fact]
    public async Task A_Deleted_File_Is_Gone()
    {
        var store = new LocalDeltaStore(_dir);
        await store.CreateIfAbsentAsync("part-0.parquet", "x"u8.ToArray(), Ct);

        await store.DeleteAsync("part-0.parquet", Ct);

        (await store.ReadAllBytesAsync("part-0.parquet", Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData("")]
    [InlineData("../outside.json")]
    [InlineData("_delta_log/../../outside.json")]
    [InlineData("/etc/passwd")]
    [InlineData("./part-0.parquet")]
    public async Task A_Key_That_Leaves_The_Table_Is_Refused(string key)
    {
        var store = new LocalDeltaStore(_dir);

        var create = () => store.CreateIfAbsentAsync(key, "x"u8.ToArray(), Ct);
        var read = () => store.ReadAllBytesAsync(key, Ct);

        await create.Should().ThrowAsync<ArgumentException>();
        await read.Should().ThrowAsync<ArgumentException>();
        File.Exists(Path.Combine(Path.GetDirectoryName(_dir)!, "outside.json")).Should().BeFalse();
    }

    private static async Task<List<string>> List(IDeltaStore store, string prefix, string startFrom)
    {
        var keys = new List<string>();
        await foreach (var file in store.ListAsync(prefix, startFrom, Ct))
            keys.Add(file.Key);
        return keys;
    }
}
