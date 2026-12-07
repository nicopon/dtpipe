using System.Text.Json;
using Apache.Arrow;
using AwesomeAssertions;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Delta;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Microsoft.Extensions.Logging;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// The classic checkpoint the writer leaves every <c>delta.checkpointInterval</c> versions, and a table that another
/// engine's OPTIMIZE or VACUUM changes while a run writes.
/// </summary>
public sealed class DeltaCheckpointTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-delta-checkpoint-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static readonly PipeColumnInfo[] IdLabel = [new("id", typeof(int), true), new("label", typeof(string), true)];

    private string Table(string name = "t") => Path.Combine(_dir, name);

    [Fact]
    public async Task A_Table_Is_Checkpointed_At_Each_Multiple_Of_The_Default_Interval_And_Replays_To_The_Same_State()
    {
        var table = Table();
        await WriteAsync(table, [[0, "first"]]);
        for (var v = 1; v <= 9; v++) await WriteAsync(table, [[v, "a"]]);
        Checkpoints(table).Should().BeEmpty("version 9 is not a multiple of 10");

        await WriteAsync(table, [[10, "truncated"]], DeltaWriteStrategy.Truncate);
        Checkpoints(table).Should().Equal("00000000000000000010.checkpoint.parquet");
        var last = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(table, DeltaLogFile.LastCheckpointKey))).RootElement;
        last.GetProperty("version").GetInt64().Should().Be(10);
        last.GetProperty("numOfAddFiles").GetInt32().Should().Be(1);

        for (var v = 11; v <= 20; v++) await WriteAsync(table, [[v, "b"]], v == 15 ? DeltaWriteStrategy.Truncate : null);
        Checkpoints(table).Should().Equal("00000000000000000010.checkpoint.parquet", "00000000000000000020.checkpoint.parquet");

        var withCheckpoint = (await Replay(table))!;
        var logOnly = (await Replay(CopyOfLogOnly(table)))!;
        withCheckpoint.Version.Should().Be(20);
        Describe(withCheckpoint).Should().Be(Describe(logOnly));
        withCheckpoint.Tombstones.Should().NotBeEmpty("the Truncates left tombstones inside the retention");
        withCheckpoint.Files.Should().HaveCount(6);

        var rows = new List<DeltaAction>();
        await foreach (var action in DeltaCheckpoint.ReadAsync(new LocalDeltaStore(table), DeltaLogFile.CommitKey(20).Replace(".json", ".checkpoint.parquet"), Ct))
            rows.Add(action);
        rows.Count(a => a.Add is not null).Should().Be(6);
        rows.Count(a => a.Remove is not null).Should().Be(withCheckpoint.Tombstones.Count);
        rows.Should().ContainSingle(a => a.Protocol != null).And.ContainSingle(a => a.Metadata != null);
        rows.Where(a => a.Remove is not null).Should().OnlyContain(a => a.Remove!.Stats == null && a.Remove.Tags == null);
    }

    [Fact]
    public async Task The_Interval_And_The_Tombstone_Retention_Come_From_The_Table()
    {
        var table = Table();
        await WriteAsync(table, [[0, "a"]]);
        SetConfiguration(table, 1, new Dictionary<string, string?>
        {
            ["delta.checkpointInterval"] = "2",
            ["delta.deletedFileRetentionDuration"] = "interval 0 seconds",
        });
        await WriteAsync(table, [[1, "b"]], DeltaWriteStrategy.Truncate);

        Checkpoints(table).Should().Equal("00000000000000000002.checkpoint.parquet");
        var snapshot = (await Replay(table))!;
        snapshot.Tombstones.Should().BeEmpty("the checkpoint holds none");
        var rows = new List<DeltaAction>();
        await foreach (var action in DeltaCheckpoint.ReadAsync(new LocalDeltaStore(table), "_delta_log/00000000000000000002.checkpoint.parquet", Ct))
            rows.Add(action);
        rows.Should().NotContain(a => a.Remove != null, "a retention of nothing expires every tombstone");
        rows.Count(a => a.Add != null).Should().Be(1);
    }

    [Theory]
    [InlineData("interval 1 week", 7 * 24 * 3600.0)]
    [InlineData("interval 36 hours", 36 * 3600.0)]
    [InlineData("interval 1 day 12 hours", 36 * 3600.0)]
    [InlineData("2 days", 2 * 24 * 3600.0)]
    [InlineData("interval 0 seconds", 0.0)]
    [InlineData("a while", 7 * 24 * 3600.0)]
    public void The_Retention_Reads_As_Delta_Spells_It(string text, double seconds)
    {
        var metadata = new DeltaMetadata { Configuration = new Dictionary<string, string?> { ["delta.deletedFileRetentionDuration"] = text } };

        DeltaCheckpointWriter.RetentionOf(metadata).TotalSeconds.Should().Be(seconds);
    }

    [Fact]
    public async Task A_Checkpoint_That_Cannot_Be_Written_Is_A_Warning_And_The_Run_Commits()
    {
        var table = Table();
        await WriteAsync(table, [[0, "a"]]);
        SetConfiguration(table, 1, new Dictionary<string, string?> { ["delta.checkpointInterval"] = "2" });
        var logger = new RecordingLogger();
        var store = new FailingCheckpointStore(new LocalDeltaStore(table));

        await using (var writer = new DeltaDataWriter(store, new DeltaWriterOptions(), logger))
        {
            await writer.InitializeAsync(IdLabel, Ct);
            await writer.WriteRecordBatchAsync(Batch([1, "b"]), Ct);
            await writer.CompleteAsync(Ct);
        }

        Log(table).Should().Contain("00000000000000000002.json");
        Checkpoints(table).Should().BeEmpty();
        File.Exists(Path.Combine(table, DeltaLogFile.LastCheckpointKey)).Should().BeFalse();
        logger.Warnings.Should().ContainSingle().Which.Should().Contain("version 2").And.Contain("commit is made");
    }

    [Fact]
    public async Task A_Table_Whose_Checkpoints_Follow_The_V2_Spec_Gets_None_And_A_Warning()
    {
        var table = Table();
        await WriteAsync(table, [[0, "a"]]);
        SetConfiguration(table, 1, new Dictionary<string, string?> { ["delta.checkpointInterval"] = "2", ["delta.checkpointPolicy"] = "v2" });
        var logger = new RecordingLogger();

        await using (var writer = new DeltaDataWriter(new LocalDeltaStore(table), new DeltaWriterOptions(), logger))
        {
            await writer.InitializeAsync(IdLabel, Ct);
            await writer.WriteRecordBatchAsync(Batch([1, "b"]), Ct);
            await writer.CompleteAsync(Ct);
        }

        Checkpoints(table).Should().BeEmpty();
        logger.Warnings.Should().ContainSingle().Which.Should().Contain("V2");
    }

    [Fact]
    public async Task An_Append_Beaten_By_An_Optimize_Retries_And_Loses_No_Row()
    {
        var table = Table();
        await WriteAsync(table, [[1, "a"], [2, "b"]]);
        await using var append = Writer(table);
        await append.InitializeAsync(IdLabel, Ct);
        await append.WriteRecordBatchAsync(Batch([3, "c"]), Ct);

        var compacted = Optimize(table, 1);
        await append.CompleteAsync(Ct);

        Log(table).Should().Equal("00000000000000000000.json", "00000000000000000001.json", "00000000000000000002.json");
        var snapshot = (await Replay(table))!;
        snapshot.Files.Keys.Should().Contain(compacted).And.HaveCount(2);
        (await Ids(table)).Should().Equal(1, 2, 3);
        Commit(table, 2).Should().NotContain(a => a.Protocol != null || a.Metadata != null);
    }

    [Fact]
    public async Task A_Truncate_Beaten_By_An_Optimize_Fails_Naming_The_Version_And_Removes_No_Data_File()
    {
        var table = Table();
        await WriteAsync(table, [[1, "a"], [2, "b"]]);
        var truncate = Writer(table, DeltaWriteStrategy.Truncate);
        string compacted;
        try
        {
            await truncate.InitializeAsync(IdLabel, Ct);
            await truncate.WriteRecordBatchAsync(Batch([9, "z"]), Ct);
            compacted = Optimize(table, 1);

            var complete = async () => await truncate.CompleteAsync(Ct);

            (await complete.Should().ThrowAsync<DeltaCommitConflictException>()).Which.Message.Should().Contain("version 1");
        }
        finally
        {
            await truncate.DisposeAsync();
        }

        Log(table).Should().HaveCount(2);
        (await Replay(table))!.Files.Keys.Should().Equal(compacted);
        (await Ids(table)).Should().Equal(1, 2);
        Directory.GetFiles(table, "*.parquet").Should().HaveCount(2, "the optimized file and the one it replaced; the beaten run's own is deleted");
    }

    private static string Describe(DeltaSnapshot s)
        => JsonSerializer.Serialize(new
        {
            s.Version,
            Protocol = JsonSerializer.Serialize(s.Protocol),
            Metadata = JsonSerializer.Serialize(s.Metadata),
            Files = s.Files.OrderBy(f => f.Key, StringComparer.Ordinal).Select(f => JsonSerializer.Serialize(f.Value)),
            Transactions = s.Transactions.OrderBy(f => f.Key, StringComparer.Ordinal).Select(f => JsonSerializer.Serialize(f.Value)),
            Domains = s.Domains.OrderBy(f => f.Key, StringComparer.Ordinal).Select(f => JsonSerializer.Serialize(f.Value)),
        });

    /// <summary>A copy of the log without any checkpoint: its replay is the log's alone.</summary>
    private string CopyOfLogOnly(string table)
    {
        var copy = Table("log-only");
        Directory.CreateDirectory(Path.Combine(copy, "_delta_log"));
        foreach (var file in Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.json"))
            File.Copy(file, Path.Combine(copy, "_delta_log", Path.GetFileName(file)));
        return copy;
    }

    /// <summary>
    /// A commit as delta-rs writes an OPTIMIZE: every active file removed with <c>dataChange</c> false, one file added
    /// holding their rows, neither the protocol nor the metadata touched. Returns the added file's path.
    /// </summary>
    private string Optimize(string table, long version)
    {
        var snapshot = Replay(table).GetAwaiter().GetResult()!;
        var source = snapshot.Files.Values.Single();
        var path = $"part-optimized-{Guid.NewGuid()}-c000.zstd.parquet";
        File.Copy(Path.Combine(table, source.Path), Path.Combine(table, path));
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var actions = new List<DeltaAction>
        {
            new() { Remove = new DeltaRemoveFile { Path = source.Path, DeletionTimestamp = now, DataChange = false, PartitionValues = new Dictionary<string, string?>(), Size = source.Size } },
            new() { Add = new DeltaAddFile { Path = path, Size = source.Size, ModificationTime = now, DataChange = false, Stats = source.Stats } },
            new() { CommitInfo = new DeltaCommitInfo { Timestamp = now, Operation = "OPTIMIZE", EngineInfo = "delta-rs:py-1.2.1" } },
        };
        File.WriteAllBytes(Path.Combine(table, DeltaLogFile.CommitKey(version)), DeltaLogJson.WriteActions(actions));
        return path;
    }

    /// <summary>A commit of <c>metaData</c> alone that changes the table's configuration, as another engine's ALTER would.</summary>
    private void SetConfiguration(string table, long version, Dictionary<string, string?> configuration)
    {
        var current = Replay(table).GetAwaiter().GetResult()!.Metadata;
        var metadata = new DeltaMetadata
        {
            Id = current.Id, Format = current.Format, SchemaString = current.SchemaString, CreatedTime = current.CreatedTime,
            PartitionColumns = current.PartitionColumns, Configuration = configuration,
        };
        File.WriteAllBytes(Path.Combine(table, DeltaLogFile.CommitKey(version)), DeltaLogJson.WriteActions(
        [
            new DeltaAction { CommitInfo = new DeltaCommitInfo { Operation = "SET TBLPROPERTIES" } },
            new DeltaAction { Metadata = metadata },
        ]));
    }

    private static DeltaDataWriter Writer(string table, DeltaWriteStrategy? strategy = null)
        => new(new LocalDeltaStore(table), new DeltaWriterOptions { Strategy = strategy });

    private static async Task WriteAsync(string table, object?[][] rows, DeltaWriteStrategy? strategy = null)
    {
        await using var writer = Writer(table, strategy);
        await writer.InitializeAsync(IdLabel, Ct);
        await writer.WriteRecordBatchAsync(Batch(rows), Ct);
        await writer.CompleteAsync(Ct);
    }

    private static RecordBatch Batch(params object?[][] rows)
    {
        var schema = ArrowSchemaFactory.Create(IdLabel);
        var builders = schema.FieldsList.Select(f => ArrowTypeMapper.CreateBuilder(f.DataType)).ToList();
        foreach (var row in rows)
            for (var i = 0; i < builders.Count; i++)
                ArrowTypeMapper.AppendValue(builders[i], row[i]);
        return new RecordBatch(schema, builders.Select(ArrowTypeMapper.BuildArray), rows.Length);
    }

    private static string[] Log(string table)
        => Directory.GetFiles(Path.Combine(table, "_delta_log"), "*.json").Select(f => Path.GetFileName(f)).Order(StringComparer.Ordinal).ToArray();

    private static string[] Checkpoints(string table)
    {
        var log = Path.Combine(table, "_delta_log");
        return Directory.GetFiles(log, "*.checkpoint.parquet").Select(f => Path.GetFileName(f)).Order(StringComparer.Ordinal).ToArray();
    }

    private static IReadOnlyList<DeltaAction> Commit(string table, long version)
        => DeltaLogJson.ReadActions(File.ReadAllBytes(Path.Combine(table, DeltaLogFile.CommitKey(version))), "test");

    private static Task<DeltaSnapshot?> Replay(string table) => DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(table), Ct);

    private static async Task<List<int>> Ids(string table)
    {
        var ids = new List<int>();
        using var duck = new global::DuckDB.NET.Data.DuckDBConnection("DataSource=:memory:");
        duck.Open();
        foreach (var file in (await Replay(table))!.Files.Keys)
        {
            using var command = duck.CreateCommand();
            command.CommandText = $"SELECT id FROM read_parquet('{Path.Combine(table, file)}')";
            using var reader = command.ExecuteReader();
            while (reader.Read()) ids.Add(reader.GetInt32(0));
        }
        return ids.Order().ToList();
    }

    /// <summary>A store whose checkpoint cannot be written.</summary>
    private sealed class FailingCheckpointStore(IDeltaStore inner) : IDeltaStore
    {
        public string Location => inner.Location;
        public IAsyncEnumerable<DeltaStoreFile> ListAsync(string prefix, string startFrom, CancellationToken ct) => inner.ListAsync(prefix, startFrom, ct);
        public Task<byte[]?> ReadAllBytesAsync(string key, CancellationToken ct) => inner.ReadAllBytesAsync(key, ct);
        public ReaderInput OpenRead(string key) => inner.OpenRead(key);

        public WriterOutput OpenWrite(string key)
            => key.Contains(".checkpoint.") ? throw new IOException("the disk refused the checkpoint") : inner.OpenWrite(key);

        public Task<bool> CreateIfAbsentAsync(string key, ReadOnlyMemory<byte> content, CancellationToken ct) => inner.CreateIfAbsentAsync(key, content, ct);
        public Task DeleteAsync(string key, CancellationToken ct) => inner.DeleteAsync(key, ct);
    }

    private sealed class RecordingLogger : ILogger
    {
        public List<string> Warnings { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning) Warnings.Add(formatter(state, exception));
        }
    }
}
