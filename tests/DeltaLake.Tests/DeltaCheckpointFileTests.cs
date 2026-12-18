using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;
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

    /// <summary>
    /// A decimal of a checkpoint's parsed statistics, which an engine stores at the width its precision takes, reads at its
    /// exact value, at its column's scale: no width is refused and none rounded, past what a System.Decimal holds included.
    /// </summary>
    [Theory]
    [InlineData(9, 2, "1234567.89")]
    [InlineData(10, 2, "12345678.90")]
    [InlineData(18, 18, "-0.000000000000000005")]
    [InlineData(38, 30, "12345678.901234567890123456789012345678")]
    [InlineData(76, 3, "-1234567890123456789012345678901234567890123456789012345678901234567890123.456")]
    public async Task A_Decimal_Statistic_Of_A_Checkpoint_Reads_At_Its_Exact_Value(int precision, int scale, string value)
    {
        IArrowType type = precision <= 38 ? new Decimal128Type(precision, scale) : new Decimal256Type(precision, scale);
        var width = precision <= 38 ? 16 : 32;
        var unscaled = BigInteger.Parse(value.Replace(".", ""), System.Globalization.CultureInfo.InvariantCulture);
        var store = await WithParsedStatisticAsync(type, Cells(width, unscaled.ToByteArray(), unscaled.Sign < 0 ? (byte)0xFF : (byte)0));

        var lines = new List<string>();
        await foreach (var (line, _) in DeltaCheckpoint.ReadLinesAsync(store, PartitionedCheckpoint, Ct))
            lines.Add(System.Text.Encoding.UTF8.GetString(line.Span));

        lines.Where(l => l.Contains("\"stats_parsed\"")).Should().HaveCount(3)
            .And.AllSatisfy(l => l.Should().Contain($"\"minValues\":{{\"amount\":{value}}}"));
        (await DeltaLogReplay.ReadLatestAsync(store, Ct))!.Files.Should().HaveCount(4);
    }

    [Fact]
    public async Task A_Checkpoint_Column_With_No_Json_Form_Is_Refused_Naming_The_Table_And_The_Column()
    {
        var store = await WithParsedStatisticAsync(new Time64Type(Apache.Arrow.Types.TimeUnit.Microsecond), Cells(8, BitConverter.GetBytes(3_600_000_000L), 0));

        var read = async () => { await foreach (var _ in DeltaCheckpoint.ReadAsync(store, PartitionedCheckpoint, Ct)) { } };

        (await read.Should().ThrowAsync<NotSupportedException>()).Which.Message
            .Should().Contain($"'{store.Location}'").And.Contain("'add.stats_parsed.minValues.amount'");
    }

    [Fact]
    public async Task A_Checkpoint_Commits_Each_Output_Before_Disposing_Its_Stream()
    {
        var table = DeltaFixtures.CopyTo("checkpointed", _dir);
        var local = new LocalDeltaStore(table);
        File.Delete(Path.Combine(table, "_delta_log", "_last_checkpoint"));
        var snapshot = await DeltaLogReplay.ReadLatestAsync(local, Ct);
        var store = new CommitBeforeDisposeStore(local);

        await DeltaCheckpointWriter.WriteAsync(store, snapshot!, DateTimeOffset.UtcNow, Ct);

        store.CommittedKeys.Should().Contain(DeltaLogFile.VersionPrefix(snapshot!.Version) + ".checkpoint.parquet")
            .And.Contain(DeltaLogFile.LastCheckpointKey);
    }

    private sealed class CommitBeforeDisposeStore(IDeltaStore inner) : IDeltaStore
    {
        public List<string> CommittedKeys { get; } = [];
        public string Location => inner.Location;
        public IAsyncEnumerable<DeltaStoreFile> ListAsync(string prefix, string? startFrom = null, CancellationToken ct = default)
            => inner.ListAsync(prefix, startFrom, ct);
        public Task<byte[]?> ReadAllBytesAsync(string key, CancellationToken ct = default) => inner.ReadAllBytesAsync(key, ct);
        public DeltaStoreInput OpenRead(string key) => inner.OpenRead(key);
        public Task<bool> CreateIfAbsentAsync(string key, ReadOnlyMemory<byte> content, CancellationToken ct = default)
            => inner.CreateIfAbsentAsync(key, content, ct);
        public Task DeleteAsync(string key, CancellationToken ct = default) => inner.DeleteAsync(key, ct);
        public DeltaStoreOutput OpenWrite(string key) => new GuardedOutput(key, inner.OpenWrite(key), CommittedKeys);

        private sealed class GuardedOutput(string key, DeltaStoreOutput inner, List<string> committed) : DeltaStoreOutput
        {
            private GuardedStream? _stream;

            public override Stream Open() => _stream = new GuardedStream(inner.Open());

            public override async ValueTask CommitAsync(CancellationToken ct = default)
            {
                if (_stream is { Disposed: true })
                    throw new ObjectDisposedException(nameof(GuardedStream), $"'{key}' was disposed before CommitAsync.");
                await inner.CommitAsync(ct).ConfigureAwait(false);
                committed.Add(key);
            }

            public override ValueTask AbandonAsync() => inner.AbandonAsync();
            public override void Discard() => inner.Discard();
        }

        private sealed class GuardedStream(Stream inner) : Stream
        {
            public bool Disposed { get; private set; }
            public override bool CanRead => false;
            public override bool CanSeek => inner.CanSeek;
            public override bool CanWrite => !Disposed;
            public override long Length => inner.Length;
            public override long Position { get => inner.Position; set => inner.Position = value; }
            public override void Flush() => inner.Flush();
            public override Task FlushAsync(CancellationToken ct) => inner.FlushAsync(ct);
            public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
            public override long Seek(long offset, SeekOrigin origin) => inner.Seek(offset, origin);
            public override void SetLength(long value) => inner.SetLength(value);
            public override void Write(byte[] buffer, int offset, int count) => inner.Write(buffer, offset, count);
            public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken ct = default) => inner.WriteAsync(buffer, ct);
            protected override void Dispose(bool disposing) { Disposed = true; if (disposing) inner.Dispose(); base.Dispose(disposing); }
            public override async ValueTask DisposeAsync() { Disposed = true; await inner.DisposeAsync().ConfigureAwait(false); }
        }
    }

    private const string PartitionedCheckpoint = "_delta_log/00000000000000000000.checkpoint.parquet";

    // The bytes of one cell of the given width, little-endian, repeated for each of the checkpoint's five rows.
    private static ArrowBuffer Cells(int width, byte[] cell, byte fill)
    {
        var bytes = new byte[5 * width];
        for (var row = 0; row < 5; row++)
            for (var at = 0; at < width; at++)
                bytes[row * width + at] = at < cell.Length ? cell[at] : fill;
        return new ArrowBuffer(bytes);
    }

    /// <summary>
    /// The <c>partitioned</c> table, whose checkpoint delta-rs wrote, with <c>add.stats_parsed.minValues.amount</c> of
    /// <paramref name="type"/> added to that checkpoint, as an engine writes the statistics of a column of that type as a
    /// struct (Databricks does by default). No Arrow schema goes into the file: the type is read off its Parquet column.
    /// </summary>
    private async Task<LocalDeltaStore> WithParsedStatisticAsync(IArrowType type, ArrowBuffer cells)
    {
        var table = DeltaFixtures.CopyTo("partitioned", _dir);
        var path = Path.Combine(table, PartitionedCheckpoint);

        RecordBatch read;
        await using (var stream = File.OpenRead(path))
        {
            using var file = new StreamRandomAccessFile(stream);
            await using var reader = new ParquetFileReader(file, ownsFile: false);
            var batches = new List<RecordBatch>();
            await foreach (var batch in reader.ReadAllAsync(cancellationToken: Ct)) batches.Add(batch);
            read = batches.Should().ContainSingle().Subject;
        }

        using (read)
        {
            var at = read.Schema.GetFieldIndex("add");
            var add = (StructArray)read.Column(at);
            var addType = (StructType)add.Data.DataType;
            var amounts = new StructType([new Field("amount", type, true)]);
            var statsType = new StructType([new Field("numRecords", Int64Type.Default, true), new Field("minValues", amounts, true)]);
            var stats = new StructArray(statsType, read.Length,
                [
                    new Int64Array.Builder().AppendRange(Enumerable.Repeat(1L, read.Length)).Build(),
                    new StructArray(amounts, read.Length, [ArrowArrayFactory.BuildArray(new ArrayData(type, read.Length, 0, 0, [ArrowBuffer.Empty, cells]))], ArrowBuffer.Empty),
                ],
                add.NullBitmapBuffer, add.NullCount);
            var withStats = new StructArray(new StructType([.. addType.Fields, new Field("stats_parsed", statsType, true)]), read.Length,
                [.. add.Fields, stats], add.NullBitmapBuffer, add.NullCount, add.Offset);

            var fields = read.Schema.FieldsList.ToList();
            fields[at] = new Field("add", withStats.Data.DataType, true);
            var columns = Enumerable.Range(0, read.ColumnCount).Select(i => i == at ? withStats : read.Column(i)).ToList();

            await using var stream = File.Create(path);
            await using var writer = new ParquetFileWriter(new StreamSequentialFile(stream), ownsFile: false, new ParquetWriteOptions { WriteArrowSchema = false });
            var schema = new Schema(fields, null);
            writer.DeclareSchema(schema);
            await writer.WriteBatchAsync(new RecordBatch(schema, columns, read.Length), Ct);
            await writer.CloseAsync(Ct);
        }

        return new LocalDeltaStore(table);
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
