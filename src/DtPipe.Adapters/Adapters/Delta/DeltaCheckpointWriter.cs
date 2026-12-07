using System.Buffers;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using Parquet;
using Parquet.Serialization;
using System.Text.Json.Serialization;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// Writes the classic checkpoint of a table's snapshot, <c>_delta_log/&lt;version&gt;.checkpoint.parquet</c>, then
/// <c>_last_checkpoint</c>, which names it.
/// </summary>
/// <remarks>
/// <para>
/// <b>What it holds.</b> One row per action: the protocol, the metadata, the transactions, the domains, every active
/// file with its statistics, and the tombstones the table's retention
/// (<c>delta.deletedFileRetentionDuration</c>) has not expired, without their statistics or tags, which the protocol
/// leaves to the commit files. A reader replays the checkpoint, then the commits after it, to the same state as the
/// whole log gives: <see cref="DeltaCheckpoint"/> reads it back, as Spark and delta-rs do.
/// </para>
/// <para>
/// <b>Every column is optional,</b> as Spark declares them: delta-rs reads that, and a class's nullability is the
/// definition level of the file, which a reader that declares a field required would otherwise have to match.
/// </para>
/// <para>
/// <b>What it does not write.</b> A table whose checkpoints follow the V2 spec, or that asks for its statistics as a
/// struct (<c>delta.checkpoint.writeStatsAsStruct</c>), gets none: <see cref="WhyNone"/> says why, and the run
/// warns. No sidecar, no multi-part checkpoint.
/// </para>
/// <para>
/// A checkpoint is replaced by whoever writes the same version last, which the protocol allows: both hold the same
/// state. It is published by the store's own output: complete at once on an object store, written in place in a
/// directory, where a concurrent local reader can meet it half written.
/// </para>
/// </remarks>
internal static partial class DeltaCheckpointWriter
{
    /// <summary>The versions between two checkpoints when the table sets no <c>delta.checkpointInterval</c>.</summary>
    internal const int DefaultInterval = 10;

    internal static readonly TimeSpan DefaultTombstoneRetention = TimeSpan.FromDays(7);

    /// <summary>True when <paramref name="version"/> is one the table checkpoints: a multiple of its interval, never 0.</summary>
    public static bool IsDue(DeltaMetadata metadata, long version)
        => version > 0 && version % IntervalOf(metadata) == 0;

    /// <summary>Why this table gets no classic checkpoint, or null when it gets one.</summary>
    public static string? WhyNone(DeltaProtocol protocol, DeltaMetadata metadata)
    {
        if ((protocol.ReaderFeatures ?? []).Concat(protocol.WriterFeatures ?? []).Contains("v2Checkpoint")
            || string.Equals(Setting(metadata, "delta.checkpointPolicy"), "v2", StringComparison.OrdinalIgnoreCase))
            return "the table's checkpoints follow the V2 spec, which dtpipe does not write";
        if (metadata.IsEnabled("delta.checkpoint.writeStatsAsStruct"))
            return "the table asks for its statistics as a struct (delta.checkpoint.writeStatsAsStruct), which dtpipe does not write";
        return null;
    }

    internal static int IntervalOf(DeltaMetadata metadata)
        => int.TryParse(Setting(metadata, "delta.checkpointInterval"), NumberStyles.None, CultureInfo.InvariantCulture, out var interval) && interval > 0
            ? interval
            : DefaultInterval;

    /// <summary>
    /// How long a tombstone stays in a checkpoint: <c>delta.deletedFileRetentionDuration</c>, written as Delta does
    /// (<c>interval 1 week</c>, <c>interval 36 hours</c>), or a week when the table sets none or sets one this cannot read.
    /// </summary>
    internal static TimeSpan RetentionOf(DeltaMetadata metadata)
    {
        var text = Setting(metadata, "delta.deletedFileRetentionDuration");
        if (text is null) return DefaultTombstoneRetention;

        var match = IntervalText().Match(text);
        if (!match.Success) return DefaultTombstoneRetention;

        var total = TimeSpan.Zero;
        foreach (Match part in IntervalPart().Matches(match.Groups["parts"].Value))
        {
            var amount = double.Parse(part.Groups["n"].ValueSpan, NumberStyles.Float, CultureInfo.InvariantCulture);
            total += part.Groups["unit"].Value.ToLowerInvariant() switch
            {
                "week" => TimeSpan.FromDays(7 * amount),
                "day" => TimeSpan.FromDays(amount),
                "hour" => TimeSpan.FromHours(amount),
                "minute" => TimeSpan.FromMinutes(amount),
                "second" => TimeSpan.FromSeconds(amount),
                _ => TimeSpan.FromMilliseconds(amount),
            };
        }
        return total;
    }

    /// <summary>
    /// Writes the checkpoint of <paramref name="snapshot"/>, then <c>_last_checkpoint</c>; does nothing when
    /// <c>_last_checkpoint</c> already names this version or a later one. A checkpoint that fails is deleted, as best
    /// as it can, so that no reader meets half of one.
    /// </summary>
    public static async Task WriteAsync(IDeltaStore store, DeltaSnapshot snapshot, DateTimeOffset now, CancellationToken ct)
    {
        var current = await store.ReadAllBytesAsync(DeltaLogFile.LastCheckpointKey, ct).ConfigureAwait(false) is { } bytes
            ? DeltaLogJson.ReadLastCheckpoint(bytes)
            : null;
        if (current is not null && current.Version >= snapshot.Version) return;

        var key = DeltaLogFile.VersionPrefix(snapshot.Version) + ".checkpoint.parquet";
        var rows = Rows(snapshot, now).ToList();
        var output = new CountingOutput(store.OpenWrite(key));
        try
        {
            await using (var stream = output.Open())
            {
                await ParquetSerializer.SerializeAsync(rows, stream, cancellationToken: ct).ConfigureAwait(false);
            }
            await output.CommitAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            await output.AbandonAsync().ConfigureAwait(false);
            output.Discard();
            try { await store.DeleteAsync(key, CancellationToken.None).ConfigureAwait(false); }
            catch { /* best effort: _last_checkpoint does not name it */ }
            throw;
        }

        await WriteLastCheckpointAsync(store, snapshot, rows.Count, output.Written, ct).ConfigureAwait(false);
    }

    private static async Task WriteLastCheckpointAsync(IDeltaStore store, DeltaSnapshot snapshot, int size, long sizeInBytes, CancellationToken ct)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteNumber("version", snapshot.Version);
            writer.WriteNumber("size", size);
            writer.WriteNumber("sizeInBytes", sizeInBytes);
            writer.WriteNumber("numOfAddFiles", snapshot.Files.Count);
            writer.WriteEndObject();
        }

        var output = store.OpenWrite(DeltaLogFile.LastCheckpointKey);
        try
        {
            await using (var stream = output.Open())
                await stream.WriteAsync(buffer.WrittenMemory, ct).ConfigureAwait(false);
            await output.CommitAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            await output.AbandonAsync().ConfigureAwait(false);
            throw;
        }
    }

    private static IEnumerable<CheckpointRow> Rows(DeltaSnapshot snapshot, DateTimeOffset now)
    {
        var metadata = snapshot.Metadata;
        var withStats = !string.Equals(Setting(metadata, "delta.checkpoint.writeStatsAsJson"), "false", StringComparison.OrdinalIgnoreCase);

        yield return new CheckpointRow { Protocol = ProtocolRow.From(snapshot.Protocol) };
        yield return new CheckpointRow { MetaData = MetaDataRow.From(metadata) };
        foreach (var transaction in snapshot.Transactions.Values)
            yield return new CheckpointRow { Txn = new TxnRow { AppId = transaction.AppId, Version = transaction.Version, LastUpdated = transaction.LastUpdated } };
        foreach (var domain in snapshot.Domains.Values)
            yield return new CheckpointRow { DomainMetadata = new DomainRow { Domain = domain.Domain, Configuration = domain.Configuration, Removed = false } };
        foreach (var file in snapshot.Files.Values)
            yield return new CheckpointRow { Add = AddRow.From(file, withStats) };

        var expiry = now.ToUnixTimeMilliseconds() - (long)RetentionOf(metadata).TotalMilliseconds;
        foreach (var tombstone in snapshot.Tombstones.Values.Where(t => t.DeletionTimestamp > expiry))
            yield return new CheckpointRow { Remove = RemoveRow.From(tombstone) };
    }

    private static string? Setting(DeltaMetadata metadata, string key)
        => metadata.Configuration.TryGetValue(key, out var value) ? value : null;

    [GeneratedRegex(@"^\s*(?:interval\s+)?(?<parts>(?:\d+(?:\.\d+)?\s*(?:week|day|hour|minute|second|millisecond)s?\s*)+)$",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex IntervalText();

    [GeneratedRegex(@"(?<n>\d+(?:\.\d+)?)\s*(?<unit>week|day|hour|minute|second|millisecond)s?",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex IntervalPart();

    /// <summary>One row of the checkpoint: the one action it stands for is set, every other column is null.</summary>
    internal sealed class CheckpointRow
    {
        [JsonPropertyName("txn")] public TxnRow? Txn { get; set; }
        [JsonPropertyName("add")] public AddRow? Add { get; set; }
        [JsonPropertyName("remove")] public RemoveRow? Remove { get; set; }
        [JsonPropertyName("metaData")] public MetaDataRow? MetaData { get; set; }
        [JsonPropertyName("protocol")] public ProtocolRow? Protocol { get; set; }
        [JsonPropertyName("domainMetadata")] public DomainRow? DomainMetadata { get; set; }
    }

    internal sealed class TxnRow
    {
        [JsonPropertyName("appId")] public string? AppId { get; set; }
        [JsonPropertyName("version")] public long? Version { get; set; }
        [JsonPropertyName("lastUpdated")] public long? LastUpdated { get; set; }
    }

    internal sealed class DomainRow
    {
        [JsonPropertyName("domain")] public string? Domain { get; set; }
        [JsonPropertyName("configuration")] public string? Configuration { get; set; }
        [JsonPropertyName("removed")] public bool? Removed { get; set; }
    }

    internal sealed class ProtocolRow
    {
        [JsonPropertyName("minReaderVersion")] public int? MinReaderVersion { get; set; }
        [JsonPropertyName("minWriterVersion")] public int? MinWriterVersion { get; set; }
        [JsonPropertyName("readerFeatures")] public List<string>? ReaderFeatures { get; set; }
        [JsonPropertyName("writerFeatures")] public List<string>? WriterFeatures { get; set; }

        public static ProtocolRow From(DeltaProtocol protocol) => new()
        {
            MinReaderVersion = protocol.MinReaderVersion,
            MinWriterVersion = protocol.MinWriterVersion,
            // A version 3 reader and a version 7 writer name their features, even none: a null there would say the table has no list.
            ReaderFeatures = protocol.MinReaderVersion >= 3 ? [.. protocol.ReaderFeatures ?? []] : null,
            WriterFeatures = protocol.MinWriterVersion >= 7 ? [.. protocol.WriterFeatures ?? []] : null,
        };
    }

    internal sealed class FormatRow
    {
        [JsonPropertyName("provider")] public string? Provider { get; set; }
        [JsonPropertyName("options")] public Dictionary<string, string?>? Options { get; set; }
    }

    internal sealed class MetaDataRow
    {
        [JsonPropertyName("id")] public string? Id { get; set; }
        [JsonPropertyName("name")] public string? Name { get; set; }
        [JsonPropertyName("description")] public string? Description { get; set; }
        [JsonPropertyName("format")] public FormatRow? Format { get; set; }
        [JsonPropertyName("schemaString")] public string? SchemaString { get; set; }
        [JsonPropertyName("partitionColumns")] public List<string>? PartitionColumns { get; set; }
        [JsonPropertyName("createdTime")] public long? CreatedTime { get; set; }
        [JsonPropertyName("configuration")] public Dictionary<string, string?>? Configuration { get; set; }

        public static MetaDataRow From(DeltaMetadata metadata) => new()
        {
            Id = metadata.Id,
            Name = metadata.Name,
            Description = metadata.Description,
            Format = new FormatRow { Provider = metadata.Format.Provider, Options = new Dictionary<string, string?>(metadata.Format.Options) },
            SchemaString = metadata.SchemaString,
            PartitionColumns = [.. metadata.PartitionColumns],
            CreatedTime = metadata.CreatedTime,
            Configuration = new Dictionary<string, string?>(metadata.Configuration),
        };
    }

    internal sealed class DeletionVectorRow
    {
        [JsonPropertyName("storageType")] public string? StorageType { get; set; }
        [JsonPropertyName("pathOrInlineDv")] public string? PathOrInlineDv { get; set; }
        [JsonPropertyName("offset")] public int? Offset { get; set; }
        [JsonPropertyName("sizeInBytes")] public int? SizeInBytes { get; set; }
        [JsonPropertyName("cardinality")] public long? Cardinality { get; set; }

        public static DeletionVectorRow? From(DeltaDeletionVector? vector) => vector is null ? null : new()
        {
            StorageType = vector.StorageType,
            PathOrInlineDv = vector.PathOrInlineDv,
            Offset = vector.Offset,
            SizeInBytes = vector.SizeInBytes,
            Cardinality = vector.Cardinality,
        };
    }

    internal sealed class AddRow
    {
        [JsonPropertyName("path")] public string? Path { get; set; }
        [JsonPropertyName("partitionValues")] public Dictionary<string, string?>? PartitionValues { get; set; }
        [JsonPropertyName("size")] public long? Size { get; set; }
        [JsonPropertyName("modificationTime")] public long? ModificationTime { get; set; }
        [JsonPropertyName("dataChange")] public bool? DataChange { get; set; }
        [JsonPropertyName("stats")] public string? Stats { get; set; }
        [JsonPropertyName("tags")] public Dictionary<string, string?>? Tags { get; set; }
        [JsonPropertyName("deletionVector")] public DeletionVectorRow? DeletionVector { get; set; }
        [JsonPropertyName("baseRowId")] public long? BaseRowId { get; set; }
        [JsonPropertyName("defaultRowCommitVersion")] public long? DefaultRowCommitVersion { get; set; }

        public static AddRow From(DeltaAddFile file, bool withStats) => new()
        {
            Path = file.Path,
            PartitionValues = new Dictionary<string, string?>(file.PartitionValues),
            Size = file.Size,
            ModificationTime = file.ModificationTime,
            DataChange = file.DataChange,
            Stats = withStats ? file.Stats : null,
            Tags = file.Tags is null ? null : new Dictionary<string, string?>(file.Tags),
            DeletionVector = DeletionVectorRow.From(file.DeletionVector),
            BaseRowId = file.BaseRowId,
            DefaultRowCommitVersion = file.DefaultRowCommitVersion,
        };
    }

    internal sealed class RemoveRow
    {
        [JsonPropertyName("path")] public string? Path { get; set; }
        [JsonPropertyName("deletionTimestamp")] public long? DeletionTimestamp { get; set; }
        [JsonPropertyName("dataChange")] public bool? DataChange { get; set; }
        [JsonPropertyName("extendedFileMetadata")] public bool? ExtendedFileMetadata { get; set; }
        [JsonPropertyName("partitionValues")] public Dictionary<string, string?>? PartitionValues { get; set; }
        [JsonPropertyName("size")] public long? Size { get; set; }
        [JsonPropertyName("deletionVector")] public DeletionVectorRow? DeletionVector { get; set; }
        [JsonPropertyName("baseRowId")] public long? BaseRowId { get; set; }
        [JsonPropertyName("defaultRowCommitVersion")] public long? DefaultRowCommitVersion { get; set; }

        public static RemoveRow From(DeltaRemoveFile file) => new()
        {
            Path = file.Path,
            DeletionTimestamp = file.DeletionTimestamp,
            DataChange = file.DataChange,
            ExtendedFileMetadata = file.ExtendedFileMetadata,
            PartitionValues = file.PartitionValues is null ? null : new Dictionary<string, string?>(file.PartitionValues),
            Size = file.Size,
            DeletionVector = DeletionVectorRow.From(file.DeletionVector),
            BaseRowId = file.BaseRowId,
            DefaultRowCommitVersion = file.DefaultRowCommitVersion,
        };
    }
}
