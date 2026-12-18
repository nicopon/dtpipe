using System.Buffers;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Types;
using EngineeredWood.Parquet;

namespace DeltaLake;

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
/// <b>Every column is optional,</b> as Spark declares them: delta-rs reads that, and the nullability of a field is the
/// definition level of the file, which a reader that declares a field required would otherwise have to match.
/// </para>
/// <para>
/// <b>What it does not write.</b> A table whose checkpoints follow the V2 spec, or that asks for its statistics as a
/// struct (<c>delta.checkpoint.writeStatsAsStruct</c>), gets none: <see cref="WhyNone"/> says why, for the caller
/// to warn. No sidecar, no multi-part checkpoint.
/// </para>
/// <para>
/// A checkpoint is replaced by whoever writes the same version last, which the protocol allows: both hold the same
/// state. It is published by the store's own output: complete at once on an object store, written in place in a
/// directory, where a concurrent local reader can meet it half written.
/// </para>
/// </remarks>
public static partial class DeltaCheckpointWriter
{
    /// <summary>The versions between two checkpoints when the table sets no <c>delta.checkpointInterval</c>.</summary>
    public const int DefaultInterval = 10;

    public static readonly TimeSpan DefaultTombstoneRetention = TimeSpan.FromDays(7);

    /// <summary>True when <paramref name="version"/> is one the table checkpoints: a multiple of its interval, never 0.</summary>
    public static bool IsDue(DeltaMetadata metadata, long version)
        => version > 0 && version % IntervalOf(metadata) == 0;

    /// <summary>Why this table gets no classic checkpoint, or null when it gets one.</summary>
    public static string? WhyNone(DeltaProtocol protocol, DeltaMetadata metadata)
    {
        if ((protocol.ReaderFeatures ?? []).Concat(protocol.WriterFeatures ?? []).Contains("v2Checkpoint")
            || string.Equals(Setting(metadata, "delta.checkpointPolicy"), "v2", StringComparison.OrdinalIgnoreCase))
            return "the table's checkpoints follow the V2 spec, which this writer does not write";
        if (metadata.IsEnabled("delta.checkpoint.writeStatsAsStruct"))
            return "the table asks for its statistics as a struct (delta.checkpoint.writeStatsAsStruct), which this writer does not write";
        return null;
    }

    public static int IntervalOf(DeltaMetadata metadata)
        => int.TryParse(Setting(metadata, "delta.checkpointInterval"), NumberStyles.None, CultureInfo.InvariantCulture, out var interval) && interval > 0
            ? interval
            : DefaultInterval;

    /// <summary>
    /// How long a tombstone stays in a checkpoint: <c>delta.deletedFileRetentionDuration</c>, written as Delta does
    /// (<c>interval 1 week</c>, <c>interval 36 hours</c>), or a week when the table sets none or sets one this cannot read.
    /// </summary>
    public static TimeSpan RetentionOf(DeltaMetadata metadata)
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
        var withStats = !string.Equals(Setting(snapshot.Metadata, "delta.checkpoint.writeStatsAsJson"), "false", StringComparison.OrdinalIgnoreCase);
        var rows = 0;
        var output = new CountingOutput(store.OpenWrite(key));
        try
        {
            await using (var stream = output.Open())
            {
                await using (var writer = new ParquetFileWriter(new StreamSequentialFile(stream), ownsFile: false, WriteOptions))
                {
                    writer.DeclareSchema(Schema);
                    foreach (var chunk in Rows(snapshot, now).Chunk(BatchRows))
                    {
                        using var batch = Batch(chunk, withStats);
                        await writer.WriteBatchAsync(batch, ct).ConfigureAwait(false);
                        rows += chunk.Length;
                    }
                    await writer.CloseAsync(ct).ConfigureAwait(false);
                }
                await output.CommitAsync(ct).ConfigureAwait(false);
            }
        }
        catch
        {
            await output.AbandonAsync().ConfigureAwait(false);
            output.Discard();
            try { await store.DeleteAsync(key, CancellationToken.None).ConfigureAwait(false); }
            catch { /* best effort: _last_checkpoint does not name it */ }
            throw;
        }

        await WriteLastCheckpointAsync(store, snapshot, rows, output.Written, ct).ConfigureAwait(false);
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
            {
                await stream.WriteAsync(buffer.WrittenMemory, ct).ConfigureAwait(false);
                await stream.FlushAsync(ct).ConfigureAwait(false);
                await output.CommitAsync(ct).ConfigureAwait(false);
            }
        }
        catch
        {
            await output.AbandonAsync().ConfigureAwait(false);
            output.Discard();
            throw;
        }
    }

    private static IEnumerable<DeltaAction> Rows(DeltaSnapshot snapshot, DateTimeOffset now)
    {
        var metadata = snapshot.Metadata;

        yield return new DeltaAction { Protocol = snapshot.Protocol };
        yield return new DeltaAction { Metadata = metadata };
        foreach (var transaction in snapshot.Transactions.Values)
            yield return new DeltaAction { Transaction = transaction };
        foreach (var domain in snapshot.Domains.Values)
            yield return new DeltaAction { DomainMetadata = domain };
        foreach (var file in snapshot.Files.Values)
            yield return new DeltaAction { Add = file };

        var expiry = now.ToUnixTimeMilliseconds() - (long)RetentionOf(metadata).TotalMilliseconds;
        foreach (var tombstone in snapshot.Tombstones.Values.Where(t => t.DeletionTimestamp > expiry))
            yield return new DeltaAction { Remove = tombstone };
    }

    // The pages and encodings a reader of any age takes, and no schema of ours in the file: Spark, delta-rs and every
    // other reader read the Parquet one.
    private static readonly ParquetWriteOptions WriteOptions = new()
    {
        WriteArrowSchema = false,
        DataPageVersion = DataPageVersion.V1,
        IntegerEncoding = IntegerEncoding.Plain,
        BooleanEncoding = BooleanEncoding.Plain,
        ByteArrayEncoding = ByteArrayEncoding.Plain,
    };

    private const int BatchRows = 8_192;

    private static readonly ListType StringList = new(new Field("element", StringType.Default, true));
    private static readonly MapType StringMap = new(new Field("key", StringType.Default, false), new Field("value", StringType.Default, true));

    private static StructType Struct(params (string Name, IArrowType Type)[] fields)
        => new(fields.Select(f => new Field(f.Name, f.Type, true)).ToList());

    private static readonly StructType TxnType = Struct(("appId", StringType.Default), ("version", Int64Type.Default), ("lastUpdated", Int64Type.Default));
    private static readonly StructType DomainType = Struct(("domain", StringType.Default), ("configuration", StringType.Default), ("removed", BooleanType.Default));
    private static readonly StructType ProtocolType = Struct(
        ("minReaderVersion", Int32Type.Default), ("minWriterVersion", Int32Type.Default), ("readerFeatures", StringList), ("writerFeatures", StringList));
    private static readonly StructType FormatType = Struct(("provider", StringType.Default), ("options", StringMap));
    private static readonly StructType MetaDataType = Struct(
        ("id", StringType.Default), ("name", StringType.Default), ("description", StringType.Default), ("format", FormatType),
        ("schemaString", StringType.Default), ("partitionColumns", StringList), ("createdTime", Int64Type.Default), ("configuration", StringMap));
    private static readonly StructType DeletionVectorType = Struct(
        ("storageType", StringType.Default), ("pathOrInlineDv", StringType.Default), ("offset", Int32Type.Default),
        ("sizeInBytes", Int32Type.Default), ("cardinality", Int64Type.Default));
    private static readonly StructType AddType = Struct(
        ("path", StringType.Default), ("partitionValues", StringMap), ("size", Int64Type.Default), ("modificationTime", Int64Type.Default),
        ("dataChange", BooleanType.Default), ("stats", StringType.Default), ("tags", StringMap), ("deletionVector", DeletionVectorType),
        ("baseRowId", Int64Type.Default), ("defaultRowCommitVersion", Int64Type.Default));
    private static readonly StructType RemoveType = Struct(
        ("path", StringType.Default), ("deletionTimestamp", Int64Type.Default), ("dataChange", BooleanType.Default),
        ("extendedFileMetadata", BooleanType.Default), ("partitionValues", StringMap), ("size", Int64Type.Default),
        ("deletionVector", DeletionVectorType), ("baseRowId", Int64Type.Default), ("defaultRowCommitVersion", Int64Type.Default));

    private static readonly Apache.Arrow.Schema Schema = new Apache.Arrow.Schema.Builder()
        .Field(new Field("txn", TxnType, true))
        .Field(new Field("add", AddType, true))
        .Field(new Field("remove", RemoveType, true))
        .Field(new Field("metaData", MetaDataType, true))
        .Field(new Field("protocol", ProtocolType, true))
        .Field(new Field("domainMetadata", DomainType, true))
        .Build();

    private static RecordBatch Batch(DeltaAction[] rows, bool withStats)
    {
        var adds = rows.Select(r => r.Add).ToArray();
        var removes = rows.Select(r => r.Remove).ToArray();
        var metadata = rows.Select(r => r.Metadata).ToArray();
        IArrowArray[] columns =
        [
            Group(TxnType, rows.Select(r => r.Transaction).ToArray(),
                t => Strings(t, x => x.AppId), t => Longs(t, x => x.Version), t => Longs(t, x => x.LastUpdated)),
            Group(AddType, adds,
                t => Strings(t, x => x.Path), t => Maps(t, x => x.PartitionValues), t => Longs(t, x => x.Size), t => Longs(t, x => x.ModificationTime),
                t => Bools(t, x => x.DataChange), t => Strings(t, x => withStats ? x.Stats : null), t => Maps(t, x => x.Tags), t => DeletionVectors(t, x => x.DeletionVector),
                t => Longs(t, x => x.BaseRowId), t => Longs(t, x => x.DefaultRowCommitVersion)),
            Group(RemoveType, removes,
                t => Strings(t, x => x.Path), t => Longs(t, x => x.DeletionTimestamp), t => Bools(t, x => x.DataChange),
                t => Bools(t, x => x.ExtendedFileMetadata), t => Maps(t, x => x.PartitionValues), t => Longs(t, x => x.Size),
                t => DeletionVectors(t, x => x.DeletionVector), t => Longs(t, x => x.BaseRowId), t => Longs(t, x => x.DefaultRowCommitVersion)),
            Group(MetaDataType, metadata,
                t => Strings(t, x => x.Id), t => Strings(t, x => x.Name), t => Strings(t, x => x.Description),
                t => Group(FormatType, t.Select(x => x?.Format).ToArray(), f => Strings(f, x => x.Provider), f => Maps(f, x => x.Options)),
                t => Strings(t, x => x.SchemaString), t => Lists(t, x => x.PartitionColumns), t => Longs(t, x => x.CreatedTime), t => Maps(t, x => x.Configuration)),
            Group(ProtocolType, rows.Select(r => r.Protocol).ToArray(),
                t => Ints(t, x => x.MinReaderVersion), t => Ints(t, x => x.MinWriterVersion),
                // A version 3 reader and a version 7 writer name their features, even none: a null there would say the table has no list.
                t => Lists(t, x => x.MinReaderVersion >= 3 ? x.ReaderFeatures ?? [] : null),
                t => Lists(t, x => x.MinWriterVersion >= 7 ? x.WriterFeatures ?? [] : null)),
            Group(DomainType, rows.Select(r => r.DomainMetadata).ToArray(),
                t => Strings(t, x => x.Domain), t => Strings(t, x => x.Configuration), t => Bools(t, _ => false)),
        ];
        return new RecordBatch(Schema, columns, rows.Length);
    }

    private static StructArray DeletionVectors<T>(T?[] items, Func<T, DeltaDeletionVector?> get) where T : class
        => Group(DeletionVectorType, items.Select(i => i is null ? null : get(i)).ToArray(),
            t => Strings(t, x => x.StorageType), t => Strings(t, x => x.PathOrInlineDv), t => Ints(t, x => x.Offset),
            t => Ints(t, x => x.SizeInBytes), t => Longs(t, x => x.Cardinality));

    // A struct is null where its item is; a column of it takes the items, null ones included, and reads a field off each.
    private static StructArray Group<T>(StructType type, T?[] items, params Func<T?[], IArrowArray>[] columns) where T : class
    {
        var valid = new ArrowBuffer.BitmapBuilder(items.Length);
        var nulls = 0;
        foreach (var item in items)
        {
            var present = item is not null;
            valid.Append(present);
            if (!present) nulls++;
        }
        return new StructArray(type, items.Length, columns.Select(c => c(items)).ToArray(), valid.Build(), nulls);
    }

    private static StringArray Strings<T>(T?[] items, Func<T, string?> get) where T : class
    {
        var builder = new StringArray.Builder();
        foreach (var item in items)
        {
            var value = item is null ? null : get(item);
            if (value is null) builder.AppendNull(); else builder.Append(value);
        }
        return builder.Build();
    }

    private static Int64Array Longs<T>(T?[] items, Func<T, long?> get) where T : class
    {
        var builder = new Int64Array.Builder().Reserve(items.Length);
        foreach (var item in items)
        {
            var value = item is null ? null : get(item);
            if (value is null) builder.AppendNull(); else builder.Append(value.Value);
        }
        return builder.Build();
    }

    private static Int32Array Ints<T>(T?[] items, Func<T, int?> get) where T : class
    {
        var builder = new Int32Array.Builder().Reserve(items.Length);
        foreach (var item in items)
        {
            var value = item is null ? null : get(item);
            if (value is null) builder.AppendNull(); else builder.Append(value.Value);
        }
        return builder.Build();
    }

    private static BooleanArray Bools<T>(T?[] items, Func<T, bool?> get) where T : class
    {
        var builder = new BooleanArray.Builder().Reserve(items.Length);
        foreach (var item in items)
        {
            var value = item is null ? null : get(item);
            if (value is null) builder.AppendNull(); else builder.Append(value.Value);
        }
        return builder.Build();
    }

    private static ListArray Lists<T>(T?[] items, Func<T, IReadOnlyList<string>?> get) where T : class
    {
        var offsets = new ArrowBuffer.Builder<int>().Reserve(items.Length + 1);
        var valid = new ArrowBuffer.BitmapBuilder(items.Length);
        var values = new StringArray.Builder();
        offsets.Append(0);
        var count = 0;
        var nulls = 0;
        foreach (var item in items)
        {
            var list = item is null ? null : get(item);
            valid.Append(list is not null);
            if (list is null) nulls++;
            else
            {
                foreach (var element in list)
                {
                    if (element is null) values.AppendNull(); else values.Append(element);
                    count++;
                }
            }
            offsets.Append(count);
        }
        return new ListArray(StringList, items.Length, offsets.Build(), values.Build(), valid.Build(), nulls);
    }

    private static MapArray Maps<T>(T?[] items, Func<T, IReadOnlyDictionary<string, string?>?> get) where T : class
    {
        var offsets = new ArrowBuffer.Builder<int>().Reserve(items.Length + 1);
        var valid = new ArrowBuffer.BitmapBuilder(items.Length);
        var keys = new StringArray.Builder();
        var values = new StringArray.Builder();
        offsets.Append(0);
        var count = 0;
        var nulls = 0;
        foreach (var item in items)
        {
            var map = item is null ? null : get(item);
            valid.Append(map is not null);
            if (map is null) nulls++;
            else
            {
                foreach (var (key, value) in map)
                {
                    keys.Append(key);
                    if (value is null) values.AppendNull(); else values.Append(value);
                    count++;
                }
            }
            offsets.Append(count);
        }
        var entries = new StructArray(new StructType([StringMap.KeyField, StringMap.ValueField]), count, [keys.Build(), values.Build()], ArrowBuffer.Empty, 0);
        return new MapArray(StringMap, items.Length, offsets.Build(), entries, valid.Build(), nulls);
    }

    private static string? Setting(DeltaMetadata metadata, string key)
        => metadata.Configuration.TryGetValue(key, out var value) ? value : null;

    [GeneratedRegex(@"^\s*(?:interval\s+)?(?<parts>(?:\d+(?:\.\d+)?\s*(?:week|day|hour|minute|second|millisecond)s?\s*)+)$",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex IntervalText();

    [GeneratedRegex(@"(?<n>\d+(?:\.\d+)?)\s*(?<unit>week|day|hour|minute|second|millisecond)s?",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex IntervalPart();
}
