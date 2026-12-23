using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Adapters.Common;
using DtPipe.Core.Infrastructure.Arrow;
using EngineeredWood.Expressions;
using EngineeredWood.Iceberg;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using EngineeredWood.Iceberg.Manifest;
using EngineeredWood.IO;
using Schema = EngineeredWood.Iceberg.Schema;
using X = EngineeredWood.Expressions.Expressions;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// The match of an Upsert and an Ignore by key: which files hold a key of a set, which keys those are, and a file's rows
/// without them. It reads the table's files, and those an Ignore wrote that no snapshot names, and writes nothing.
/// </summary>
/// <remarks>
/// It stands in place of EngineeredWood's MERGE, which refuses a table that has a <c>uuid</c> or a <c>time</c> column. The
/// rows of a delete file are never read, so none comes back in a rewritten file.
/// </remarks>
/// <param name="table">The table, as the run read it.</param>
/// <param name="storage">The stores that hold its files.</param>
/// <param name="positions">The ordinals of the key's columns in the table's schema.</param>
/// <param name="keys">The keys to match: the source's, or those of them the table holds. Read by <see cref="Reader"/>.</param>
internal sealed class IcebergKeyJoin(TableMetadata table, StorageResolver storage, IReadOnlyList<int> positions, IReadOnlySet<RowKey> keys)
{
    private readonly IcebergTableReader _reader = new(table, storage);
    private readonly Schema _schema = table.Schemas.First(s => s.SchemaId == table.CurrentSchemaId);

    /// <summary>
    /// The reading of a key, off the source's rows as off the table's: two zeros of a float are one key, two NaNs too, and a
    /// UUID is its bytes whether or not its field says it is one.
    /// </summary>
    public static RowKeyReader Reader(IReadOnlyList<int> positions) => new(positions, (_, value) => value switch
    {
        byte[] bytes => new RowKeyBytes(bytes),
        Guid guid => new RowKeyBytes(Rfc4122Guid.ToBigEndianBytes(guid)),
        float.NegativeZero => 0f,
        double.NegativeZero => 0d,
        _ => value
    });

    /// <summary>
    /// The table's files that may hold one of the keys, by their partitions and their bounds, each with every delete
    /// file that applies to it: a plan under a filter leaves out those the filter excludes, whose rows a rewrite of the
    /// file would bring back.
    /// </summary>
    public async Task<IReadOnlyList<FileScanTask>> FilesAsync(CancellationToken ct)
    {
        var every = (await new TableScan(table, storage).PlanFilesAsync(ct).ConfigureAwait(false)).Tasks;
        if (every.Count == 0 || Range() is not { } range) return every;

        var inRange = (await new TableScan(table, storage).Filter(range).PlanFilesAsync(ct).ConfigureAwait(false))
            .Tasks.Select(t => t.File.FilePath).ToHashSet(StringComparer.Ordinal);
        return every.Where(t => inRange.Contains(t.File.FilePath)).ToList();
    }

    /// <summary>
    /// Whether a row of <paramref name="file"/> holds one of the keys. With <paramref name="found"/>, every key it holds
    /// is added to it; without, the read stops at the first.
    /// </summary>
    public async Task<bool> HoldsAsync(FileScanTask file, HashSet<RowKey>? found, CancellationToken ct)
    {
        var keyColumns = new Schema(_schema.SchemaId, positions.Select(p => _schema.Fields[p]).ToList());
        var reader = Reader(Enumerable.Range(0, positions.Count).ToList());
        var any = false;
        await foreach (var batch in _reader.ReadAsync(file, keyColumns, ct).ConfigureAwait(false))
        {
            using (batch)
            {
                foreach (var (key, _) in reader.Read(batch))
                {
                    if (key is not { } held || !keys.Contains(held)) continue;
                    if (found is null) return true;
                    found.Add(held);
                    any = true;
                }
            }
        }
        return any;
    }

    /// <summary>
    /// The rows of <paramref name="file"/> that hold none of the keys, in the table's columns, and with their lineage when
    /// <paramref name="lineage"/> asks for it. The caller owns each batch.
    /// </summary>
    public async IAsyncEnumerable<RecordBatch> OtherRowsAsync(FileScanTask file, bool lineage, [EnumeratorCancellation] CancellationToken ct)
    {
        var columns = lineage
            ? new Schema(_schema.SchemaId, [.. _schema.Fields, MetadataColumns.RowId, MetadataColumns.LastUpdatedSequenceNumber])
            : _schema;
        var reader = Reader(positions);
        await foreach (var batch in _reader.ReadAsync(file, columns, ct).ConfigureAwait(false))
        {
            using (batch)
            {
                if (Without(batch, reader, keys) is { } kept) yield return kept;
            }
        }
    }

    /// <summary>A file the run wrote and no snapshot names, to be read as one of the table's: no delete file applies to it, and its rows have no id yet.</summary>
    public FileScanTask Unpublished(DataFile file) => new(file, file.SpecId ?? table.DefaultSpecId, DataSequenceNumber: 0, FirstRowId: null, Deletes: [], Residual: X.True);

    /// <summary>The rows of <paramref name="batch"/> whose key is not one of <paramref name="left"/>, as a batch of its own; null when there is none.</summary>
    private static RecordBatch? Without(RecordBatch batch, RowKeyReader reader, IReadOnlySet<RowKey> left)
    {
        var read = reader.Read(batch);
        var kept = Enumerable.Range(0, read.Length).Where(row => read[row].Key is not { } key || !left.Contains(key)).ToArray();
        return kept.Length == 0 ? null : ArrowTake.Take(batch, kept);
    }

    /// <summary>Whether the table's format gives each row an id, which a rewrite of its file keeps.</summary>
    public static bool HasLineage(TableMetadata table) => table.FormatVersion >= 3;

    /// <summary>
    /// What a row must satisfy to hold one of the keys, on the key's columns whose order the table's bounds state: whole
    /// numbers, dates, timestamps and text. Null when the key has none, and every file is read.
    /// </summary>
    private Predicate? Range()
    {
        var bounds = new List<Predicate>();
        for (var k = 0; k < positions.Count; k++)
        {
            object? least = null, most = null;
            foreach (var key in keys)
            {
                var value = key[k];
                if (Literal(value) is null) { least = null; break; }
                if (least is null || Compare(value, least) < 0) least = value;
                if (most is null || Compare(value, most) > 0) most = value;
            }
            if (least is null) continue;

            var column = UnboundReference.FromParts([_schema.Fields[positions[k]].Name]);
            bounds.Add(X.GreaterThanOrEqual(column, new LiteralExpression(Literal(least)!.Value)));
            bounds.Add(X.LessThanOrEqual(column, new LiteralExpression(Literal(most!)!.Value)));
        }
        return bounds.Count == 0 ? null : X.And([.. bounds]);
    }

    private static LiteralValue? Literal(object value) => value switch
    {
        int number => (LiteralValue?)LiteralValue.Of(number),
        long number => LiteralValue.Of(number),
        DateOnly date => LiteralValue.Of(date),
        DateTime wallClock => LiteralValue.Of(TemporalNormalization.ToOffset(wallClock)),
        DateTimeOffset instant => LiteralValue.Of(instant),
        string text => LiteralValue.Of(text),
        _ => null,
    };

    // A text's bounds are ordered as its UTF-8 bytes, that is by code point, where String.CompareOrdinal sorts a surrogate
    // pair below the last characters of the basic plane.
    private static int Compare(object a, object b)
    {
        if (a is not string x || b is not string y) return Comparer<object>.Default.Compare(a, b);

        var at = x.AsSpan().CommonPrefixLength(y);
        if (at == x.Length || at == y.Length) return x.Length.CompareTo(y.Length);
        return (char.IsSurrogate(x[at]), char.IsSurrogate(y[at])) switch
        {
            (true, false) => 1,
            (false, true) => -1,
            _ => x[at].CompareTo(y[at])
        };
    }
}
