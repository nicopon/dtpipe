using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Core.Infrastructure.Readers;

/// <summary>
/// Reads a list of locations as one stream of batches, opening each in turn.
/// </summary>
/// <remarks>
/// Built for a local glob and for an object-storage glob, so every adapter gains the behaviour
/// without knowing about it; the reader of each location reads batches. The locations are either
/// known up front or resolved by an async source when the reader opens, which is when object
/// storage can list them.
///
/// One reader is open at a time. The names and types are the first location's, and a later location that
/// does not match them fails the run naming the location. Reading on with a mismatched schema would
/// drop or misalign columns silently, which a glob makes easy to do by accident — one stale file
/// among fourteen.
///
/// Every column is nullable, at every depth, one location or many: the first cannot say what a later one
/// holds. Never publish what the first declares: the nulls of the next arrive in a column announced as never null.
/// </remarks>
public class ConcatenatedStreamReader : IStreamReader
{
    private readonly Func<CancellationToken, Task<IReadOnlyList<string>>> _resolveLocations;
    private readonly Func<string, IStreamReader> _open;
    private IReadOnlyList<string> _locations = [];
    private IStreamReader? _current;
    private int _index = -1;

    public ConcatenatedStreamReader(IReadOnlyList<string> locations, Func<string, IStreamReader> open)
        : this(_ => Task.FromResult(locations), open)
    {
    }

    /// <param name="resolveLocations">Called once by <see cref="OpenAsync"/>; an empty result is the source's to raise, and a defensive error here otherwise.</param>
    /// <param name="open">Builds the reader of one location; the reader is opened here.</param>
    public ConcatenatedStreamReader(
        Func<CancellationToken, Task<IReadOnlyList<string>>> resolveLocations,
        Func<string, IStreamReader> open)
    {
        _resolveLocations = resolveLocations;
        _open = open;
    }

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }

    /// <summary>
    /// The schema of every batch: the first location's, whose names and types every later one must match, each cell nullable.
    /// </summary>
    public Schema? Schema { get; private set; }

    private IStreamReader Current => _current ?? throw new InvalidOperationException("Call OpenAsync first.");

    public async Task OpenAsync(CancellationToken ct = default)
    {
        _locations = await _resolveLocations(ct).ConfigureAwait(false);
        if (_locations.Count == 0)
            throw new FileNotFoundException("The glob matches no location.");

        await AdvanceAsync(ct).ConfigureAwait(false);
        Columns = Current.Columns?.Select(column => column.Rewritten(Nullable(column.Field))).ToList();
        Schema = Current.Schema is { } first ? new Schema(first.FieldsList.Select(Nullable), first.Metadata) : null;
    }

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        while (true)
        {
            await foreach (var batch in Current.ReadRecordBatchesAsync(ct).ConfigureAwait(false))
                yield return Published(batch);

            if (!await MoveToNextAsync(ct).ConfigureAwait(false)) yield break;
        }
    }

    /// <summary><paramref name="batch"/> under <see cref="Schema"/>, over the same buffers. It takes the batch.</summary>
    private RecordBatch Published(RecordBatch batch)
    {
        if (Schema is null || ReferenceEquals(batch.Schema, Schema)) return batch;

        using (batch)
        {
            var columns = new IArrowArray[batch.ColumnCount];
            for (var i = 0; i < columns.Length; i++)
            {
                columns[i] = ArrowOwnership.RetainArray(batch.Column(i));
                if (Schema.GetFieldByIndex(i).DataType is NestedType type) columns[i] = ArrowRetype.Retyped(columns[i], type);
            }
            return new RecordBatch(Schema, columns, batch.Length);
        }
    }

    // The key of a map is never null, in every map.
    private static Field Nullable(Field field)
    {
        var type = field.DataType is MapType map
            ? new MapType(map.KeyField, Nullable(map.ValueField), map.KeySorted)
            : ArrowRetype.With(field.DataType, Nullable);
        return new Field(field.Name, type, nullable: true, field.HasMetadata ? field.Metadata : null);
    }

    /// <summary>
    /// Opens the next location, or returns false at the end of the list. The reader just drained is
    /// disposed before the next is opened, so a glob over many locations holds one handle at a time.
    /// </summary>
    private async Task<bool> MoveToNextAsync(CancellationToken ct)
    {
        if (_index + 1 >= _locations.Count) return false;

        var expected = Columns;
        await AdvanceAsync(ct).ConfigureAwait(false);
        EnsureSchemaMatches(expected);
        return true;
    }

    private async Task AdvanceAsync(CancellationToken ct)
    {
        if (_current is not null) await _current.DisposeAsync().ConfigureAwait(false);

        _index++;
        _current = _open(_locations[_index]);
        await _current.OpenAsync(ct).ConfigureAwait(false);
    }

    private void EnsureSchemaMatches(IReadOnlyList<PipeColumnInfo>? expected)
    {
        var actual = Current.Columns;
        if (expected is null || actual is null) return;

        var location = _locations[_index];
        var first = _locations[0];

        var mismatch = actual.Count != expected.Count;
        for (var i = 0; !mismatch && i < expected.Count; i++)
            mismatch = !string.Equals(expected[i].Name, actual[i].Name, StringComparison.OrdinalIgnoreCase);

        if (mismatch)
            throw new InvalidOperationException(
                $"'{location}' has columns [{Describe(actual)}] but '{first}' has [{Describe(expected)}]. " +
                "Every location a glob matches must carry the same columns, of the same types, in the same order.");

        for (var i = 0; i < expected.Count; i++)
        {
            if (SameType(expected[i], actual[i])) continue;
            throw new InvalidOperationException(
                $"'{location}' reads column '{actual[i].Name}' as {Describe(actual[i])} but '{first}' reads it as {Describe(expected[i])}. " +
                "Every location a glob matches must carry the same columns, of the same types, in the same order; " +
                "for a text format, --column-types fixes the types of every location.");
        }
    }

    // Nullability is no part of a type here. A nested value read as text and a plain text are two types of one field.
    private static bool SameType(PipeColumnInfo a, PipeColumnInfo b)
        => PipeColumnInfo.IsDeclaredText(a.Field) == PipeColumnInfo.IsDeclaredText(b.Field) && ArrowTypeEquality.Same(a.Field, b.Field);

    private static string Describe(PipeColumnInfo column)
        => PipeColumnInfo.IsDeclaredText(column.Field) ? "nested values carried as text" : ArrowTypeMap.Spell(column.Field);

    private static string Describe(IReadOnlyList<PipeColumnInfo> columns)
        => string.Join(", ", columns.Select(c => c.Name));

    public async ValueTask DisposeAsync()
    {
        if (_current is not null) await _current.DisposeAsync().ConfigureAwait(false);
        _current = null;
        GC.SuppressFinalize(this);
    }
}
