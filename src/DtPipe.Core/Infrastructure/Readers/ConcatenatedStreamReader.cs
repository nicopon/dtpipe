using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Core.Infrastructure.Readers;

/// <summary>
/// Reads a list of locations as one stream, opening each in turn.
/// </summary>
/// <remarks>
/// Built for a local glob and for an object-storage glob, so every adapter gains the behaviour
/// without knowing about it. The locations are either known up front or resolved by an async
/// source when the reader opens, which is when object storage can list them.
///
/// One reader is open at a time. The schema is the first location's, and a later location that
/// does not match it fails the run naming the location. Reading on with a mismatched schema would
/// drop or misalign columns silently, which a glob makes easy to do by accident — one stale file
/// among fourteen.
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

    protected IStreamReader Current => _current ?? throw new InvalidOperationException("Call OpenAsync first.");

    public async Task OpenAsync(CancellationToken ct = default)
    {
        _locations = await _resolveLocations(ct).ConfigureAwait(false);
        if (_locations.Count == 0)
            throw new FileNotFoundException("The glob matches no location.");

        await AdvanceAsync(ct).ConfigureAwait(false);
        Columns = Current.Columns;
        OnFirstOpened(Current);
    }

    /// <summary>Hook for a subclass that needs the first reader's extra surface, such as its Arrow schema.</summary>
    protected virtual void OnFirstOpened(IStreamReader first) { }

    public async IAsyncEnumerable<ReadOnlyMemory<object?[]>> ReadBatchesAsync(
        int batchSize, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        while (true)
        {
            await foreach (var batch in Current.ReadBatchesAsync(batchSize, ct).ConfigureAwait(false))
                yield return batch;

            if (!await MoveToNextAsync(ct).ConfigureAwait(false)) yield break;
        }
    }

    /// <summary>
    /// Opens the next location, or returns false at the end of the list. The reader just drained is
    /// disposed before the next is opened, so a glob over many locations holds one handle at a time.
    /// </summary>
    protected async Task<bool> MoveToNextAsync(CancellationToken ct)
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
            var (expectedType, actualType) = ColumnTypes(expected, actual, i);
            if (expectedType != actualType)
                throw new InvalidOperationException(
                    $"'{location}' reads column '{actual[i].Name}' as {actualType} but '{first}' reads it as {expectedType}. " +
                    "Every location a glob matches must carry the same columns, of the same types, in the same order; " +
                    "for a text format, --column-types fixes the types of every location.");
        }
    }

    /// <summary>
    /// How the first location and the current one type column <paramref name="index"/>, as text that
    /// differs exactly when the types do. Nullability is not part of a type here.
    /// </summary>
    private (string Expected, string Actual) ColumnTypes(
        IReadOnlyList<PipeColumnInfo> expected, IReadOnlyList<PipeColumnInfo> actual, int index)
    {
        var expectedClr = expected[index].ClrType;
        var actualClr = actual[index].ClrType;
        if (expectedClr != actualClr) return (expectedClr.Name, actualClr.Name);

        return ArrowColumnTypes(Current, index) ?? (expectedClr.Name, actualClr.Name);
    }

    /// <summary>The Arrow types of a column on both sides, for a columnar reader whose fields differ; null otherwise.</summary>
    protected virtual (string Expected, string Actual)? ArrowColumnTypes(IStreamReader current, int index) => null;

    private static string Describe(IReadOnlyList<PipeColumnInfo> columns)
        => string.Join(", ", columns.Select(c => c.Name));

    public async ValueTask DisposeAsync()
    {
        if (_current is not null) await _current.DisposeAsync().ConfigureAwait(false);
        _current = null;
        GC.SuppressFinalize(this);
    }
}

/// <summary>
/// The columnar form, selected when the adapter's own reader is columnar — substituting the row
/// form would pull a Parquet glob out of Arrow and back for nothing.
/// </summary>
public sealed class ConcatenatedColumnarStreamReader : ConcatenatedStreamReader, IColumnarStreamReader
{
    public ConcatenatedColumnarStreamReader(IReadOnlyList<string> locations, Func<string, IStreamReader> open)
        : base(locations, open)
    {
    }

    public ConcatenatedColumnarStreamReader(
        Func<CancellationToken, Task<IReadOnlyList<string>>> resolveLocations,
        Func<string, IStreamReader> open)
        : base(resolveLocations, open)
    {
    }

    public Schema? Schema { get; private set; }

    protected override void OnFirstOpened(IStreamReader first)
        => Schema = ((IColumnarStreamReader)first).Schema;

    protected override (string Expected, string Actual)? ArrowColumnTypes(IStreamReader current, int index)
    {
        var actualSchema = (current as IColumnarStreamReader)?.Schema;
        if (Schema is null || actualSchema is null) return null;
        if (index >= Schema.FieldsList.Count || index >= actualSchema.FieldsList.Count) return null;

        var expected = ArrowTypeSignature.Of(Schema.FieldsList[index]);
        var actual = ArrowTypeSignature.Of(actualSchema.FieldsList[index]);
        return expected == actual ? null : (expected, actual);
    }

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        while (true)
        {
            await foreach (var batch in ((IColumnarStreamReader)Current).ReadRecordBatchesAsync(ct).ConfigureAwait(false))
                yield return batch;

            if (!await MoveToNextAsync(ct).ConfigureAwait(false)) yield break;
        }
    }
}
