using System.Runtime.CompilerServices;
using Apache.Arrow;
using DtPipe.Transformers.Services;

namespace DtPipe.Transformers.Arrow.Fake;

/// <summary>Makes the column of one fake mapping for a batch, and keeps none of its values for the next.</summary>
internal interface IFakeColumnGenerator
{
    IArrowArray GenerateColumn(Field targetField, FakeRows rows);
}

/// <summary>
/// The rows of a batch one mapping fills: which of them keep their null, and the seed of each, which fixes its value.
/// The seed comes from the key of the row's seed columns, or from its rank in the run when it has none.
/// </summary>
internal readonly ref struct FakeRows(
    int count, ReadOnlySpan<ulong> keys, ReadOnlySpan<bool> hasKey, ulong salt, long firstRow, IArrowArray? keptNulls, Utf8ColumnWriter text)
{
    private const ulong NullKeyMix = 0xA5A5A5A5A5A5A5A5UL;

    private readonly ReadOnlySpan<ulong> _keys = keys;
    private readonly ReadOnlySpan<bool> _hasKey = hasKey;
    private readonly IArrowArray? _keptNulls = keptNulls;
    private readonly ulong _salt = salt;
    private readonly long _firstRow = firstRow;
    private readonly Utf8ColumnWriter _text = text;

    public int Count { get; } = count;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool IsSkipped(int row) => _keptNulls is not null && _keptNulls.IsNull(row);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public SplitMix64 RandomOf(int row)
    {
        if (!_keys.IsEmpty && _hasKey[row])
            return new SplitMix64(SplitMix64.Mix64(_keys[row] ^ _salt));

        var seed = (ulong)(_firstRow + row + 1) ^ _salt;
        return new SplitMix64(SplitMix64.Mix64(_keys.IsEmpty ? seed : seed ^ NullKeyMix));
    }

    /// <summary>The string column of the texts <paramref name="source"/> writes.</summary>
    public StringArray Texts(TextSource source)
    {
        for (int i = 0; i < Count; i++)
        {
            if (IsSkipped(i))
            {
                _text.EndNullRow();
                continue;
            }

            var random = RandomOf(i);
            source(ref random, _text);
            _text.EndRow();
        }
        return _text.Build();
    }

    /// <summary>A column of a type its generator has no loop for: each value goes through the table of <see cref="ProducedValue"/>.</summary>
    public IArrowArray Values(Field field, Func<SplitMix64, object?> valueOf)
    {
        var column = ProducedColumn.For(field);
        for (int i = 0; i < Count; i++)
            column.Append(IsSkipped(i) ? null : valueOf(RandomOf(i)));
        return column.Build();
    }
}
