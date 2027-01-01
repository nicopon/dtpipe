using System.Globalization;
using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace DtPipe.Transformers.Arrow.Fake;

/// <summary>
/// Writes the string columns of one mapping as the UTF-8 they hold, with no string made: what is added since the last row
/// ended is the text of the next one. Its memory serves batch after batch, so that only the first one grows it.
/// </summary>
internal sealed class Utf8ColumnWriter
{
    // A text is written in many small parts, which an array takes faster than Arrow's builder does. The column still goes
    // through the builder, for its native memory: the batch frees it, where a large array waits for a full collection.
    private byte[] _bytes = new byte[1024];
    private int _length;
    private readonly ArrowBuffer.Builder<byte> _column = new();
    // Where each text ends, after a first 0.
    private readonly ArrowBuffer.Builder<int> _offsets = new ArrowBuffer.Builder<int>().Append(0);
    private ArrowBuffer.BitmapBuilder? _validity;
    private int _nullCount;

    private int Rows => _offsets.Length - 1;

    /// <summary>The next <paramref name="length"/> bytes of the text, for the caller to fill.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Span<byte> Take(int length)
    {
        int start = _length;
        if (length > _bytes.Length - start) System.Array.Resize(ref _bytes, Math.Max(checked(start + length), 2 * _bytes.Length));
        _length = start + length;
        return _bytes.AsSpan(start, length);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(ReadOnlySpan<byte> utf8) => utf8.CopyTo(Take(utf8.Length));

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Add(char ascii) => Take(1)[0] = (byte)ascii;

    /// <summary>A number from 0 to 99, on two digits.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void WriteTwoDigits(Span<byte> cells, int number)
        => (cells[0], cells[1]) = ((byte)('0' + number / 10), (byte)('0' + number % 10));

    public void AddNumber(int number)
    {
        const int Longest = 11;
        number.TryFormat(Take(Longest), out int written, default, CultureInfo.InvariantCulture);
        _length -= Longest - written;
    }

    public void EndRow()
    {
        _offsets.Append(_length);
        _validity?.Append(true);
    }

    public void EndNullRow()
    {
        _validity ??= new ArrowBuffer.BitmapBuilder().AppendRange(true, Rows);
        _validity.Append(false);
        _offsets.Append(_length);
        _nullCount++;
    }

    /// <summary>The column of the rows ended since the last one built.</summary>
    public StringArray Build()
    {
        var column = new StringArray(Rows, _offsets.Build(), _column.Append(_bytes.AsSpan(0, _length)).Build(), _validity?.Build() ?? ArrowBuffer.Empty, _nullCount);
        _offsets.Resize(1);
        _column.Resize(0);
        (_validity, _length, _nullCount) = (null, 0, 0);
        return column;
    }
}
