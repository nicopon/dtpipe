using Apache.Arrow;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Transformers.Services;

/// <summary>
/// Row operations of the columnar transformers. Keeping and repeating rows gathers them through
/// <see cref="ArrowTake"/>, buffer by buffer, so a value comes out as the source stored it, whatever its type.
/// </summary>
internal static class ArrowColumnOperations
{
    /// <summary>The rows of <paramref name="batch"/> whose <paramref name="mask"/> entry is set, <paramref name="selectedCount"/> of them, in order.</summary>
    public static RecordBatch CompactBatch(RecordBatch batch, bool[] mask, int selectedCount)
    {
        var kept = new int[selectedCount];
        int k = 0;
        for (int i = 0; i < mask.Length; i++)
        {
            if (mask[i]) kept[k++] = i;
        }
        return ArrowTake.Take(batch, kept);
    }

    /// <summary>
    /// Each row <c>i</c> of <paramref name="original"/>'s first <paramref name="inLen"/> repeated
    /// <c>offsets[i + 1] - offsets[i]</c> times, <paramref name="outLen"/> rows in all.
    /// </summary>
    public static IArrowArray GatherScalarArray(IArrowArray original, ReadOnlySpan<int> offsets, int inLen, int outLen)
        => ArrowTake.Take(original, Repeated(offsets, inLen, outLen));

    /// <summary>
    /// Each list of <paramref name="src"/> repeated as many times as it has elements, its offsets being
    /// <paramref name="offsets"/>: the list column of an unnest, which every row it yields carries whole.
    /// </summary>
    public static ListArray GatherListArray(ListArray src, ReadOnlySpan<int> offsets, int inLen, int outLen)
        => (ListArray)ArrowTake.Take(src, Repeated(offsets, inLen, outLen));

    /// <summary>
    /// The rows <c>[start, start + length)</c> of <paramref name="values"/> as a view over the same
    /// buffers, which it retains: the view outlives the batch that owned the array, and the caller owns
    /// the view. The buffers are never copied, so it holds for every array type, the ones with no builder
    /// included.
    /// </summary>
    public static IArrowArray SliceArray(IArrowArray values, int start, int length)
        => global::Apache.Arrow.ArrowArrayFactory.SliceShared(values, start, length);

    private static int[] Repeated(ReadOnlySpan<int> offsets, int inLen, int outLen)
    {
        var positions = new int[outLen];
        int end = 0;
        for (int i = 0; i < inLen; i++)
        {
            int repeat = offsets[i + 1] - offsets[i];
            positions.AsSpan(end, repeat).Fill(i);
            end += repeat;
        }
        return positions;
    }
}
