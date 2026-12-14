namespace DtPipe.Adapters.Common;

/// <summary>
/// The approximate size a record of a document reader (JSONL, XML) takes once in Arrow, for the byte bound of
/// <see cref="DtPipe.Core.Abstractions.IBatchSizeConfigurable.MaxBatchBytes"/>: a text counts its characters
/// and its offset, any other scalar eight bytes, a null nothing, and a nested record or list the sum of what
/// it holds.
/// </summary>
internal static class RecordBytes
{
    public static long Estimate(object? value) => value switch
    {
        null => 0,
        string text => text.Length + sizeof(int),
        byte[] bytes => bytes.Length + sizeof(int),
        IDictionary<string, object?> record => record.Values.Sum(Estimate),
        IEnumerable<object?> items => items.Sum(Estimate) + sizeof(int),
        _ => sizeof(long),
    };
}
