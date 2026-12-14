using DtPipe.Core.Options;

namespace DtPipe.Core.Abstractions;

/// <summary>
/// A reader factory that can hand a scan's bounds to the reader it creates. A factory without it creates
/// an unbounded reader, and the engine bounds what it yields.
/// </summary>
public interface IBoundedReaderFactory
{
    /// <summary>Creates the reader for <paramref name="registry"/>, bounded by <paramref name="pushdown"/>.</summary>
    IStreamReader Create(OptionsRegistry registry, ScanPushdown pushdown);
}
