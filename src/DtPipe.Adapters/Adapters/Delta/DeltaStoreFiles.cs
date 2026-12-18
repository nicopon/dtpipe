using DeltaLake;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// A file of a Delta store seen as the adapters' <see cref="ReaderInput"/> and <see cref="WriterOutput"/>, so that
/// <c>ParquetStreamReader</c> and <c>ParquetDataWriter</c> read and write a table's data files; and an object store's
/// input and output seen as a store's files. Each view passes every call through: the display name a store gives is
/// the one a message prints, never one rebuilt from the location, which would bypass the store's redaction.
/// </summary>
internal static class DeltaStoreFiles
{
    /// <summary>
    /// A store's input as a reader's. One that is itself the view of a reader's input gives that input back, so what
    /// only a reader's input offers (an object store's ranges) reaches the Parquet reader.
    /// </summary>
    public static ReaderInput AsReaderInput(this DeltaStoreInput input)
        => input is ReaderStoreInput view ? view.Inner : new StoreReaderInput(input);

    public static WriterOutput AsWriterOutput(this DeltaStoreOutput output) => new StoreWriterOutput(output);

    public static DeltaStoreInput AsStoreInput(this ReaderInput input) => new ReaderStoreInput(input);

    public static DeltaStoreOutput AsStoreOutput(this WriterOutput output) => new WriterStoreOutput(output);

    /// <summary>Never local: a format writer's target inspection, which reads a local path, has nothing to read here.</summary>
    private sealed class StoreReaderInput(DeltaStoreInput inner) : ReaderInput
    {
        public override bool IsLocal => false;
        public override bool IsStdio => false;
        public override bool CanReopen => true;
        public override string DisplayName => inner.DisplayName;
        public override Task<Stream> OpenReadAsync(CancellationToken ct = default) => inner.OpenReadAsync(ct);
    }

    private sealed class StoreWriterOutput(DeltaStoreOutput inner) : WriterOutput
    {
        public override bool IsLocal => false;
        public override string? LocalPath => null;
        public override Stream Open() => inner.Open();
        public override ValueTask CommitAsync(CancellationToken ct = default) => inner.CommitAsync(ct);
        public override ValueTask AbandonAsync() => inner.AbandonAsync();
        public override void Discard() => inner.Discard();
    }

    private sealed class ReaderStoreInput(ReaderInput inner) : DeltaStoreInput
    {
        public ReaderInput Inner => inner;
        public override string DisplayName => inner.DisplayName;
        public override Task<Stream> OpenReadAsync(CancellationToken ct = default) => inner.OpenReadAsync(ct);
    }

    private sealed class WriterStoreOutput(WriterOutput inner) : DeltaStoreOutput
    {
        public override Stream Open() => inner.Open();
        public override ValueTask CommitAsync(CancellationToken ct = default) => inner.CommitAsync(ct);
        public override ValueTask AbandonAsync() => inner.AbandonAsync();
        public override void Discard() => inner.Discard();
    }
}
