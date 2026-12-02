using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace DtPipe.Adapters.Common;

/// <summary>
/// <see cref="WriterOutput"/> backed by an object store's staged upload. Opening it sends nothing; the object
/// is published only when <see cref="CommitAsync"/> runs at the end of <c>CompleteAsync</c>.
/// </summary>
internal sealed class ObjectWriterOutput(Func<PartedUploadStream> open) : WriterOutput
{
    private PartedUploadStream? _stream;

    public override bool IsLocal => false;

    public override string? LocalPath => null;

    public override Stream Open() => _stream = open();

    public override ValueTask CommitAsync(CancellationToken ct = default)
        => _stream is null ? ValueTask.CompletedTask : _stream.CommitAsync(ct);

    public override ValueTask AbandonAsync()
        => _stream is null ? ValueTask.CompletedTask : _stream.AbandonAsync();
}
