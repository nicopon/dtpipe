using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace DtPipe.Adapters.Common;

/// <summary>
/// <see cref="ReaderInput"/> over an <see cref="IRangedObject"/>, read through a <see cref="RangeReadStream"/>.
/// The head is read once, so a format reader that opens its source twice, to infer types and then to read,
/// reads one version of the object or fails.
/// </summary>
internal sealed class RangedReaderInput : ReaderInput
{
    private readonly IRangedObject _source;
    private readonly string _displayTarget;
    private readonly Func<string?, string> _redact;
    private ObjectHead? _head;

    public RangedReaderInput(IRangedObject source, string displayTarget, Func<string?, string> redact)
    {
        _source = source;
        _displayTarget = displayTarget;
        _redact = redact;
    }

    public override bool IsLocal => false;

    public override bool IsStdio => false;

    public override bool CanReopen => true;

    public override string DisplayName => _displayTarget;

    public override async Task<Stream> OpenReadAsync(CancellationToken ct = default)
    {
        try
        {
            _head ??= await _source.HeadAsync(ct).ConfigureAwait(false);
        }
        catch (Exception) when (ct.IsCancellationRequested)
        {
            throw new OperationCanceledException(ct);
        }
        catch (Exception ex)
        {
            throw ObjectStorageFault.Read(_displayTarget, _redact, ex);
        }

        return new RangeReadStream(_source, _head, _displayTarget, _redact, ct);
    }
}
