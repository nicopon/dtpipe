namespace DtPipe.Cli.Agent;

/// <summary>
/// The two bounds of one model call, and the token it runs under. The deadline asks whether the call will ever end, the idle ceiling
/// whether anything is still coming. Only the second starts again at each sign of life (<see cref="Heard"/>), so a model that keeps
/// producing is never cut off as silent and is not unbounded either.
///
/// <para>
/// Which bound tripped is kept the instant it fires, not read off a flag afterwards: on a loaded machine both can have elapsed by the
/// time the cancellation is observed, and a stalled endpoint would be told it was producing output the whole time. The two sources are
/// independent for the same reason, a linked child being unable to say which of them elapsed.
/// </para>
/// </summary>
internal sealed class CallBounds : IDisposable
{
    private const int Idle = 1, Total = 2;

    private readonly TimeSpan _idleCeiling;
    private readonly CancellationTokenSource _total;
    private readonly CancellationTokenSource _idle;
    private readonly CancellationTokenSource _either;
    private int _tripped;

    internal CallBounds(TimeSpan idleCeiling, CancellationToken ct)
    {
        _idleCeiling = idleCeiling;
        Deadline = TurnLimits.CallDeadline(idleCeiling);
        _total = new CancellationTokenSource(Deadline);
        _idle = new CancellationTokenSource(idleCeiling);
        _total.Token.Register(() => Interlocked.CompareExchange(ref _tripped, Total, 0));
        _idle.Token.Register(() => Interlocked.CompareExchange(ref _tripped, Idle, 0));
        _either = CancellationTokenSource.CreateLinkedTokenSource(ct, _total.Token, _idle.Token);
    }

    /// <summary>The caller's token and both bounds.</summary>
    internal CancellationToken Token => _either.Token;

    internal TimeSpan Deadline { get; }

    /// <summary>Whether the call ran to its deadline, rather than went silent.</summary>
    internal bool PastDeadline => Volatile.Read(ref _tripped) == Total;

    /// <summary>The model sent something: a live stream is not a stall.</summary>
    internal void Heard() => _idle.CancelAfter(_idleCeiling);

    public void Dispose()
    {
        _either.Dispose();
        _idle.Dispose();
        _total.Dispose();
    }
}
