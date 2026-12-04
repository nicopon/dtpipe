namespace DtPipe.Coordinator.Server;

/// <summary>
/// How often one monitor reads the runs: every request the <c>monitor</c> policy admits to <c>/health/runs</c> and <c>/health/runs/{id}</c>
/// is counted under its caller's identity (<see cref="Access.TrustedIdp.SubjectOf"/>), in a window of a minute that opens at the identity's
/// first request and closes a minute later; the request past <see cref="PerMinute"/> is refused and nothing waits. A refused request is not counted, so
/// the next window opens a minute after the first whatever the caller sends meanwhile. Never keyed by the caller's address: behind
/// a proxy the server reads no forwarded header, so every caller would share one. A key is the subject of a token the policy admitted,
/// an enabled monitor's, so the table holds one entry per monitor identity. Distinct from <see cref="Access.KeyExchangeLimits"/>, whose
/// windows count only the refused keys.
/// </summary>
internal sealed class MonitorRunLimits(int perMinute, TimeProvider? time = null)
{
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(1);

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly object _gate = new();
    private readonly Dictionary<string, (long Opened, int Count)> _windows = new(StringComparer.Ordinal);

    /// <summary>How many requests an identity is admitted per window.</summary>
    public int PerMinute { get; } = perMinute;

    /// <summary>Counts one request of <paramref name="identity"/>: null while its window has room, else how long until the next one opens.</summary>
    public TimeSpan? Admit(string identity)
    {
        var now = _time.GetTimestamp();
        lock (_gate)
        {
            var (opened, count) = _windows.TryGetValue(identity, out var kept) ? kept : (now, 0);
            var age = _time.GetElapsedTime(opened, now);
            if (age >= Window) (opened, count, age) = (now, 0, TimeSpan.Zero);
            if (count >= PerMinute)
            {
                _windows[identity] = (opened, count);
                return Window - age;
            }
            _windows[identity] = (opened, count + 1);
            return null;
        }
    }
}
