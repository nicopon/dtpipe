namespace DtPipe.Adapters.Shared.Infrastructure;

/// <summary>
/// Runs a call that holds its thread where a cancellation token does not reach: an engine in the process (DuckDB,
/// SQLite), or a driver that reads a cell on its socket synchronously. Cancelling the token interrupts the engine, each
/// one by its own function, and the call then ends as a cancellation.
/// </summary>
/// <remarks>
/// <para>
/// The interruption is sent again until the call returns: an engine forgets one that comes while no statement runs, so
/// a single one sent just before the statement starts would stop nothing.
/// </para>
/// <para>
/// None is sent once the call has returned. The statement that follows on the connection may be the rollback of the run.
/// </para>
/// <para>
/// A fault of a call whose token is cancelled is that cancellation, however the engine spells it: taken for a fault, it
/// ends a run the user stopped with exit 1 instead of 130.
/// </para>
/// </remarks>
public static class InterruptibleCall
{
    private static readonly TimeSpan Again = TimeSpan.FromMilliseconds(100);

    /// <summary>Runs <paramref name="call"/>, a call that returns only once the engine has answered.</summary>
    public static T Run<T>(Action interrupt, Func<T> call, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        using var interruption = new Interruption(interrupt, ct);
        try
        {
            return call();
        }
        catch (Exception fault) when (IsCancellation(fault, ct))
        {
            throw Cancelled(fault, ct);
        }
    }

    /// <summary>Runs <paramref name="call"/>, whose synchronous part may hold the thread too.</summary>
    public static async Task<T> RunAsync<T>(Action interrupt, Func<Task<T>> call, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        using var interruption = new Interruption(interrupt, ct);
        try
        {
            return await call().ConfigureAwait(false);
        }
        catch (Exception fault) when (IsCancellation(fault, ct))
        {
            throw Cancelled(fault, ct);
        }
    }

    /// <inheritdoc cref="RunAsync{T}(Action, Func{Task{T}}, CancellationToken)"/>
    public static Task RunAsync(Action interrupt, Func<Task> call, CancellationToken ct)
        => RunAsync(interrupt, async () =>
        {
            await call().ConfigureAwait(false);
            return true;
        }, ct);

    private static bool IsCancellation(Exception fault, CancellationToken ct)
        => ct.IsCancellationRequested && fault is not OperationCanceledException;

    private static OperationCanceledException Cancelled(Exception fault, CancellationToken ct)
        => new($"The run was cancelled: {fault.Message}", fault, ct);

    private sealed class Interruption : IDisposable
    {
        private readonly Action _interrupt;
        private readonly Lock _gate = new();
        private readonly CancellationTokenRegistration _registration;
        private Timer? _timer;
        private bool _returned;

        public Interruption(Action interrupt, CancellationToken ct)
        {
            _interrupt = interrupt;
            _registration = ct.UnsafeRegister(static self => ((Interruption)self!).Begin(), this);
        }

        // On a thread of its own: the one that cancels is the console's, or a branch's.
        private void Begin()
        {
            lock (_gate)
            {
                if (_returned) return;
                _timer = new Timer(static self => ((Interruption)self!).Interrupt(), this, TimeSpan.Zero, Timeout.InfiniteTimeSpan);
            }
        }

        // Under the gate, so that a call that returns waits for the interruption already sent.
        private void Interrupt()
        {
            lock (_gate)
            {
                if (_returned) return;
                try
                {
                    _interrupt();
                }
                catch (Exception)
                {
                    // A driver may refuse to cancel a statement that has not started, or has just ended.
                }
                _timer!.Change(Again, Timeout.InfiniteTimeSpan);
            }
        }

        public void Dispose()
        {
            _registration.Dispose();
            lock (_gate)
            {
                _returned = true;
                _timer?.Dispose();
            }
        }
    }
}
