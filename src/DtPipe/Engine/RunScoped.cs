namespace DtPipe.Engine;

/// <summary>
/// A value one run's calls share without passing it: it flows with the logical call, through <c>await</c> and into the tasks that run
/// the branches, and no other call sees it, whatever runs beside it. A value set inside an <c>async</c> method is gone once that
/// method returns, so the scope is opened by a frame that encloses the run.
/// </summary>
internal sealed class RunScoped<T>
{
    private readonly AsyncLocal<T?> _current = new();

    /// <summary>The value of the innermost scope open around this call; the default outside one.</summary>
    internal T? Value => _current.Value;

    /// <summary>Gives <paramref name="value"/> to every call made inside the returned scope; the value it covered comes back at its end.</summary>
    internal IDisposable Arm(T? value)
    {
        var scope = new Scope(this, _current.Value);
        _current.Value = value;
        return scope;
    }

    private sealed class Scope(RunScoped<T> owner, T? covered) : IDisposable
    {
        private bool _closed;

        public void Dispose()
        {
            if (_closed) return;
            _closed = true;
            owner._current.Value = covered;
        }
    }
}
