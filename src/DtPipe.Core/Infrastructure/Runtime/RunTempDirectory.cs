namespace DtPipe.Core.Infrastructure.Runtime;

/// <summary>
/// Run-scoped temporary directory armed for the call chain without writing the process environment.
/// DuckDB spill directories resolve under <see cref="Current"/> when set, else <see cref="Path.GetTempPath"/>.
/// </summary>
public static class RunTempDirectory
{
    private static readonly AsyncLocal<string?> Armed = new();

    public static string? Current => Armed.Value;

    public static IDisposable Arm(string? directory)
    {
        var previous = Armed.Value;
        Armed.Value = string.IsNullOrWhiteSpace(directory) ? null : directory;
        return new Restorer(previous);
    }

    private sealed class Restorer(string? previous) : IDisposable
    {
        private bool _disposed;

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            Armed.Value = previous;
        }
    }
}
