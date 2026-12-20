using System.Diagnostics;
using System.IO.Pipes;
using System.Text;
using System.Text.Json;
using DtPipe.Jobs;
using Microsoft.Extensions.Logging;
using static DtPipe.Jobs.FragmentStandbyProtocol;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>
/// Maintains at most one pre-warmed, single-use <c>dtpipe fragment-standby</c> process when the node is idle.
/// Each claimed standby executes exactly one fragment and exits, keeping process-level isolation,
/// <c>--edges-only</c>, stream-rupture cancellation and <c>Kill</c> unchanged. Re-warming happens only after
/// the node returns to idle so no standby sits in memory alongside an active run.
/// </summary>
internal sealed class FragmentStandbyPool : IAsyncDisposable
{
    internal static readonly TimeSpan IdleStop = TimeSpan.FromMinutes(10);
    internal static readonly TimeSpan IdleCheck = TimeSpan.FromMinutes(1);
    internal static readonly TimeSpan ReadyTimeout = TimeSpan.FromSeconds(30);
    internal static readonly TimeSpan ShutdownGrace = TimeSpan.FromSeconds(2);
    private const string BundleExtractDir = "DOTNET_BUNDLE_EXTRACT_BASE_DIR";

    private readonly string _dtpipe;
    private readonly string _workingDirectory;
    private readonly IReadOnlyDictionary<string, string> _environment;
    private readonly bool _edgesOnly;
    private readonly ILogger _logger;

    private readonly object _gate = new();
    private Standby? _ready;
    private Task? _warming;
    private Timer? _idleTimer;
    private bool _disposed;
    private int _unavailable;

    public FragmentStandbyPool(
        string dtpipe,
        string workingDirectory,
        IReadOnlyDictionary<string, string> environment,
        bool edgesOnly,
        ILogger logger)
    {
        _dtpipe = dtpipe;
        _workingDirectory = workingDirectory;
        _environment = environment;
        _edgesOnly = edgesOnly;
        _logger = logger;
    }

    public bool Unavailable => Volatile.Read(ref _unavailable) != 0;

    /// <summary>Starts warming a standby in the background if none is ready or already starting.</summary>
    public void WarmInBackground()
    {
        lock (_gate)
        {
            if (_disposed || Unavailable || _ready is not null || (_warming is { IsCompleted: false }))
                return;
            _idleTimer ??= new Timer(_ => RetireIfIdle(), null, IdleCheck, IdleCheck);
            _warming = Task.Run(WarmAsync);
        }
    }

    /// <summary>
    /// Claims the ready standby, sends its single launch specification over the control pipe, closes the pipe,
    /// and returns the running process. Returns <c>null</c> without blocking when no standby is ready.
    /// </summary>
    public Process? TryClaim(
        IReadOnlyList<string> args,
        string? runDirectory,
        string? cursorOverride,
        IReadOnlyDictionary<string, string>? parameters)
    {
        Standby? standby;
        lock (_gate)
        {
            if (_disposed || _ready is null) return null;
            standby = _ready;
            _ready = null;
        }

        if (standby.HasExited)
        {
            standby.Dispose();
            return null;
        }

        try
        {
            var payload = Line(new FragmentStandbyLaunch(args, runDirectory, cursorOverride, parameters)) + "\n";
            var bytes = Encoding.UTF8.GetBytes(payload);
            standby.ControlPipe.Write(bytes);
            standby.ControlPipe.Flush();
            standby.ControlPipe.Dispose();
            return standby.Process;
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException or InvalidOperationException)
        {
            _logger.LogDebug(ex, "Pre-warmed fragment standby could not accept launch; falling back to cold start");
            standby.KillAndDispose();
            return null;
        }
    }

    private async Task WarmAsync()
    {
        var pipeName = NewControlPipeName();
        NamedPipeServerStream? controlPipe = null;
        Process? process = null;
        try
        {
            controlPipe = new NamedPipeServerStream(pipeName, PipeDirection.InOut, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);

            var psi = new ProcessStartInfo
            {
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            DtPipeProgram.Apply(psi, _dtpipe);
            if (_edgesOnly)
            {
                EdgesOnlyEnvironment.Restrict(psi.Environment);
            }
            else
            {
                foreach (var (name, value) in _environment)
                    psi.Environment[name] = value;
            }
            // Per-run values travel over the control pipe, never through the standby's process environment.
            psi.Environment.Remove(ParameterValues.Variable);
            psi.Environment.Remove(FragmentCursors.OverrideVariable);

            if (string.IsNullOrEmpty(psi.Environment.TryGetValue(BundleExtractDir, out var bundleDir) ? bundleDir : null)
                && (OperatingSystem.IsWindows() || string.IsNullOrEmpty(psi.Environment.TryGetValue("HOME", out var home) ? home : null)))
            {
                psi.Environment[BundleExtractDir] = Path.Combine(Path.GetTempPath(), ".net");
            }
            if (!string.IsNullOrWhiteSpace(_workingDirectory))
                psi.WorkingDirectory = _workingDirectory;

            psi.ArgumentList.Add(Command);
            psi.ArgumentList.Add(pipeName);
            if (_edgesOnly)
                psi.ArgumentList.Add("--edges-only");

            process = new Process { StartInfo = psi, EnableRaisingEvents = true };
            DtPipeProgram.Start(process);

            using var timeout = new CancellationTokenSource(ReadyTimeout);
            var connected = controlPipe.WaitForConnectionAsync(timeout.Token);
            var exited = process.WaitForExitAsync(timeout.Token);
            if (await Task.WhenAny(connected, exited) == exited)
            {
                await exited;
                MarkUnavailable($"the standby exited with code {process.ExitCode} before connecting to its control pipe");
                CleanupFailed(process, controlPipe);
                return;
            }
            await connected;

            string? line;
            using (var reader = new StreamReader(controlPipe, new UTF8Encoding(false), leaveOpen: true))
                line = await reader.ReadLineAsync(timeout.Token);

            FragmentStandbyReady? ready = null;
            try
            {
                ready = line is null ? null : JsonSerializer.Deserialize<FragmentStandbyReady>(line, Json);
            }
            catch (JsonException)
            {
            }

            if (ready?.Protocol != FragmentStandbyProtocol.Version)
            {
                MarkUnavailable("the standby exited or did not speak protocol version 1");
                CleanupFailed(process, controlPipe);
                return;
            }

            var standby = new Standby(process, controlPipe, Stopwatch.GetTimestamp());
            var installed = false;
            lock (_gate)
            {
                if (!_disposed && _ready is null)
                {
                    _ready = standby;
                    installed = true;
                }
            }
            if (!installed)
                standby.StopAndDispose(ShutdownGrace);
        }
        catch (Exception ex) when (ex is OperationCanceledException or TimeoutException)
        {
            _logger.LogDebug("Fragment standby did not become ready within {Timeout}s", ReadyTimeout.TotalSeconds);
            CleanupFailed(process, controlPipe);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Could not start pre-warmed fragment standby");
            CleanupFailed(process, controlPipe);
        }
    }

    private void MarkUnavailable(string reason)
    {
        if (Interlocked.Exchange(ref _unavailable, 1) == 0)
            _logger.LogWarning("the dtpipe at {DtPipe} did not start a fragment standby; fragments use cold starts (DtPipeNode__WarmStandby): {Reason}",
                _dtpipe, reason);
    }

    private void RetireIfIdle()
    {
        Standby? stale = null;
        lock (_gate)
        {
            if (_ready is not null && Stopwatch.GetElapsedTime(_ready.ReadyAt, Stopwatch.GetTimestamp()) >= IdleStop)
            {
                stale = _ready;
                _ready = null;
            }
        }
        stale?.StopAndDispose(ShutdownGrace);
    }

    public async ValueTask DisposeAsync()
    {
        Standby? ready;
        Task? warming;
        Timer? timer;
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            ready = _ready;
            _ready = null;
            warming = _warming;
            timer = _idleTimer;
            _idleTimer = null;
        }
        if (timer is not null) await timer.DisposeAsync();
        ready?.StopAndDispose(ShutdownGrace);
        if (warming is not null)
        {
            try { await warming.WaitAsync(ShutdownGrace); }
            catch (Exception) { /* shutting down */ }
        }
    }

    private static string NewControlPipeName()
    {
        var name = "sb-" + Guid.NewGuid().ToString("N")[..10];
        return OperatingSystem.IsWindows() ? name : Path.Combine(Path.GetTempPath(), "dtpipe-" + name);
    }

    private static void CleanupFailed(Process? process, NamedPipeServerStream? pipe)
    {
        try { pipe?.Dispose(); } catch (Exception) { }
        if (process is not null)
        {
            try { if (!process.HasExited) process.Kill(entireProcessTree: true); } catch (Exception) { }
            process.Dispose();
        }
    }

    private sealed class Standby(Process process, NamedPipeServerStream controlPipe, long readyAt) : IDisposable
    {
        public Process Process { get; } = process;
        public NamedPipeServerStream ControlPipe { get; } = controlPipe;
        public long ReadyAt { get; } = readyAt;

        public bool HasExited
        {
            get
            {
                try { return Process.HasExited; }
                catch (InvalidOperationException) { return true; }
            }
        }

        public void StopAndDispose(TimeSpan grace)
        {
            try { ControlPipe.Dispose(); } catch (Exception) { }
            try
            {
                if (!Process.HasExited && !Process.WaitForExit((int)grace.TotalMilliseconds))
                    Process.Kill(entireProcessTree: true);
            }
            catch (Exception) { }
            Process.Dispose();
        }

        public void KillAndDispose()
        {
            try { ControlPipe.Dispose(); } catch (Exception) { }
            try { if (!Process.HasExited) Process.Kill(entireProcessTree: true); } catch (Exception) { }
            Process.Dispose();
        }

        public void Dispose()
        {
            try { ControlPipe.Dispose(); } catch (Exception) { }
            Process.Dispose();
        }
    }
}
