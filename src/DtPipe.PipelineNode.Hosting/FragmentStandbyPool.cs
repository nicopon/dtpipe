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
/// Each standby is started with a temporary directory of its own (<c>TMPDIR</c>, <c>TEMP</c>, <c>TMP</c>), since its
/// environment is fixed before the run it serves is known: a claimed standby hands it to <see cref="FragmentRun"/>, which
/// removes it with the run's directory, and one never claimed removes it when it is stopped.
/// </summary>
internal sealed class FragmentStandbyPool : IAsyncDisposable
{
    internal static readonly TimeSpan IdleStop = TimeSpan.FromMinutes(10);
    internal static readonly TimeSpan IdleCheck = TimeSpan.FromMinutes(1);
    internal static readonly TimeSpan ReadyTimeout = TimeSpan.FromSeconds(30);
    internal static readonly TimeSpan ShutdownGrace = TimeSpan.FromSeconds(2);
    private const int StderrTailLines = 5;

    private readonly string _dtpipe;
    private readonly string? _workingDirectory;
    private readonly string _temporaryRoot;
    private readonly IReadOnlyDictionary<string, string> _environment;
    private readonly bool _edgesOnly;
    private readonly ILogger _logger;
    private readonly Func<bool>? _isIdle;
    private readonly int _maxRuns;

    private readonly object _gate = new();
    private readonly CancellationTokenSource _disposeCts = new();
    private Standby? _ready;
    private Task? _warming;
    private Timer? _idleTimer;
    private bool _disposed;
    private bool _everSucceeded;
    private int _unavailable;

    public FragmentStandbyPool(
        string dtpipe,
        string? workingDirectory,
        IReadOnlyDictionary<string, string> environment,
        bool edgesOnly,
        ILogger logger,
        Func<bool>? isIdle = null,
        int maxRuns = 0,
        string? temporaryRoot = null)
    {
        _dtpipe = dtpipe;
        _workingDirectory = workingDirectory;
        _environment = environment;
        _edgesOnly = edgesOnly;
        _logger = logger;
        _isIdle = isIdle;
        _maxRuns = maxRuns;
        _temporaryRoot = temporaryRoot ?? Path.GetTempPath();
    }

    public bool Unavailable => Volatile.Read(ref _unavailable) != 0;

    /// <summary>Starts warming a standby in the background if none is ready or already starting.</summary>
    public void WarmInBackground()
    {
        lock (_gate)
        {
            if (_disposed || Unavailable || _ready is not null || (_warming is { IsCompleted: false })
                || (_isIdle is not null && !_isIdle()))
                return;
            _idleTimer ??= new Timer(_ => RetireIfIdle(), null, IdleCheck, IdleCheck);
            _warming = Task.Run(WarmAsync);
        }
    }

    /// <summary>
    /// Claims the ready standby, sends its single launch specification over the control pipe, closes the pipe,
    /// and returns the running process with its temporary directory. Returns <c>null</c> without blocking when no standby is ready.
    /// </summary>
    public PrewarmedChild? TryClaim(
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
            if (OperatingSystem.IsWindows())
                standby.ControlPipe.WaitForPipeDrain();
            standby.ControlPipe.Dispose();
            return new PrewarmedChild(standby.Process, standby.TemporaryDirectory);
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
        var pipeName = DtPipeProgram.NewPipeName("sb-");
        var temporary = Path.Combine(_temporaryRoot, "standby-" + Guid.NewGuid().ToString("N")[..10]);
        NamedPipeServerStream? controlPipe = null;
        Process? process = null;
        try
        {
            if (_disposeCts.IsCancellationRequested) return;

            Directory.CreateDirectory(temporary);
            controlPipe = new NamedPipeServerStream(pipeName, PipeDirection.InOut, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);

            var psi = DtPipeProgram.CreateFragmentStartInfo(
                _dtpipe,
                _edgesOnly,
                _edgesOnly ? null : _environment,
                _workingDirectory);
            // Per-run values travel over the control pipe, never through the standby's process environment.
            psi.Environment.Remove(ParameterValues.Variable);
            psi.Environment.Remove(FragmentCursors.OverrideVariable);
            DtPipeProgram.SetTemporaryDirectory(psi.Environment, temporary);
            if (_maxRuns > 1)
                psi.Environment["DTPIPE_MAX_RUNS"] = _maxRuns.ToString(System.Globalization.CultureInfo.InvariantCulture);

            psi.ArgumentList.Add(Command);
            psi.ArgumentList.Add(pipeName);
            if (_edgesOnly)
                psi.ArgumentList.Add("--edges-only");

            process = new Process { StartInfo = psi, EnableRaisingEvents = true };
            DtPipeProgram.Start(process);

            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(_disposeCts.Token);
            timeout.CancelAfter(ReadyTimeout);
            var connected = controlPipe.WaitForConnectionAsync(timeout.Token);
            var exited = process.WaitForExitAsync(timeout.Token);
            if (await Task.WhenAny(connected, exited) == exited)
            {
                await exited;
                var stderr = await ReadExitedStderrTailAsync(process);
                HandleWarmFailure($"the standby exited with code {process.ExitCode} before connecting to its control pipe{FormatStderr(stderr)}");
                CleanupFailed(process, controlPipe, temporary);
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
                var stderr = process.HasExited ? await ReadExitedStderrTailAsync(process) : "";
                HandleWarmFailure($"the standby exited or did not speak protocol version {FragmentStandbyProtocol.Version}{FormatStderr(stderr)}");
                CleanupFailed(process, controlPipe, temporary);
                return;
            }

            var standby = new Standby(process, controlPipe, temporary, Stopwatch.GetTimestamp());
            var installed = false;
            lock (_gate)
            {
                _everSucceeded = true;
                if (!_disposed && _ready is null && (_isIdle is null || _isIdle()))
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
            if (!_disposeCts.IsCancellationRequested)
                _logger.LogDebug("Fragment standby did not become ready within {Timeout}s", ReadyTimeout.TotalSeconds);
            CleanupFailed(process, controlPipe, temporary);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Could not start pre-warmed fragment standby");
            CleanupFailed(process, controlPipe, temporary);
        }
    }

    private void HandleWarmFailure(string reason)
    {
        bool everSucceeded;
        lock (_gate) everSucceeded = _everSucceeded;
        if (!everSucceeded)
        {
            if (Interlocked.Exchange(ref _unavailable, 1) == 0)
                _logger.LogWarning("the dtpipe at {DtPipe} did not start a fragment standby; fragments use cold starts (DtPipeNode__WarmStandby): {Reason}",
                    _dtpipe, reason);
        }
        else
        {
            _logger.LogWarning("Pre-warmed fragment standby failed; next idle cycle will retry: {Reason}", reason);
        }
    }

    // Read only after the standby has exited so we never compete with FragmentRun.DrainStderrAsync on a live process.
    private static async Task<string> ReadExitedStderrTailAsync(Process process)
    {
        try
        {
            using var bound = new CancellationTokenSource(TimeSpan.FromMilliseconds(500));
            var tail = new Queue<string>(StderrTailLines);
            while (await process.StandardError.ReadLineAsync(bound.Token) is { } line)
            {
                if (string.IsNullOrWhiteSpace(line)) continue;
                if (tail.Count == StderrTailLines) tail.Dequeue();
                tail.Enqueue(line.Trim());
            }
            return string.Join(" | ", tail);
        }
        catch (Exception)
        {
            return "";
        }
    }

    private static string FormatStderr(string stderr) => stderr.Length == 0 ? "" : $": {stderr}";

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
        _disposeCts.Cancel();
        ready?.StopAndDispose(ShutdownGrace);
        if (warming is not null)
        {
            try { await warming.WaitAsync(ShutdownGrace); }
            catch (Exception) { /* shutting down */ }
        }
        _disposeCts.Dispose();
    }

    private static void CleanupFailed(Process? process, NamedPipeServerStream? pipe, string temporary)
    {
        try { pipe?.Dispose(); } catch (Exception) { }
        if (process is not null) Kill(process);
        RemoveDirectory(temporary);
    }

    /// <summary>Ends a standby's process and waits for it: Windows keeps a directory a live process works in.</summary>
    private static void Kill(Process process)
    {
        try
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                process.WaitForExit((int)ShutdownGrace.TotalMilliseconds);
            }
        }
        catch (Exception) { }
        process.Dispose();
    }

    private static void RemoveDirectory(string directory)
    {
        try { Directory.Delete(directory, recursive: true); }
        catch (Exception) { /* best-effort: the state directory goes with the host */ }
    }

    private sealed class Standby(Process process, NamedPipeServerStream controlPipe, string temporaryDirectory, long readyAt) : IDisposable
    {
        public Process Process { get; } = process;
        public NamedPipeServerStream ControlPipe { get; } = controlPipe;
        public string TemporaryDirectory { get; } = temporaryDirectory;
        public long ReadyAt { get; } = readyAt;

        public bool HasExited
        {
            get
            {
                try { return Process.HasExited; }
                catch (InvalidOperationException) { return true; }
            }
        }

        // A standby that is not claimed takes its temporary directory with it.
        public void StopAndDispose(TimeSpan grace)
        {
            try { ControlPipe.Dispose(); } catch (Exception) { }
            try
            {
                if (!Process.HasExited) Process.WaitForExit((int)grace.TotalMilliseconds);
            }
            catch (Exception) { }
            Kill(Process);
            RemoveDirectory(TemporaryDirectory);
        }

        public void KillAndDispose()
        {
            try { ControlPipe.Dispose(); } catch (Exception) { }
            Kill(Process);
            RemoveDirectory(TemporaryDirectory);
        }

        public void Dispose()
        {
            try { ControlPipe.Dispose(); } catch (Exception) { }
            Process.Dispose();
            RemoveDirectory(TemporaryDirectory);
        }
    }
}
