using System.Diagnostics;
using System.Text;
using System.Text.Json;
using DtPipe.Jobs;
using Microsoft.Extensions.Logging;
using static DtPipe.Jobs.ReadWorkerProtocol;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>No worker took the read: it runs as a child.</summary>
internal sealed class ReadWorkerNotStartedException(string message) : Exception(message);

/// <summary>
/// The resident <c>dtpipe read-worker</c> processes a host serves its brick reads with: at most <c>count</c>, one request at a time
/// each. A worker starts with the first read that needs one, stays between reads, and is retired after
/// <see cref="IdleStop"/> without one, after <see cref="RecycleRequests"/> requests, or when its working set has grown by
/// <see cref="RecycleGrowth"/> since its first answer. A read that outlives its bound kills its worker, and the next read starts
/// another; a worker that dies fails the read it held with what it wrote on its error output. A dtpipe that ran and did not speak
/// the protocol (it is older, or is no dtpipe) ends the use of workers for the life of the host, said once. A start that fails
/// otherwise (the program cannot start) sends that read to a child with a warning, and the next read tries again; a start past the
/// read's bound fails that read alone. Retiring closes the worker's
/// stdin, which ends it (<see cref="Retirement"/>), and only then kills it; so does disposing, in <see cref="Shutdown"/>.
/// </summary>
internal sealed class ReadWorkers(
    string dtpipe, string workingDirectory, IReadOnlyDictionary<string, string> environment, int count, ILogger logger) : IAsyncDisposable
{
    internal const int RecycleRequests = 200;
    internal const long RecycleGrowth = 100L * 1024 * 1024;
    internal static readonly TimeSpan IdleStop = TimeSpan.FromMinutes(10);
    internal static readonly TimeSpan IdleCheck = TimeSpan.FromMinutes(1);
    internal static readonly TimeSpan Retirement = TimeSpan.FromSeconds(5);
    internal static readonly TimeSpan Shutdown = TimeSpan.FromSeconds(2);
    private const int StderrLines = 20;

    private readonly SemaphoreSlim _places = new(count);
    private readonly object _gate = new();
    private readonly List<Worker> _free = [];
    private readonly HashSet<Worker> _alive = [];
    private readonly List<Task> _retiring = [];
    private Timer? _idle;
    private bool _disposed;
    private int _unavailable;

    /// <summary>True once a dtpipe ran and did not speak the protocol: every read after it goes to a child.</summary>
    public bool Unavailable => Volatile.Read(ref _unavailable) != 0;

    /// <summary>
    /// Runs <paramref name="request"/> on a free worker, starting one when there is none, within <paramref name="bound"/>, which the
    /// wait for a place and a cold start are part of. Throws <see cref="TimeoutException"/> past it and
    /// <see cref="ReadWorkerNotStartedException"/> when no worker could take the read, which the caller runs as a child.
    /// </summary>
    public async Task<ReadWorkerResponse> RunAsync(ReadWorkerRequest request, TimeSpan bound, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (Unavailable) throw new ReadWorkerNotStartedException("The read workers are not available.");
        var clock = Stopwatch.StartNew();
        TimeSpan Left() => bound - clock.Elapsed is { } left && left > TimeSpan.Zero ? left : TimeSpan.Zero;
        var timeout = new TimeoutException($"dtpipe did not answer within {bound.TotalSeconds:F0}s.");
        if (!await _places.WaitAsync(Left(), ct)) throw timeout;
        try
        {
            for (var attempt = 0; ; attempt++)
            {
                var worker = TakeFree();
                var reused = worker is not null;
                worker ??= await StartAsync(Left(), ct, timeout);
                try
                {
                    var response = await worker.ExchangeAsync(request, Left(), ct);
                    Release(worker, response);
                    return response;
                }
                catch (WorkerStoppedException e) when (reused && e.BeforeRequest && attempt == 0)
                {
                    // The worker died between two reads, before it took this one: another starts, and the read does not fail.
                    Discard(worker);
                }
                catch (TimeoutException)
                {
                    Discard(worker);
                    throw timeout;
                }
                catch (Exception)
                {
                    Discard(worker);
                    throw;
                }
            }
        }
        finally
        {
            _places.Release();
        }
    }

    private async Task<Worker> StartAsync(TimeSpan bound, CancellationToken ct, TimeoutException timeout)
    {
        Worker? worker = null;
        try
        {
            worker = Worker.Start(dtpipe, workingDirectory, environment);
            lock (_gate)
            {
                if (_disposed) throw new ObjectDisposedException(nameof(ReadWorkers));
                _alive.Add(worker);
                _idle ??= new Timer(_ => RetireIdle(), null, IdleCheck, IdleCheck);
            }
            await worker.ReadyAsync(bound, ct);
            return worker;
        }
        catch (Exception e) when (e is not OperationCanceledException and not ObjectDisposedException)
        {
            if (worker is not null) Discard(worker);
            // A cold start past the bound fails this read alone: a slow host is no reason to give workers up.
            if (e is TimeoutException) throw timeout;
            if (e is WorkerStoppedException stopped)
            {
                // The dtpipe ran and did not speak the protocol: no later start will.
                if (Interlocked.Exchange(ref _unavailable, 1) == 0)
                    logger.LogWarning(
                        "the dtpipe at {DtPipe} did not start a read worker; reads use child processes (DtPipeNode__BrickReads): {Cause}",
                        dtpipe, stopped.Message);
                throw new ReadWorkerNotStartedException(stopped.Message);
            }
            logger.LogWarning("the dtpipe at {DtPipe} did not start a read worker; this read uses a child process: {Cause}", dtpipe, e.Message);
            throw new ReadWorkerNotStartedException(e.Message);
        }
        catch (Exception)
        {
            if (worker is not null) Discard(worker);
            throw;
        }
    }

    private Worker? TakeFree()
    {
        while (true)
        {
            Worker worker;
            lock (_gate)
            {
                if (_free.Count == 0) return null;
                worker = _free[^1];
                _free.RemoveAt(_free.Count - 1);
            }
            if (!worker.HasExited) return worker;
            Discard(worker);
        }
    }

    private void Release(Worker worker, ReadWorkerResponse response)
    {
        worker.Requests++;
        worker.FirstWorkingSet ??= response.WorkingSet;
        worker.LastUsed = Stopwatch.GetTimestamp();
        var worn = worker.Requests >= RecycleRequests || response.WorkingSet - worker.FirstWorkingSet > RecycleGrowth;
        lock (_gate)
        {
            if (!worn && !_disposed)
            {
                _free.Add(worker);
                return;
            }
        }
        Retire(worker);
    }

    /// <summary>Ends a worker that failed a request or a start: it is killed if it lives, and its pipes are closed.</summary>
    private void Discard(Worker worker)
    {
        lock (_gate)
        {
            _alive.Remove(worker);
            _free.Remove(worker);
        }
        worker.Kill();
        worker.Dispose();
    }

    /// <summary>
    /// Closes the stdin of a worker the caller holds (it is on no list a read takes from) so it ends by itself, and kills it if it
    /// has not ended in <see cref="Retirement"/>.
    /// </summary>
    private void Retire(Worker worker)
    {
        lock (_gate)
        {
            _retiring.RemoveAll(t => t.IsCompleted);
            _retiring.Add(Task.Run(async () =>
            {
                await worker.StopAsync(Retirement);
                lock (_gate) _alive.Remove(worker);
                worker.Dispose();
            }));
        }
    }

    private void RetireIdle()
    {
        List<Worker> idle;
        lock (_gate)
        {
            var now = Stopwatch.GetTimestamp();
            idle = _free.Where(w => Stopwatch.GetElapsedTime(w.LastUsed, now) >= IdleStop).ToList();
            // Off the free list in the section that picked them, so a read cannot take a worker that is being retired.
            foreach (var worker in idle) _free.Remove(worker);
        }
        foreach (var worker in idle) Retire(worker);
    }

    public async ValueTask DisposeAsync()
    {
        List<Worker> alive;
        Task[] retiring;
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            alive = [.. _alive];
            _free.Clear();
            retiring = [.. _retiring];
        }
        if (_idle is { } timer) await timer.DisposeAsync();
        await Task.WhenAll(alive.Select(async w =>
        {
            await w.StopAsync(Shutdown);
            w.Dispose();
        }).Concat(retiring));
        lock (_gate) _alive.Clear();
    }

    private sealed class WorkerStoppedException(string message, bool beforeRequest) : Exception(message)
    {
        /// <summary>True when the request could not be written: the worker had already gone, and never saw it.</summary>
        public bool BeforeRequest { get; } = beforeRequest;
    }

    /// <summary>One <c>dtpipe read-worker</c> process: its pipes, the last lines of its error output and what it has served.</summary>
    private sealed class Worker : IDisposable
    {
        private readonly Process _process;
        private readonly StreamWriter _stdin;
        private readonly StreamReader _stdout;
        private readonly Queue<string> _stderr = new();

        public int Requests { get; set; }
        public long? FirstWorkingSet { get; set; }
        public long LastUsed { get; set; } = Stopwatch.GetTimestamp();

        private Worker(Process process)
        {
            _process = process;
            _stdin = new StreamWriter(process.StandardInput.BaseStream, new UTF8Encoding(false)) { NewLine = "\n" };
            _stdout = new StreamReader(process.StandardOutput.BaseStream, new UTF8Encoding(false));
            _ = Task.Run(PumpStderrAsync);
        }

        public bool HasExited
        {
            get
            {
                try { return _process.HasExited; }
                catch (InvalidOperationException) { return true; }
            }
        }

        public static Worker Start(string dtpipe, string workingDirectory, IReadOnlyDictionary<string, string> environment)
        {
            var start = new ProcessStartInfo
            {
                RedirectStandardInput = true,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                WorkingDirectory = workingDirectory,
            };
            DtPipeProgram.Apply(start, dtpipe);
            start.ArgumentList.Add(Command);
            foreach (var (name, value) in environment) start.Environment[name] = value;
            // A request carries its own values (--params): a worker takes none from its environment, which it reads once.
            start.Environment.Remove(ParameterValues.Variable);
            start.Environment.Remove(FragmentCursors.OverrideVariable);
            start.Environment["NO_COLOR"] = "1";
            start.Environment["DTPIPE_NO_TUI"] = "1";
            var process = new Process { StartInfo = start };
            try
            {
                DtPipeProgram.Start(process);
            }
            catch
            {
                process.Dispose();
                throw;
            }
            return new Worker(process);
        }

        /// <summary>Waits for the line that says the worker speaks this protocol.</summary>
        public async Task ReadyAsync(TimeSpan bound, CancellationToken ct)
        {
            var line = await ReadLineAsync(bound, ct);
            ReadWorkerReady? ready = null;
            try
            {
                ready = line is null ? null : JsonSerializer.Deserialize<ReadWorkerReady>(line, Json);
            }
            catch (JsonException)
            {
            }
            if (ready?.Protocol != ReadWorkerProtocol.Version)
                throw await StoppedAsync(line is null ? "it ended before it was ready" : "it answered something other than its ready line", false);
        }

        public async Task<ReadWorkerResponse> ExchangeAsync(ReadWorkerRequest request, TimeSpan bound, CancellationToken ct)
        {
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
            limit.CancelAfter(bound);
            try
            {
                await _stdin.WriteLineAsync(Line(request).AsMemory(), limit.Token);
                await _stdin.FlushAsync(limit.Token);
            }
            catch (Exception e) when (e is IOException or ObjectDisposedException)
            {
                throw await StoppedAsync("it could not take a request", true);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                throw new TimeoutException();
            }
            var line = await ReadLineAsync(bound, ct);
            ReadWorkerResponse? response = null;
            try
            {
                response = line is null ? null : JsonSerializer.Deserialize<ReadWorkerResponse>(line, Json);
            }
            catch (JsonException)
            {
            }
            if (response is null || response.Id != request.Id)
                throw await StoppedAsync(line is null ? "it ended without answering" : "it answered something other than its request", false);
            return response;
        }

        private async Task<string?> ReadLineAsync(TimeSpan bound, CancellationToken ct)
        {
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
            limit.CancelAfter(bound);
            try
            {
                return await _stdout.ReadLineAsync(limit.Token);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                throw new TimeoutException();
            }
        }

        /// <summary>The failure of a worker that stopped, with its exit code and the last lines it wrote on its error output.</summary>
        private async Task<WorkerStoppedException> StoppedAsync(string what, bool beforeRequest)
        {
            var code = "unknown";
            try
            {
                using var wait = new CancellationTokenSource(TimeSpan.FromSeconds(1));
                await _process.WaitForExitAsync(wait.Token);
                code = _process.ExitCode.ToString();
            }
            catch (Exception)
            {
                // Still running: it said something it should not have, and is killed by the caller.
            }
            await Task.Delay(50);
            string tail;
            lock (_stderr) tail = string.Join('\n', _stderr);
            return new WorkerStoppedException(
                $"the dtpipe read worker stopped ({what}; exit code {code}){(tail.Length > 0 ? ": " + tail : "")}", beforeRequest);
        }

        private async Task PumpStderrAsync()
        {
            try
            {
                while (await _process.StandardError.ReadLineAsync() is { } line)
                {
                    lock (_stderr)
                    {
                        _stderr.Enqueue(line);
                        while (_stderr.Count > StderrLines) _stderr.Dequeue();
                    }
                }
            }
            catch (Exception)
            {
                // The pipe closed with the process.
            }
        }

        /// <summary>Ends the worker by closing its stdin, and kills it when it has not ended within <paramref name="grace"/>.</summary>
        public async Task StopAsync(TimeSpan grace)
        {
            try { _stdin.Close(); } catch (Exception) { }
            try
            {
                using var wait = new CancellationTokenSource(grace);
                await _process.WaitForExitAsync(wait.Token);
            }
            catch (Exception)
            {
                Kill();
            }
        }

        public void Kill()
        {
            try
            {
                if (!_process.HasExited) _process.Kill(entireProcessTree: true);
            }
            catch (Exception)
            {
            }
        }

        public void Dispose() => _process.Dispose();
    }
}
