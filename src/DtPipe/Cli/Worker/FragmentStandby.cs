using System.IO.Pipes;
using System.Text;
using System.Text.Json;
using DtPipe.Core.Infrastructure.Runtime;
using DtPipe.Jobs;
using DuckDB.NET.Data;
using Microsoft.Extensions.DependencyInjection;
using static DtPipe.Jobs.FragmentStandbyProtocol;

namespace DtPipe.Cli.Worker;

/// <summary>
/// Single-use pre-warmed fragment process. Connects to the host's control pipe so
/// <c>Console.In</c> and <c>Console.Out</c> remain untouched for primary <c>arrow:-</c> edges,
/// warms component discovery (and DuckDB when <c>--edges-only</c>), announces readiness,
/// runs at most one launch specification, and exits with its exit code. A standby that receives no launch exits 1, never 0:
/// the host may have claimed it, and a fragment that ran nothing is no success.
/// </summary>
internal static class FragmentStandby
{
    private static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(15);

    internal static async Task<int> ServeAsync(string pipeName, bool edgesOnly, CancellationToken ct)
    {
        string? line;
        try
        {
            await using var pipe = new NamedPipeClientStream(".", pipeName, PipeDirection.InOut, PipeOptions.Asynchronous);
            using (var connectCts = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                connectCts.CancelAfter(ConnectTimeout);
                await pipe.ConnectAsync(connectCts.Token);
            }

            await WarmAsync(edgesOnly, ct);

            await using var writer = new StreamWriter(pipe, new UTF8Encoding(false), leaveOpen: true) { NewLine = "\n" };
            using var reader = new StreamReader(pipe, new UTF8Encoding(false), leaveOpen: true);
            await writer.WriteLineAsync(Line(new FragmentStandbyReady(FragmentStandbyProtocol.Version)));
            await writer.FlushAsync(ct);

            line = await reader.ReadLineAsync(ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return 130;
        }
        catch (Exception ex) when (ex is IOException or TimeoutException or OperationCanceledException)
        {
            // The control pipe could not be reached in time, or closed before a launch arrived.
            return 1;
        }

        if (string.IsNullOrWhiteSpace(line))
            return 1;

        FragmentStandbyLaunch? launch;
        try
        {
            launch = JsonSerializer.Deserialize<FragmentStandbyLaunch>(line, Json);
        }
        catch (JsonException)
        {
            await Console.Error.WriteLineAsync("[ERROR] fragment-standby: invalid launch message.");
            return 2;
        }

        if (launch is null || launch.Args.Count == 0)
        {
            await Console.Error.WriteLineAsync("[ERROR] fragment-standby: launch message carried no arguments.");
            return 2;
        }

        var first = launch.Args[0];
        if (first.Equals(FragmentStandbyProtocol.Command, StringComparison.OrdinalIgnoreCase)
            || first.Equals(ReadWorkerProtocol.Command, StringComparison.OrdinalIgnoreCase))
        {
            await Console.Error.WriteLineAsync($"[ERROR] fragment-standby: '{first}' cannot run inside a standby.");
            return 2;
        }

        var effectiveArgs = new List<string>(launch.Args);
        if (edgesOnly && !effectiveArgs.Contains("--edges-only", StringComparer.Ordinal))
            effectiveArgs.Add("--edges-only");

        if (launch.RunDirectory is { Length: > 0 } runDir)
        {
            try
            {
                Directory.CreateDirectory(runDir);
                if (edgesOnly)
                    Directory.SetCurrentDirectory(runDir);
            }
            catch (Exception ex)
            {
                await Console.Error.WriteLineAsync($"[ERROR] fragment-standby: {ex.Message}");
                return 1;
            }
        }

        using var tempDir = RunTempDirectory.Arm(launch.RunDirectory);
        return await Program.RunAsync([.. effectiveArgs], launch.CursorOverride, launch.Parameters);
    }

    private static async Task WarmAsync(bool edgesOnly, CancellationToken ct)
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services, includeMcpServer: false);
        using (var sp = services.BuildServiceProvider())
        {
            _ = sp.GetRequiredService<DtPipe.Cli.Pipeline.FlagRegistry>();
        }

        if (edgesOnly)
        {
            await using var conn = new DuckDBConnection("DataSource=:memory:");
            await conn.OpenAsync(ct);
        }
    }
}
