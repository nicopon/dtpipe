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
/// runs at most one launch specification, and exits with its exit code.
/// </summary>
internal static class FragmentStandby
{
    private static readonly TimeSpan ConnectTimeout = TimeSpan.FromSeconds(15);

    internal static async Task<int> ServeAsync(string pipeName, bool edgesOnly, CancellationToken ct)
    {
        try
        {
            string? line;
            await using (var pipe = new NamedPipeClientStream(".", pipeName, PipeDirection.InOut, PipeOptions.Asynchronous))
            {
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

            if (string.IsNullOrWhiteSpace(line))
                return 0;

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

            var effectiveArgs = new List<string>(launch.Args);
            if (edgesOnly && !effectiveArgs.Contains("--edges-only", StringComparer.Ordinal))
                effectiveArgs.Add("--edges-only");

            if (launch.RunDirectory is { Length: > 0 } runDir)
            {
                Directory.CreateDirectory(runDir);
                if (edgesOnly)
                    Directory.SetCurrentDirectory(runDir);
            }

            using var tempDir = RunTempDirectory.Arm(launch.RunDirectory);
            using var cursor = launch.CursorOverride is { Length: > 0 } cv ? DtPipe.Cli.Incremental.CursorOverride.Arm(cv) : null;
            using var parameters = launch.Parameters is { Count: > 0 } pv ? DtPipe.Cli.Expressions.ParameterOverride.Arm(pv) : null;

            return await Program.Main([.. effectiveArgs]);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return 0;
        }
        catch (Exception ex) when (ex is IOException or TimeoutException)
        {
            // Host closed or removed the control pipe before claiming this standby.
            return 0;
        }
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
