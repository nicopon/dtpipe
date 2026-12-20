using System.IO.Pipes;
using DtPipe.Adapters.Arrow;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters;

public sealed class ArrowStreamCancellationTests
{
    [Fact]
    public async Task OpenAsync_Cancels_Promptly_When_Pipe_Sends_No_Schema()
    {
        var name = "dtpipe-arrow-ct-" + Guid.NewGuid().ToString("N")[..10];
        var pipeName = OperatingSystem.IsWindows() ? name : Path.Combine(Path.GetTempPath(), name);

        await using var server = new NamedPipeServerStream(pipeName, PipeDirection.Out, 1, PipeTransmissionMode.Byte, PipeOptions.Asynchronous);
        await using var reader = new ArrowAdapterStreamReader($"pipe://{pipeName}", new ArrowReaderOptions());

        using var cts = new CancellationTokenSource();
        var openTask = reader.OpenAsync(cts.Token);
        await server.WaitForConnectionAsync(TestContext.Current.CancellationToken);

        cts.CancelAfter(100);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => openTask.WaitAsync(TimeSpan.FromSeconds(5)));
    }
}
