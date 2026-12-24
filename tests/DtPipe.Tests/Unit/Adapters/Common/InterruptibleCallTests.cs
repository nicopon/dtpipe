using AwesomeAssertions;
using DtPipe.Adapters.Shared.Infrastructure;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Common;

/// <summary>The rule every engine's interruption follows, played with a call that ends as the test decides.</summary>
public class InterruptibleCallTests
{
    // An engine forgets an interruption that comes before its statement runs.
    [Fact]
    public async Task The_Interruption_Is_Sent_Again_Until_The_Call_Returns_And_Never_After()
    {
        using var cts = new CancellationTokenSource();
        var interrupted = new SemaphoreSlim(0);
        var sent = 0;

        var call = InterruptibleCall.RunAsync(() => { Interlocked.Increment(ref sent); interrupted.Release(); }, async () =>
        {
            for (var heard = 0; heard < 3; heard++) await interrupted.WaitAsync();
            throw new InvalidOperationException("the engine's own word for it");
        }, cts.Token);
        await cts.CancelAsync();

        var ended = async () => await call.WaitAsync(TimeSpan.FromSeconds(20));
        (await ended.Should().ThrowAsync<OperationCanceledException>()).WithInnerException<InvalidOperationException>();
        var atReturn = Volatile.Read(ref sent);
        await Task.Delay(300, TestContext.Current.CancellationToken);
        Volatile.Read(ref sent).Should().Be(atReturn, "the next statement of the connection may be a rollback");
    }

    [Fact]
    public void A_Fault_Without_A_Cancellation_Is_That_Fault()
    {
        using var cts = new CancellationTokenSource();
        var call = () => InterruptibleCall.Run<int>(() => { }, () => throw new InvalidOperationException("refused"), cts.Token);
        call.Should().Throw<InvalidOperationException>().WithMessage("refused");
    }
}
