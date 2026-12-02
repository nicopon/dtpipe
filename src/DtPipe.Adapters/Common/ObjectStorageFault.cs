using System;
using System.Threading;

namespace DtPipe.Adapters.Common;

/// <summary>
/// The faults of an object store as a person reads them: the target and the redacted cause. The SDK
/// exception is never attached: the console prints a fault's whole chain, and its text can carry a
/// credential.
/// </summary>
internal static class ObjectStorageFault
{
    public static InvalidOperationException Read(string displayTarget, Func<string?, string> redact, Exception cause)
        => new($"Failed to read '{displayTarget}': {redact(cause.Message)}");

    public static InvalidOperationException Write(string displayTarget, Func<string?, string> redact, Exception cause)
        => new($"Failed to write '{displayTarget}': {redact(cause.Message)}");

    public static InvalidOperationException List(string displayTarget, Func<string?, string> redact, Exception cause)
        => new($"Failed to list '{displayTarget}': {redact(cause.Message)}");

    /// <summary>
    /// Whether <paramref name="cause"/> is the cancellation <paramref name="ct"/> asked for. An SDK reports
    /// its own timeout as a cancellation too, which is a fault and never exit code 130.
    /// </summary>
    public static bool IsCancellation(Exception cause, CancellationToken ct)
        => cause is OperationCanceledException && ct.IsCancellationRequested;
}
