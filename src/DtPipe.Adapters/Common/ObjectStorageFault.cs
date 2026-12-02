using System;

namespace DtPipe.Adapters.Common;

/// <summary>
/// The faults of an object store as a person reads them: the target and the redacted cause. The SDK
/// exception is never attached: the console prints a fault's whole chain, and its text can carry a
/// credential. Whether a failure is the run's cancellation is the run's token to say, never the exception's
/// type: an SDK reports its own timeout as a cancellation, which is a fault and never exit code 130.
/// </summary>
internal static class ObjectStorageFault
{
    public static InvalidOperationException Read(string displayTarget, Func<string?, string> redact, Exception cause)
        => new($"Failed to read '{displayTarget}': {redact(cause.Message)}");

    public static InvalidOperationException Write(string displayTarget, Func<string?, string> redact, Exception cause)
        => new($"Failed to write '{displayTarget}': {redact(cause.Message)}");

    public static InvalidOperationException List(string displayTarget, Func<string?, string> redact, Exception cause)
        => new($"Failed to list '{displayTarget}': {redact(cause.Message)}");
}
