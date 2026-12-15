using System.Data.Common;
using DtPipe.Core.Abstractions;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.Common;

/// <summary>
/// Runs a reader's <see cref="SourceStatement"/> at open: its bounded form first and, when the source refuses
/// that statement, the query as written. Both run on the connection the reader already opened, after
/// whatever it ran before the statement (a session setting, <c>--duck-init</c>), so a refusal never costs a
/// second login or a second run of that prelude.
/// </summary>
internal static class BoundedStatement
{
    /// <summary>
    /// A fault the source raised against the statement itself: a <see cref="DbException"/> that is neither
    /// transient nor a timeout, which the query as written would meet as well.
    /// </summary>
    public static bool IsRefusal(Exception fault)
        => fault is DbException { IsTransient: false } && fault.InnerException is not TimeoutException;

    /// <summary>
    /// Runs <paramref name="run"/> over the bounded text, then over the query when <paramref name="isRefusal"/>
    /// names the fault, and returns its result with the text the source accepted.
    /// <paramref name="afterRefusal"/> restores what a refused statement may have ended (a transaction);
    /// <paramref name="logger"/>, when the reader has one, records the refusal, which costs the bound.
    /// </summary>
    public static async Task<(T Result, string Text)> RunAsync<T>(
        SourceStatement statement,
        Func<string, Task<T>> run,
        Func<Exception, bool> isRefusal,
        CancellationToken ct,
        Func<Task>? afterRefusal = null,
        ILogger? logger = null)
    {
        if (statement.Bounded is { } bounded)
        {
            try
            {
                return (await run(bounded), bounded);
            }
            catch (Exception fault) when (!ct.IsCancellationRequested && isRefusal(fault))
            {
                logger?.LogDebug(fault, "[Pushdown] The source refused the bounded statement; reading the query as written.");
                if (afterRefusal is not null) await afterRefusal();
            }
        }

        return (await run(statement.Query), statement.Query);
    }
}
