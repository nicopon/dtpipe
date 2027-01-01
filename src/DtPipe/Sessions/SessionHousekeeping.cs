using System.Collections.Concurrent;
using DtPipe.Core.Abstractions;
using DtPipe.Engine;

namespace DtPipe.Sessions;

/// <summary>
/// What a run owes the session store when one of its branches materialises: the purge of expired sessions, the stamp of
/// the session as used and the opt-in notice. Done once per run and per session, by the first branch that asks, while the
/// others wait for it: every branch of a DAG reaches the store at once, and each doing it again read and wrote one file
/// from several threads. <see cref="Arm"/> opens the run's scope for its call chain (<c>JobExecutor</c>, which every run
/// passes); a caller outside one does the work at each call.
/// </summary>
public static class SessionHousekeeping
{
    /// <summary>The housekeeping the run's branches have asked for so far, by the path of the session's metadata.</summary>
    private static readonly RunScoped<ConcurrentDictionary<string, Lazy<bool>>> Done = new();

    /// <summary>Opens the scope of one run for the calls that flow from here; disposing it closes the scope.</summary>
    public static IDisposable Arm() => Done.Arm(new(StringComparer.Ordinal));

    /// <summary>
    /// Purges, stamps and shows the notice for <paramref name="session"/>, once in the run's scope. A failure to create
    /// the store reaches every branch that asks, as it would have reached each on its own.
    /// </summary>
    public static void Touch(SessionStore session, IExportObserver observer, bool silenced)
    {
        if (Done.Value is not { } done)
        {
            Run(session, observer, silenced);
            return;
        }
        _ = done.GetOrAdd(Path.GetFullPath(session.MetadataPath),
            _ => new Lazy<bool>(() => { Run(session, observer, silenced); return true; })).Value;
    }

    private static void Run(SessionStore session, IExportObserver observer, bool silenced)
    {
        // The TTL purge runs here and nowhere else: the store is being touched, so this is the first moment
        // housekeeping is owed. An ordinary run never reaches it.
        SessionPurge.PurgeExpired(session.RootPath);
        OptInNotice.ShowOnce(session, observer, silenced);
    }
}
