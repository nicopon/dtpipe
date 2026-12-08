using DtPipe.Core.Abstractions;

namespace DtPipe.Sessions;

/// <summary>
/// The informed opt-in: the first time a session materialises anything, say where the data is
/// going, how long it stays, that it is encrypted, and how to remove it.
///
/// <b>Once per session, not once per run.</b> A warning repeated every run is a warning nobody
/// reads, and one that has stopped being read is worse than none — it converts a real notice
/// into noise while leaving the impression the user was told.
/// </summary>
public static class OptInNotice
{
    /// <summary>
    /// Stamps the session as used and, the first time, shows the notice: one update of its metadata, so two branches
    /// of a run never both show it. A silenced call stamps alone and leaves the showing for a run that can be seen.
    /// A stamp that cannot be written is said as a warning, and the run goes on.
    /// </summary>
    public static void ShowOnce(SessionStore session, IExportObserver observer, bool silenced)
    {
        var show = false;
        var (meta, written) = session.Update(m =>
        {
            m.LastUsedAt = DateTime.UtcNow.ToString("O");
            if (!silenced && !m.NoticeShown) show = m.NoticeShown = true;
            return true;
        });

        if (!written && !silenced)
            observer.LogWarning(
                $"dtpipe could not record this session's use in {session.MetadataPath}; the run goes on, and the purge " +
                "reads the session's last recorded use.");
        if (!show) return;

        observer.LogMessage("dtpipe is materialising pipeline data on disk.", MessageTone.Notice);
        observer.LogMessage(
            $"   session   : {session.Identity.Name} ({session.Identity.Origin}){Environment.NewLine}" +
            $"   location  : {session.SessionPath}{Environment.NewLine}" +
            $"   encryption: AES-GCM; the key is held apart, in {UserStatePaths.KeysDirectory()}{Environment.NewLine}" +
            $"   retention : {meta.TtlDays} days, then purged automatically{Environment.NewLine}" +
            $"   remove now: dtpipe session purge {session.Identity.Name}", MessageTone.Detail);
    }
}
