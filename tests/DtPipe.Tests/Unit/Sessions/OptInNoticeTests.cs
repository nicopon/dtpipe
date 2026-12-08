using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Pipelines;
using DtPipe.Sessions;
using AwesomeAssertions;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Sessions;

/// <summary>
/// The notice is the informed half of "informed opt-in". Once per session, because a warning
/// repeated every run stops being read — and one that has stopped being read is worse than
/// none: it becomes noise while leaving the impression the user was told.
/// </summary>
[Collection(SessionStateCollection.Name)]
public class OptInNoticeTests : IDisposable
{
    private readonly string _tmp;
    private readonly string? _savedState;
    private readonly SessionStore _session;
    private readonly RecordingObserver _observer = new();

    public OptInNoticeTests()
    {
        _tmp = Path.Combine(Path.GetTempPath(), $"dtpipe_notice_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tmp);
        _savedState = Environment.GetEnvironmentVariable(UserStatePaths.RootEnvironmentVariable);
        Environment.SetEnvironmentVariable(UserStatePaths.RootEnvironmentVariable, Path.Combine(_tmp, "state"));
        _session = new SessionStore(new SessionIdentity("notice", Path.Combine(_tmp, ".dtpipe"), SessionOrigin.Explicit));
    }

    public void Dispose()
    {
        Environment.SetEnvironmentVariable(UserStatePaths.RootEnvironmentVariable, _savedState);
        if (Directory.Exists(_tmp)) Directory.Delete(_tmp, recursive: true);
    }

    [Fact]
    public void The_Notice_Names_Path_Retention_Encryption_And_How_To_Purge()
    {
        OptInNotice.ShowOnce(_session, _observer, silenced: false);

        var text = string.Join("\n", _observer.Messages.Select(m => m.Text));
        text.Should().Contain(_session.SessionPath, "the user must be able to go and look");
        text.Should().Contain("AES-GCM").And.Contain(UserStatePaths.KeysDirectory());
        text.Should().Contain("days");
        text.Should().Contain("dtpipe session purge", "a notice without a remedy is just an alarm");
    }

    [Fact]
    public void The_Notice_Is_Shown_Once_Per_Session()
    {
        OptInNotice.ShowOnce(_session, _observer, silenced: false);
        OptInNotice.ShowOnce(_session, _observer, silenced: false);
        OptInNotice.ShowOnce(_session, _observer, silenced: false);

        _observer.Notices.Should().Be(1);
    }

    [Fact]
    public void A_Silenced_Run_Shows_Nothing_And_Records_Nothing()
    {
        OptInNotice.ShowOnce(_session, _observer, silenced: true);

        _observer.Messages.Should().BeEmpty();
        OptInNotice.ShowOnce(_session, _observer, silenced: false);
        _observer.Notices.Should().Be(1, "being silenced must not consume the one showing");
    }

    [Fact]
    public void Branches_Reaching_One_Session_At_Once_Show_The_Notice_Once()
    {
        Parallel.For(0, 32, new ParallelOptions { MaxDegreeOfParallelism = 16 },
            _ => OptInNotice.ShowOnce(_session, _observer, silenced: false));

        _observer.Notices.Should().Be(1, "the branches of a run reach the store together, and one of them shows it");
        _observer.Warnings.Should().BeEmpty();
        _session.ReadMetadata()!.NoticeShown.Should().BeTrue();
    }

    [Fact]
    public void A_Stamp_That_Cannot_Be_Written_Is_A_Warning_And_The_Run_Goes_On()
    {
        Directory.CreateDirectory(_session.MetadataPath);

        var act = () => OptInNotice.ShowOnce(_session, _observer, silenced: false);

        act.Should().NotThrow("the metadata is bookkeeping, never a reason to fail the branch that materialises");
        _observer.Warnings.Should().ContainSingle().Which.Should().Contain(_session.MetadataPath);
        _observer.Notices.Should().Be(1);
    }

    private sealed class RecordingObserver : IExportObserver
    {
        private readonly object _gate = new();
        public List<(string Text, MessageTone Tone)> Messages { get; } = new();
        public List<string> Warnings { get; } = new();
        public int Notices { get { lock (_gate) return Messages.Count(m => m.Tone == MessageTone.Notice); } }
        public void LogMessage(string message, MessageTone tone) { lock (_gate) Messages.Add((message, tone)); }
        public void ShowIntro(string provider, string output) { }
        public void ShowConnectionStatus(bool connected, int? columnCount) { }
        public void ShowPipeline(IEnumerable<string> transformerNames) { }
        public void ShowTarget(string provider, string output) { }
        public void LogWarning(string message) { lock (_gate) Warnings.Add(message); }
        public void LogError(Exception ex) { }
        public void OnHookExecuting(string hookName, string command) { }
        public IExportProgress CreateProgressReporter(bool isInteractive, IReadOnlyList<(string Name, bool IsColumnar)> transformerModes, bool suppressLiveTui = false, string? branchName = null, bool suppressCompletionOutput = false) => null!;
        public Task RenderSampleReportAsync(object report, PipelineExecutionPlan? executionPlan, bool isInteractive, CancellationToken ct = default) => Task.CompletedTask;
        public void ShowColumnTypeInferenceSuggestion(IReadOnlyDictionary<string, string> suggestions, int sampleCount, bool applied = false) { }
    }
}
