using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Pipelines;
using DtPipe.Sessions;
using AwesomeAssertions;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Sessions;

/// <summary>
/// The purge, the stamp and the notice are the run's, done once per session by the first branch that materialises:
/// every branch of a DAG reaches the store at once.
/// </summary>
[Collection(SessionStateCollection.Name)]
public class SessionHousekeepingTests : IDisposable
{
    private readonly string _tmp;
    private readonly string? _savedState;
    private readonly SilentObserver _observer = new();

    public SessionHousekeepingTests()
    {
        _tmp = Path.Combine(Path.GetTempPath(), $"dtpipe_housekeeping_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tmp);
        _savedState = Environment.GetEnvironmentVariable(UserStatePaths.RootEnvironmentVariable);
        Environment.SetEnvironmentVariable(UserStatePaths.RootEnvironmentVariable, Path.Combine(_tmp, "state"));
    }

    public void Dispose()
    {
        Environment.SetEnvironmentVariable(UserStatePaths.RootEnvironmentVariable, _savedState);
        if (Directory.Exists(_tmp)) Directory.Delete(_tmp, recursive: true);
    }

    private SessionStore Session(string name) => new(new SessionIdentity(name, Path.Combine(_tmp, ".dtpipe"), SessionOrigin.Explicit));

    [Fact]
    public void In_A_Run_A_Session_Is_Touched_Once()
    {
        using (SessionHousekeeping.Arm())
        {
            Parallel.For(0, 16, _ => SessionHousekeeping.Touch(Session("s"), _observer, silenced: false));
            File.Delete(Session("s").MetadataPath);

            SessionHousekeeping.Touch(Session("s"), _observer, silenced: false);

            File.Exists(Session("s").MetadataPath).Should().BeFalse("the run's first branch did it, and the others do not again");
        }
        _observer.Notices.Should().Be(1);
    }

    [Fact]
    public void Each_Session_Of_A_Run_Is_Touched()
    {
        using (SessionHousekeeping.Arm())
        {
            SessionHousekeeping.Touch(Session("a"), _observer, silenced: false);
            SessionHousekeeping.Touch(Session("b"), _observer, silenced: false);
        }

        File.Exists(Session("a").MetadataPath).Should().BeTrue();
        File.Exists(Session("b").MetadataPath).Should().BeTrue();
    }

    [Fact]
    public void Outside_A_Run_Each_Call_Touches_And_A_New_Run_Touches_Again()
    {
        SessionHousekeeping.Touch(Session("s"), _observer, silenced: false);
        File.Delete(Session("s").MetadataPath);
        SessionHousekeeping.Touch(Session("s"), _observer, silenced: false);
        File.Exists(Session("s").MetadataPath).Should().BeTrue();

        using (SessionHousekeeping.Arm()) SessionHousekeeping.Touch(Session("s"), _observer, silenced: false);
        File.Delete(Session("s").MetadataPath);
        using (SessionHousekeeping.Arm()) SessionHousekeeping.Touch(Session("s"), _observer, silenced: false);

        File.Exists(Session("s").MetadataPath).Should().BeTrue("a scope is one run's");
    }

    private sealed class SilentObserver : IExportObserver
    {
        private int _notices;
        public int Notices => _notices;
        public void LogMessage(string message, MessageTone tone) { if (tone == MessageTone.Notice) Interlocked.Increment(ref _notices); }
        public void ShowIntro(string provider, string output) { }
        public void ShowConnectionStatus(bool connected, int? columnCount) { }
        public void ShowPipeline(IEnumerable<string> transformerNames) { }
        public void ShowTarget(string provider, string output) { }
        public void LogWarning(string message) { }
        public void LogError(Exception ex) { }
        public void OnHookExecuting(string hookName, string command) { }
        public IExportProgress CreateProgressReporter(bool isInteractive, IReadOnlyList<(string Name, bool IsColumnar)> transformerModes, bool suppressLiveTui = false, string? branchName = null, bool suppressCompletionOutput = false) => null!;
        public Task RenderSampleReportAsync(object report, PipelineExecutionPlan? executionPlan, bool isInteractive, CancellationToken ct = default) => Task.CompletedTask;
        public void ShowColumnTypeInferenceSuggestion(IReadOnlyDictionary<string, string> suggestions, int sampleCount, bool applied = false) { }
    }
}
