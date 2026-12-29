using System.ComponentModel;
using System.Diagnostics;
using System.Runtime.InteropServices;

namespace DtPipe.PipelineNode;

/// <summary>
/// How a node starts dtpipe. A path ending in <c>.dll</c> is the entry point of the <c>dtpipe</c> tool package, which has
/// no executable of its own: it runs through the dotnet host, with the dll as the first argument. Any other path is
/// an executable and starts as itself.
/// </summary>
public static class DtPipeProgram
{
    /// <summary>True when <paramref name="dtpipe"/> is a managed entry point rather than an executable.</summary>
    public static bool IsManagedEntryPoint(string dtpipe) => dtpipe.EndsWith(".dll", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Sets the program of <paramref name="start"/> and, for a managed entry point, its first argument. Call it before
    /// adding any other argument.
    /// </summary>
    public static void Apply(ProcessStartInfo start, string dtpipe)
    {
        if (!IsManagedEntryPoint(dtpipe))
        {
            start.FileName = dtpipe;
            return;
        }
        start.FileName = FindHost(RuntimeEnvironment.GetRuntimeDirectory(), Environment.GetEnvironmentVariable("DOTNET_ROOT"));
        start.ArgumentList.Add(dtpipe);
    }

    /// <summary>
    /// Starts <paramref name="process"/>. The runtime reports a program that is missing and a working directory that is
    /// missing with one message that blames the directory, so a start that fails that way is rethrown naming which of the
    /// two it was.
    /// </summary>
    public static void Start(Process process)
    {
        try
        {
            process.Start();
        }
        catch (Win32Exception e) when (e.NativeErrorCode is FileNotFound or PathNotFound or InvalidDirectory)
        {
            throw new InvalidOperationException(NotStarted(process.StartInfo), e);
        }
    }

    private const int FileNotFound = 2;
    private const int PathNotFound = 3;
    private const int InvalidDirectory = 267;

    /// <summary>Environment variable pinning single-file native bundle extraction outside per-run temp directories.</summary>
    public const string BundleExtractDir = "DOTNET_BUNDLE_EXTRACT_BASE_DIR";

    /// <summary>
    /// Short, random pipe name. On Unix the pipe is a socket under the host's temp directory, keeping
    /// the path well under the 104-character <c>sun_path</c> limit and independent of a child's temp directory.
    /// </summary>
    public static string NewPipeName(string prefix = "")
    {
        var name = prefix + Guid.NewGuid().ToString("N")[..10];
        return OperatingSystem.IsWindows() ? name : Path.Combine(Path.GetTempPath(), "dtpipe-" + name);
    }

    /// <summary>
    /// Makes <paramref name="directory"/> the child's temporary directory, under every name a platform reads it by. A fragment's
    /// child, cold or pre-warmed, gets one of its own, which goes with its run. The child starts without the runtime's debugger
    /// unless the host asks for it: its pipes live in that directory, and under a path so long that the runtime cuts their names
    /// they are one pipe, on which a child can wait forever before its first line.
    /// </summary>
    public static void SetTemporaryDirectory(IDictionary<string, string?> environment, string directory)
    {
        foreach (var name in TemporaryDirectoryVariables)
            environment[name] = directory;
        environment.TryAdd(DebuggerSwitch, "0");
    }

    private const string DebuggerSwitch = "DOTNET_EnableDiagnostics_Debugger";

    private static readonly string[] TemporaryDirectoryVariables = ["TMPDIR", "TEMP", "TMP"];

    /// <summary>
    /// Pins <see cref="BundleExtractDir"/> to the host's temp directory when a single-file binary would otherwise
    /// extract native libraries under each run's temporary directory (Windows, or Unix without <c>HOME</c>).
    /// </summary>
    public static void PinBundleExtractDir(IDictionary<string, string?> environment)
    {
        var existing = environment.TryGetValue(BundleExtractDir, out var value) ? value : null;
        var home = environment.TryGetValue("HOME", out var homeValue) ? homeValue : null;
        if (string.IsNullOrEmpty(existing) && (OperatingSystem.IsWindows() || string.IsNullOrEmpty(home)))
            environment[BundleExtractDir] = Path.Combine(Path.GetTempPath(), ".net");
    }

    /// <summary>
    /// Builds the <see cref="ProcessStartInfo"/> shared by cold-started fragments and pre-warmed standbys.
    /// Leaves <see cref="ProcessStartInfo.WorkingDirectory"/> unset when <paramref name="workingDirectory"/> is null or blank
    /// so a data node's child inherits the host's working directory.
    /// </summary>
    public static ProcessStartInfo CreateFragmentStartInfo(
        string dtpipeExecutable,
        bool edgesOnly,
        IReadOnlyDictionary<string, string>? environment,
        string? workingDirectory = null)
    {
        var psi = new ProcessStartInfo
        {
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        Apply(psi, dtpipeExecutable);
        if (edgesOnly) EdgesOnlyEnvironment.Restrict(psi.Environment);
        if (environment is not null)
        {
            foreach (var (name, value) in environment)
                psi.Environment[name] = value;
        }
        PinBundleExtractDir(psi.Environment);
        if (!string.IsNullOrWhiteSpace(workingDirectory))
            psi.WorkingDirectory = workingDirectory;
        return psi;
    }

    internal static string NotStarted(ProcessStartInfo start)
    {
        if (!string.IsNullOrEmpty(start.WorkingDirectory) && !Directory.Exists(start.WorkingDirectory))
            return $"dtpipe did not start: its working directory '{start.WorkingDirectory}' does not exist.";
        return $"dtpipe did not start: the program '{start.FileName}' was not found. Name it in DtPipeNodeOptions.DtPipe "
            + "(DtPipeNode__DtPipe), publish the dtpipe tool package beside the host (a dtpipe/ folder), or put dtpipe on the PATH.";
    }

    /// <summary>
    /// The dotnet host of the runtime this process runs on: the one at the root of its shared framework, since the
    /// process may be its own apphost and then names no host. Else <paramref name="dotnetRoot"/>, else <c>dotnet</c>
    /// on the PATH.
    /// </summary>
    internal static string FindHost(string runtimeDirectory, string? dotnetRoot)
    {
        var name = OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet";
        // <root>/shared/Microsoft.NETCore.App/<version>/
        var framework = new DirectoryInfo(runtimeDirectory.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar));
        if (framework.Parent?.Parent?.Parent is { } root && File.Exists(Path.Combine(root.FullName, name)))
            return Path.Combine(root.FullName, name);
        if (!string.IsNullOrEmpty(dotnetRoot) && File.Exists(Path.Combine(dotnetRoot, name)))
            return Path.Combine(dotnetRoot, name);
        return name;
    }
}
