using System.Text.RegularExpressions;

namespace DtPipe.Tests.Helpers;

/// <summary>A command line run in the process; a test that uses it is in the <c>console-serial</c> collection.</summary>
internal static class PipeRun
{
    public static async Task<(int Code, string Output)> RunAsync(params string[] args)
    {
        var (code, output) = await ConsoleSerialLock.CaptureAsync(() => Program.Main(args));
        return (code, Regex.Replace(output, @"\s+", " "));
    }
}
