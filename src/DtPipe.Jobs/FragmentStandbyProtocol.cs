using System.Text.Json;

namespace DtPipe.Jobs;

/// <summary>
/// Line protocol for a single-use pre-warmed <c>dtpipe</c> fragment standby process.
/// Control messages travel over a dedicated named pipe so stdin and stdout remain reserved
/// for primary <c>arrow:-</c> edges. The standby announces readiness, receives one launch
/// specification, executes that fragment once, and exits with the fragment's exit code.
/// </summary>
public static class FragmentStandbyProtocol
{
    /// <summary>First CLI argument starting a standby process. Hidden from help and completion.</summary>
    public const string Command = "fragment-standby";

    /// <summary>Protocol version announced by the standby and verified by the node.</summary>
    public const int Version = 1;

    public static JsonSerializerOptions Json { get; } = new(JsonSerializerDefaults.Web);

    public static string Line<T>(T message) => JsonSerializer.Serialize(message, Json);

    /// <summary>Announcement written by the standby once warm and ready to claim one fragment.</summary>
    public sealed record FragmentStandbyReady(int Protocol);

    /// <summary>Single launch specification handed to a standby over its control pipe.</summary>
    public sealed record FragmentStandbyLaunch(
        IReadOnlyList<string> Args,
        string? RunDirectory,
        string? CursorOverride,
        IReadOnlyDictionary<string, string>? Parameters);
}
