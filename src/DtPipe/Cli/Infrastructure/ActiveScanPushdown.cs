using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;

namespace DtPipe.Cli.Infrastructure;

/// <summary>
/// Carries the engine's active <see cref="ScanPushdown"/> into <see cref="CliStreamReaderFactory"/>
/// for the duration of reader construction and records whether the dialect rewrote the query.
/// </summary>
internal sealed class ActiveScanPushdown : IOptionSet
{
    public static string Prefix => "active-pushdown";
    public static string DisplayName => "Active Scan Pushdown";

    public ScanPushdown Pushdown { get; init; } = new();
    public bool Applied { get; set; }
    public bool WasWrappedQuery { get; set; }
}
