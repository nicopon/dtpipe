using System.Globalization;
using System.Text.RegularExpressions;

namespace DtPipe.Adapters.Delta;

internal enum DeltaLogFileKind
{
    Commit,

    /// <summary><c>n.checkpoint.parquet</c>: one file.</summary>
    ClassicCheckpoint,

    /// <summary><c>n.checkpoint.o.p.parquet</c>: part <c>o</c> of <c>p</c>, usable only with every part present.</summary>
    CheckpointPart,

    /// <summary><c>n.checkpoint.uuid.json|parquet</c>: a V2 checkpoint, which only a <c>v2Checkpoint</c> table has, and the sidecars it names.</summary>
    UuidCheckpoint,
}

/// <summary>
/// A file of <c>_delta_log/</c> a replay reads. Every other name there is not one: version checksums (<c>.crc</c>),
/// log compactions (<c>.compacted.json</c>), <c>_last_checkpoint</c> and the subdirectories (<c>_sidecars/</c>,
/// <c>_staged_commits/</c>), which a replay that took them for commits would apply twice or out of order.
/// </summary>
internal sealed partial record DeltaLogFile(string Key, long Version, DeltaLogFileKind Kind, int Part = 0, int Parts = 0)
{
    public const string Directory = "_delta_log/";

    public const string LastCheckpointKey = Directory + "_last_checkpoint";

    /// <summary>Where the sidecar files of a V2 checkpoint live.</summary>
    public const string SidecarDirectory = Directory + "_sidecars/";

    /// <summary>A version on the twenty digits of its file name: a version is a long, never an int.</summary>
    public static string VersionPrefix(long version) => Directory + version.ToString("D20", CultureInfo.InvariantCulture);

    public static string CommitKey(long version) => VersionPrefix(version) + ".json";

    /// <summary>The file a key names, or null when the key is no commit or checkpoint of the log.</summary>
    public static DeltaLogFile? Parse(string key)
    {
        if (!key.StartsWith(Directory, StringComparison.Ordinal)) return null;

        var match = Name().Match(key, Directory.Length);
        if (!match.Success || match.Index != Directory.Length) return null;

        // Twenty digits can exceed a long; no writer gets there, and such a name is no version.
        if (!long.TryParse(match.Groups["version"].ValueSpan, NumberStyles.None, CultureInfo.InvariantCulture, out var version))
            return null;

        if (match.Groups["commit"].Success) return new DeltaLogFile(key, version, DeltaLogFileKind.Commit);
        if (match.Groups["uuid"].Success) return new DeltaLogFile(key, version, DeltaLogFileKind.UuidCheckpoint);
        if (!match.Groups["part"].Success) return new DeltaLogFile(key, version, DeltaLogFileKind.ClassicCheckpoint);

        var part = int.Parse(match.Groups["part"].ValueSpan, NumberStyles.None, CultureInfo.InvariantCulture);
        var parts = int.Parse(match.Groups["parts"].ValueSpan, NumberStyles.None, CultureInfo.InvariantCulture);
        return part >= 1 && part <= parts
            ? new DeltaLogFile(key, version, DeltaLogFileKind.CheckpointPart, part, parts)
            : null;
    }

    [GeneratedRegex(
        @"\G(?<version>[0-9]{20})(?:(?<commit>\.json)|\.checkpoint(?:\.(?<part>[0-9]{10})\.(?<parts>[0-9]{10})\.parquet|\.(?<uuid>[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\.(?:json|parquet)|\.parquet))\z",
        RegexOptions.CultureInvariant)]
    private static partial Regex Name();
}
