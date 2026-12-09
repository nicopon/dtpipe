namespace DeltaLake;

/// <summary>
/// What is done to a table. <see cref="Overwrite"/> removes whole files: the table emptied or replaced. <see cref="Rewrite"/>
/// rewrites files without some of their rows, which changes rows rather than files: a merge by key.
/// </summary>
public enum DeltaAccess
{
    Read,
    Append,
    Overwrite,
    Rewrite,
}

public enum DeltaFeatureDecision
{
    /// <summary>This library does what the feature asks while it is in force.</summary>
    Honored,

    /// <summary>Honored by refusing an <see cref="DeltaAccess.Overwrite"/> and a <see cref="DeltaAccess.Rewrite"/>, which remove data.</summary>
    RefusesOverwrite,

    /// <summary>Honored by refusing a <see cref="DeltaAccess.Rewrite"/>, which would need what this library does not write.</summary>
    RefusesRewrite,

    /// <summary>A table where the feature is in force is refused, naming it.</summary>
    Refused,

    /// <summary>Honored by a read; a table where the feature is in force refuses every other access, naming it.</summary>
    ReadOnly,
}

/// <summary>The parts of a table's state its features are judged on.</summary>
public readonly record struct DeltaTableState(DeltaProtocol Protocol, DeltaMetadata Metadata, DeltaStructType Schema);

/// <summary>A table feature of the protocol.</summary>
/// <param name="Name">The name a protocol action lists it under.</param>
/// <param name="ReaderFeature">True when readers must implement it too; a writer-only feature never refuses a read.</param>
/// <param name="SinceReaderVersion">The legacy reader version that implies it, for a table below reader version 3.</param>
/// <param name="SinceWriterVersion">The legacy writer version from which it is implied, for a table below writer version 7.</param>
/// <param name="InForce">
/// Why the feature binds this table, or null when it does not. The protocol asks something of a client only when a
/// feature is active (a property set, a column marked), or as soon as it is supported for a feature that defines no
/// activation. A listed feature that binds nothing refuses nothing: Spark lists <c>appendOnly</c> and
/// <c>invariants</c> on most tables it creates, and a legacy writer version implies every feature up to it.
/// </param>
/// <param name="Reader">What the protocol asks of a reader of the table, the replay included.</param>
/// <param name="Writer">What the protocol asks of a writer that appends or overwrites.</param>
/// <param name="Decision">What this library does with a table where the feature is in force.</param>
/// <param name="ReadObstacle">
/// Why a read of this table is refused though the feature is honored by a read, or null: a mode of it this library does not read.
/// </param>
public sealed record DeltaFeature(
    string Name,
    bool ReaderFeature,
    int? SinceReaderVersion,
    int? SinceWriterVersion,
    Func<DeltaTableState, string?> InForce,
    string Reader,
    string Writer,
    DeltaFeatureDecision Decision,
    Func<DeltaTableState, string?>? ReadObstacle = null);

public sealed record DeltaFeatureRefusal(string Feature, string Reason);

/// <summary>A table refused for a feature, or a protocol version, this library does not honor.</summary>
public sealed class DeltaFeatureRefusedException(IReadOnlyList<string> features, string message) : NotSupportedException(message)
{
    /// <summary>The features the refusal names, in the order of the feature table.</summary>
    public IReadOnlyList<string> Features { get; } = features;
}

/// <summary>
/// The feature table: every table feature and legacy protocol version of the Delta protocol, read from
/// <c>PROTOCOL.md</c> of <c>delta-io/delta</c> at tag <c>v4.4.1</c>, with what each asks and this library's decision.
/// A table is judged before anything is written to it; a feature this table does not name is refused, since nothing
/// says what it asks.
/// </summary>
/// <remarks>
/// Legacy versions imply features rather than list them. Reader version 2 implies <c>columnMapping</c>; writer
/// version 2 implies <c>appendOnly</c> and <c>invariants</c>, 3 adds <c>checkConstraints</c> (and asks a checkpoint
/// writer to honor <c>delta.checkpoint.writeStatsAsJson</c> and <c>writeStatsAsStruct</c>, which concerns no commit),
/// 4 adds <c>changeDataFeed</c> and <c>generatedColumns</c>, 5 <c>columnMapping</c>, 6 <c>identityColumns</c>. A
/// reader version above 3 or a writer version above 7 is refused: the protocol defines neither.
/// </remarks>
public static class DeltaFeatures
{
    public const int MaxReaderVersion = 3;
    public const int MaxWriterVersion = 7;

    public static IReadOnlyList<DeltaFeature> All { get; } =
    [
        new("appendOnly", false, null, 2,
            s => s.Metadata.IsEnabled("delta.appendOnly") ? "delta.appendOnly is true" : null,
            "nothing",
            "remove and change no data: an add or a remove with dataChange true only adds rows",
            DeltaFeatureDecision.RefusesOverwrite),
        new("invariants", false, null, 2,
            s => ColumnCarrying(s, DeltaSchema.InvariantsKey),
            "nothing",
            "evaluate each column invariant, a SQL expression, on every row it adds",
            DeltaFeatureDecision.Refused),
        new("checkConstraints", false, null, 3,
            s => s.Metadata.Configuration.Keys.FirstOrDefault(k => k.StartsWith("delta.constraints.", StringComparison.Ordinal))
                is { } key ? $"the CHECK constraint '{key["delta.constraints.".Length..]}' is declared" : null,
            "nothing",
            "check every row it adds against each CHECK constraint, a SQL expression",
            DeltaFeatureDecision.Refused),
        new("generatedColumns", false, null, 4,
            s => ColumnCarrying(s, DeltaSchema.GenerationExpressionKey),
            "nothing",
            "check that the value of a generated column equals its generation expression, a SQL expression, on every row",
            DeltaFeatureDecision.Refused),
        new("allowColumnDefaults", false, null, null,
            s => ColumnCarrying(s, DeltaSchema.DefaultKey),
            "nothing",
            "give a column a row leaves out the value of its default expression, a SQL expression",
            DeltaFeatureDecision.Refused),
        new("changeDataFeed", false, null, 4,
            s => s.Metadata.IsEnabled("delta.enableChangeDataFeed") ? "delta.enableChangeDataFeed is true" : null,
            "nothing: a cdc action does not change the table's state",
            "write change data files for an operation that updates rows; one that only adds or removes whole files writes none",
            DeltaFeatureDecision.RefusesRewrite),
        new("columnMapping", true, 2, 5,
            s => s.Metadata.Configuration.TryGetValue("delta.columnMapping.mode", out var mode) && mode is "name" or "id"
                ? $"delta.columnMapping.mode is {mode}" : null,
            "read the data files by each column's physical name or field id, and the statistics and partition values by physical name",
            "write data files under physical names and field ids, and assign both to a new column",
            DeltaFeatureDecision.ReadOnly,
            s => s.Metadata.Configuration.TryGetValue("delta.columnMapping.mode", out var mode) && mode == "id"
                ? "delta.columnMapping.mode is id: the data files are read by column name only"
                : s.Schema.Fields.FirstOrDefault(f => f.PhysicalName is null) is { } bare
                    ? $"column '{bare.Name}' has no physical name, which the mode name requires"
                    : null),
        new("identityColumns", false, null, 6,
            s => s.Schema.AllFields().FirstOrDefault(f => f.HasMetadataPrefix(DeltaSchema.IdentityKeyPrefix))
                is { } field ? $"column '{field.Name}' is an identity column" : null,
            "nothing",
            "generate the values of an identity column and record its high-water mark",
            DeltaFeatureDecision.Refused),
        new("deletionVectors", true, null, null,
            _ => "it is supported",
            "key a logical file by its path and deletion vector, and skip the rows its deletion vector marks",
            "write no deletion vector unless delta.enableDeletionVectors is true, and remove a file with the deletion vector of its add",
            DeltaFeatureDecision.Honored),
        new("rowTracking", false, null, null,
            s => s.Metadata.IsEnabled("delta.rowTrackingSuspended") ? null : "it is supported and not suspended",
            "nothing for the table's state",
            "set baseRowId and defaultRowCommitVersion on every add, carry both to a remove, and raise the high-water mark " +
            "of the delta.rowTracking domain",
            DeltaFeatureDecision.Refused),
        new("timestampNtz", true, null, null,
            _ => "it is supported",
            "read a timestamp_ntz column as a wall clock, with no zone",
            "store a timestamp_ntz column with isAdjustedToUTC false",
            DeltaFeatureDecision.Honored),
        new("domainMetadata", false, null, null,
            _ => "it is supported",
            "reconcile domains: the latest action per domain wins, and a removed domain is gone",
            "preserve every domain, and change no system domain (delta.*)",
            DeltaFeatureDecision.Honored),
        new("v2Checkpoint", true, null, null,
            _ => "it is supported",
            "read UUID-named checkpoints, their checkpoint metadata and their sidecar files",
            "write no multi-part checkpoint",
            DeltaFeatureDecision.ReadOnly),
        new("catalogManaged", true, null, null,
            _ => "it is supported",
            "ask the managing catalog which commits are ratified, never the file listing alone",
            "commit through the managing catalog, never by creating a commit file",
            DeltaFeatureDecision.Refused),
        new("icebergCompatV1", false, null, null,
            s => s.Metadata.IsEnabled("delta.enableIcebergCompatV1") ? "delta.enableIcebergCompatV1 is true" : null,
            "nothing",
            "keep column mapping on, put numRecords on every add, write no deletion vector and materialize partition values",
            DeltaFeatureDecision.Refused),
        new("icebergCompatV2", false, null, null,
            s => s.Metadata.IsEnabled("delta.enableIcebergCompatV2") ? "delta.enableIcebergCompatV2 is true" : null,
            "nothing",
            "keep column mapping on, put numRecords on every add, assign ids to nested fields and write timestamps as int64",
            DeltaFeatureDecision.Refused),
        new("clustering", false, null, null,
            _ => "it is supported",
            "nothing",
            "write statistics for every clustering column, text included, and keep the delta.clustering domain",
            DeltaFeatureDecision.Refused),
        new("vacuumProtocolCheck", true, null, null,
            _ => "it is supported",
            "nothing",
            "check the write protocol before a VACUUM; a writer that runs no VACUUM has nothing to do",
            DeltaFeatureDecision.Honored),
        new("inCommitTimestamp", false, null, null,
            s => s.Metadata.IsEnabled("delta.enableInCommitTimestamps") ? "delta.enableInCommitTimestamps is true" : null,
            "nothing for the table's state; a commit's time is its commitInfo.inCommitTimestamp",
            "write commitInfo first in every commit, with an inCommitTimestamp above the previous commit's",
            DeltaFeatureDecision.Refused),
        new("typeWidening", true, null, null,
            _ => "it is supported",
            "widen the values of a file written before a type change to the column's current type, as delta.typeChanges records",
            "keep delta.typeChanges when it updates the schema, and apply only the widenings the protocol lists",
            DeltaFeatureDecision.Refused),
        new("variantType", true, null, null,
            _ => "it is supported",
            "read a variant column, a struct of two binaries",
            "write a variant column unshredded",
            DeltaFeatureDecision.Refused),
        new("variantShredding", true, null, null,
            _ => "it is supported",
            "read a variant column written shredded",
            "shred no variant unless delta.enableVariantShredding is true",
            DeltaFeatureDecision.Refused),
    ];

    private static readonly Dictionary<string, DeltaFeature> ByName = All.ToDictionary(f => f.Name, StringComparer.Ordinal);

    public static DeltaFeature? Find(string name) => ByName.GetValueOrDefault(name);

    /// <summary>What refuses <paramref name="access"/> to a table in this state, empty when nothing does.</summary>
    public static IReadOnlyList<DeltaFeatureRefusal> Refusals(DeltaTableState state, DeltaAccess access)
    {
        var protocol = state.Protocol;
        var refusals = new List<DeltaFeatureRefusal>();

        if (protocol.MinReaderVersion is < 1 or > MaxReaderVersion)
            refusals.Add(new($"minReaderVersion {protocol.MinReaderVersion}", $"reader versions 1 to {MaxReaderVersion} are read"));
        if (access != DeltaAccess.Read && protocol.MinWriterVersion is < 1 or > MaxWriterVersion)
            refusals.Add(new($"minWriterVersion {protocol.MinWriterVersion}", $"writer versions 1 to {MaxWriterVersion} are written"));
        if (refusals.Count > 0) return refusals;

        var supported = Supported(protocol, access);
        foreach (var feature in All)
        {
            if (!supported.Remove(feature.Name) || feature.InForce(state) is not { } why) continue;

            var refuses = feature.Decision switch
            {
                DeltaFeatureDecision.Refused => true,
                DeltaFeatureDecision.ReadOnly => access != DeltaAccess.Read,
                DeltaFeatureDecision.RefusesOverwrite => access is DeltaAccess.Overwrite or DeltaAccess.Rewrite,
                DeltaFeatureDecision.RefusesRewrite => access == DeltaAccess.Rewrite,
                _ => false
            };
            if (access == DeltaAccess.Read && feature.ReadObstacle?.Invoke(state) is { } obstacle)
                refusals.Add(new(feature.Name, obstacle));
            else if (refuses)
                refusals.Add(new(feature.Name, $"{why}: {(access == DeltaAccess.Read ? "a reader must " + feature.Reader : "a writer must " + feature.Writer)}"));
        }

        foreach (var unknown in supported.Order(StringComparer.Ordinal))
            refusals.Add(new(unknown, "not a feature of the protocol known here, so nothing says what it asks"));
        return refusals;
    }

    /// <exception cref="DeltaFeatureRefusedException">A feature in force, or the protocol version, refuses the access.</exception>
    public static void EnsureSupported(DeltaTableState state, DeltaAccess access, string location)
    {
        var refusals = Refusals(state, access);
        if (refusals.Count == 0) return;

        var verb = access switch
        {
            DeltaAccess.Read => "read",
            DeltaAccess.Append => "append to",
            DeltaAccess.Rewrite => "rewrite rows of",
            _ => "overwrite"
        };
        var detail = string.Join("; ", refusals.Select(r => $"'{r.Feature}' ({r.Reason})"));
        throw new DeltaFeatureRefusedException(
            refusals.Select(r => r.Feature).ToList(),
            $"Cannot {verb} the Delta table at '{location}': {detail}.");
    }

    /// <summary>The names of the features the protocol makes a client of this access implement.</summary>
    private static HashSet<string> Supported(DeltaProtocol protocol, DeltaAccess access)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        if (protocol.MinReaderVersion == MaxReaderVersion)
            names.UnionWith(protocol.ReaderFeatures ?? []);
        else
            names.UnionWith(All.Where(f => f.SinceReaderVersion <= protocol.MinReaderVersion).Select(f => f.Name));

        // A writer reads the table first, so it implements the reader features as well.
        if (access == DeltaAccess.Read) return names;

        if (protocol.MinWriterVersion == MaxWriterVersion)
            names.UnionWith(protocol.WriterFeatures ?? []);
        else
            names.UnionWith(All.Where(f => f.SinceWriterVersion <= protocol.MinWriterVersion).Select(f => f.Name));
        return names;
    }

    private static string? ColumnCarrying(DeltaTableState state, string key)
        => state.Schema.AllFields().FirstOrDefault(f => f.HasMetadata(key)) is { } field
            ? $"column '{field.Name}' carries {key}"
            : null;
}
