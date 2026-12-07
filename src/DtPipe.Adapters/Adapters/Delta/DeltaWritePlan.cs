using Apache.Arrow;
using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// What a run does to a table, decided from the table's state, the columns the run receives, its strategy and its
/// wall-clock option before any file is written: the schema of the files, the protocol and metadata to commit, and the
/// files to remove. Or, when the table as it stands cannot take the run, everything it refuses of it.
/// </summary>
/// <remarks>
/// <para>
/// A run that creates the table (none exists) or recreates it gives the table the source's columns. An Append or a
/// Truncate into an existing table writes the table's columns, every one, under their names and types: a column
/// missing, added or of another type is refused, since there is no schema evolution and nothing is converted. A
/// decimal is of another type at another width, so no value is ever rounded to a column's scale.
/// </para>
/// <para>
/// A timestamp without a zone (a wall clock) is stored only as the option says. Where the run gives the table its
/// columns, no option refuses the column, <see cref="DeltaWallClock.Ntz"/> creates a <c>timestamp_ntz</c> column and
/// <see cref="DeltaWallClock.Utc"/> a <c>timestamp</c> column holding the same digits as a UTC instant. Into an
/// existing column, a <c>timestamp_ntz</c> holds it as it is and needs no option, a <c>timestamp</c> takes it only
/// under <see cref="DeltaWallClock.Utc"/>, an option the column contradicts is refused naming both, and an instant is
/// never written to a <c>timestamp_ntz</c> column.
/// </para>
/// </remarks>
internal sealed record DeltaWritePlan(
    DeltaStructType Schema,
    IReadOnlyList<int> SourceIndex,
    DeltaProtocol? Protocol,
    DeltaMetadata? Metadata,
    IReadOnlyList<DeltaAddFile> Removed,
    bool CreatesTable)
{
    private const string TimestampNtz = "timestampNtz";

    /// <summary>
    /// The plan of a run into the table <paramref name="snapshot"/> holds (null when there is none), or what the table
    /// refuses of it, each reason in plain text with its way out. Judges what it is given: it reads and writes nothing.
    /// </summary>
    /// <exception cref="NotSupportedException">A column's type has no Delta type: the column type gate refuses it first.</exception>
    public static (DeltaWritePlan? Plan, IReadOnlyList<TargetRefusal> Refusals) Judge(
        DeltaSnapshot? snapshot, Schema source, DeltaWriteStrategy strategy, DeltaWallClock? wallClock, DateTimeOffset now)
    {
        var names = DeltaColumns.RefuseNames(source);
        if (names.Count > 0) return (null, names);
        var sourceSchema = DeltaColumns.FromArrowSchema(source);

        if (snapshot is not null && RefuseFeatures(snapshot, strategy) is { Count: > 0 } features)
            return (null, features);

        var removed = strategy == DeltaWriteStrategy.Append || snapshot is null ? [] : snapshot.Files.Values.ToList();

        if (snapshot is null || strategy == DeltaWriteStrategy.Recreate)
        {
            var wallClocks = sourceSchema.Fields.Where(IsWallClock).ToList();
            if (wallClocks.Count > 0 && wallClock is null)
                return (null, wallClocks.Select(f => new TargetRefusal(f.Name, WallClockWithNoOption(recreating: snapshot is not null))).ToList());

            var schema = OwnColumns(sourceSchema, wallClock);
            var needsNtz = schema.AllFields().Any(f => f.Type is DeltaPrimitiveType { Name: "timestamp_ntz" });
            var protocol = snapshot is null ? NewProtocol(needsNtz) : Upgrade(snapshot.Protocol, needsNtz);
            var metadata = new DeltaMetadata
            {
                Id = snapshot?.Metadata.Id ?? Guid.NewGuid().ToString(),
                Name = snapshot?.Metadata.Name,
                Description = snapshot?.Metadata.Description,
                Format = snapshot?.Metadata.Format ?? new DeltaFormat(),
                SchemaString = DeltaSchema.Write(schema),
                PartitionColumns = [],
                CreatedTime = now.ToUnixTimeMilliseconds(),
                Configuration = snapshot?.Metadata.Configuration ?? new Dictionary<string, string?>(),
            };
            var plan = new DeltaWritePlan(schema, Enumerable.Range(0, schema.Fields.Count).ToList(), protocol, metadata, removed, snapshot is null);
            return (plan, []);
        }

        if (snapshot.Metadata.PartitionColumns.Count > 0)
            return (null,
            [
                new TargetRefusal(null,
                    $"the table is partitioned by {string.Join(", ", snapshot.Metadata.PartitionColumns.Select(c => $"'{c}'"))}, " +
                    "which dtpipe does not write yet: an Append or a Truncate would add files outside its partitions. " +
                    "--strategy Recreate replaces it with an unpartitioned table."),
            ]);

        var (index, refusals) = TableColumns(snapshot.Schema, sourceSchema, wallClock);
        return refusals.Count > 0
            ? (null, refusals)
            : (new DeltaWritePlan(snapshot.Schema, index, null, null, removed, false), []);
    }

    /// <summary>A feature in force, or a protocol version, that refuses the run's access, each with what it asks.</summary>
    private static List<TargetRefusal> RefuseFeatures(DeltaSnapshot snapshot, DeltaWriteStrategy strategy)
    {
        var access = strategy == DeltaWriteStrategy.Append ? DeltaAccess.Append : DeltaAccess.Overwrite;
        var verb = access == DeltaAccess.Append ? "append to" : "overwrite";
        return DeltaFeatures.Refusals(snapshot.State, access).Select(r =>
        {
            var wayOut = DeltaFeatures.All.Any(f => f.Name == r.Feature && f.Decision == DeltaFeatureDecision.RefusesOverwrite)
                ? " --strategy Append adds to it."
                : " Write to another table.";
            return new TargetRefusal(null, $"dtpipe cannot {verb} this table, for '{r.Feature}': {r.Reason}.{wayOut}");
        }).ToList();
    }

    private static string WallClockWithNoOption(bool recreating)
        => $"a timestamp without a time zone, which the {(recreating ? "recreated" : "new")} Delta table can store two ways. " +
           "Say which with --delta-wall-clock: 'ntz' keeps the wall clock (a timestamp_ntz column, which some readers do not read), " +
           "'utc' stores the same digits as a UTC instant (a timestamp column).";

    /// <summary>The source's columns, each wall clock stored as the option says.</summary>
    private static DeltaStructType OwnColumns(DeltaStructType source, DeltaWallClock? wallClock)
        => wallClock == DeltaWallClock.Utc
            ? new DeltaStructType(source.Fields.Select(f => IsWallClock(f) ? f with { Type = new DeltaPrimitiveType("timestamp") } : f).ToList())
            : source;

    /// <summary>For each column of the table, the source column that fills it; or each column that cannot.</summary>
    private static (List<int> Index, List<TargetRefusal> Refusals) TableColumns(
        DeltaStructType table, DeltaStructType source, DeltaWallClock? wallClock)
    {
        var refusals = new List<TargetRefusal>();
        foreach (var missing in table.Fields.Where(t => source.Fields.All(s => s.Name != t.Name)))
            refusals.Add(new TargetRefusal(missing.Name,
                "the table has this column, which the source lacks. An Append or a Truncate writes every column of the table: " +
                "select it in --sql, or --strategy Recreate to give the table the source's columns."));
        foreach (var extra in source.Fields.Where(s => table.Fields.All(t => t.Name != s.Name)))
            refusals.Add(new TargetRefusal(extra.Name,
                "the source has this column, which the table lacks, and a Delta table does not gain a column on an Append " +
                "or a Truncate: leave it out in --sql, or --strategy Recreate to give the table the source's columns."));

        var index = new List<int>(table.Fields.Count);
        foreach (var column in table.Fields)
        {
            var position = source.Fields.ToList().FindIndex(s => s.Name == column.Name);
            index.Add(position);
            if (position >= 0 && Mismatch(source.Fields[position], column, wallClock) is { } why)
                refusals.Add(new TargetRefusal(column.Name, why));
        }
        return (index, refusals);
    }

    /// <summary>Why a source column does not go to a table column, with the way out, or null when it goes as it is.</summary>
    private static string? Mismatch(DeltaStructField source, DeltaStructField table, DeltaWallClock? wallClock)
    {
        var tableType = table.Type.Spell();
        if (IsWallClock(source))
        {
            return (table.Type, wallClock) switch
            {
                (DeltaPrimitiveType { Name: "timestamp_ntz" }, DeltaWallClock.Utc) =>
                    "--delta-wall-clock utc stores a timestamp without a time zone as an instant, but the table's column is " +
                    "timestamp_ntz, a wall clock. Drop the option: the column holds it as it is.",
                (DeltaPrimitiveType { Name: "timestamp_ntz" }, _) => null,
                (DeltaPrimitiveType { Name: "timestamp" }, DeltaWallClock.Utc) => null,
                (DeltaPrimitiveType { Name: "timestamp" }, DeltaWallClock.Ntz) =>
                    "--delta-wall-clock ntz keeps a timestamp without a time zone as a wall clock, but the table's column is " +
                    "timestamp, an instant. Pass --delta-wall-clock utc to store its digits as a UTC instant, or give it a zone in --sql.",
                (DeltaPrimitiveType { Name: "timestamp" }, null) =>
                    "a timestamp without a time zone, which the table's timestamp column holds only as an instant. " +
                    "Pass --delta-wall-clock utc to store its digits as a UTC instant, or give it a zone in --sql.",
                _ => $"a timestamp without a time zone; the table's column is {tableType}. Cast it to {tableType} in --sql.",
            };
        }

        if (source.Type is DeltaPrimitiveType { Name: "timestamp" } && table.Type is DeltaPrimitiveType { Name: "timestamp_ntz" })
            return "an instant, which the table's timestamp_ntz column, a wall clock, does not hold. " +
                   "Convert it to the wall clock of a zone in --sql.";

        return SameType(source.Type, table.Type)
            ? null
            : $"{source.Type.Spell()}; the table's column is {tableType}. Cast it to {tableType} in --sql, " +
              "or --strategy Recreate to give the table the source's types.";
    }

    private static bool SameType(DeltaType source, DeltaType table) => (source, table) switch
    {
        // The table's containsNull is honored on the values, not asked of the source's declaration.
        (DeltaArrayType s, DeltaArrayType t) => SameType(s.ElementType, t.ElementType),
        _ => source == table
    };

    private static bool IsWallClock(DeltaStructField field) => field.Type is DeltaPrimitiveType { Name: "timestamp_ntz" };

    private static DeltaProtocol NewProtocol(bool needsNtz) => needsNtz
        ? new DeltaProtocol { MinReaderVersion = 3, MinWriterVersion = 7, ReaderFeatures = [TimestampNtz], WriterFeatures = [TimestampNtz] }
        : new DeltaProtocol { MinReaderVersion = 1, MinWriterVersion = 2 };

    /// <summary>
    /// The protocol a recreated table needs: its own, or null when it holds the new schema, else raised to reader 3 and
    /// writer 7 with <c>timestampNtz</c>, listing the features its legacy versions implied so that none is dropped.
    /// </summary>
    private static DeltaProtocol? Upgrade(DeltaProtocol protocol, bool needsNtz)
    {
        if (!needsNtz) return null;
        var reader = protocol.MinReaderVersion == DeltaFeatures.MaxReaderVersion
            ? protocol.ReaderFeatures ?? []
            : DeltaFeatures.All.Where(f => f.SinceReaderVersion <= protocol.MinReaderVersion).Select(f => f.Name).ToList();
        var writer = protocol.MinWriterVersion == DeltaFeatures.MaxWriterVersion
            ? protocol.WriterFeatures ?? []
            : DeltaFeatures.All.Where(f => f.SinceWriterVersion <= protocol.MinWriterVersion).Select(f => f.Name).ToList();
        if (reader.Contains(TimestampNtz) && writer.Contains(TimestampNtz)) return null;

        return new DeltaProtocol
        {
            MinReaderVersion = DeltaFeatures.MaxReaderVersion,
            MinWriterVersion = DeltaFeatures.MaxWriterVersion,
            ReaderFeatures = reader.Append(TimestampNtz).Distinct().ToList(),
            // Every reader feature is a writer feature too.
            WriterFeatures = writer.Concat(reader).Append(TimestampNtz).Distinct().ToList(),
        };
    }
}
