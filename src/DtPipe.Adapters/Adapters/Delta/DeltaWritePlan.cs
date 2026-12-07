using Apache.Arrow;
using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// What a run does to a table, decided from the table's state, the columns the run receives, its strategy, its key and
/// its wall-clock option before any file is written: the schema of the files, the protocol and metadata to commit, the
/// files to remove and the columns of the key. Or, when the table as it stands cannot take the run, everything it
/// refuses of it.
/// </summary>
/// <remarks>
/// <para>
/// A run that creates the table (none exists) or recreates it gives the table the source's columns. Any other run into
/// an existing table writes the table's columns, every one, under their names and types: a column missing, added or of
/// another type is refused, since there is no schema evolution and nothing is converted. A decimal is of another type
/// at another width, so no value is ever rounded to a column's scale.
/// </para>
/// <para>
/// An Upsert and an Ignore match rows by the columns <c>--key</c> names, which the source and the table must both hold
/// and which may not be lists: a Delta table declares no key of its own. <c>Key</c> holds their positions in
/// <c>Schema</c>, empty for a strategy that matches no row. Both read the table's files, so a file whose
/// deletion vector they would have to apply refuses them; an Upsert rewrites rows, which <c>appendOnly</c> and a change
/// data feed refuse (<see cref="DeltaAccess.Rewrite"/>).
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
    bool CreatesTable,
    IReadOnlyList<int> Key)
{
    private const string TimestampNtz = "timestampNtz";

    /// <summary>True for a strategy that matches the source's rows to the table's by a key.</summary>
    public static bool IsKeyed(DeltaWriteStrategy strategy) => strategy is DeltaWriteStrategy.Upsert or DeltaWriteStrategy.Ignore;

    /// <summary>True for a strategy that removes every file of the table.</summary>
    public static bool RemovesEveryFile(DeltaWriteStrategy strategy)
        => strategy is DeltaWriteStrategy.Truncate or DeltaWriteStrategy.DeleteThenInsert or DeltaWriteStrategy.Recreate;

    /// <summary>
    /// The plan of a run into the table <paramref name="snapshot"/> holds (null when there is none), or what the table
    /// refuses of it, each reason in plain text with its way out. <paramref name="key"/> is <c>--key</c> as given, its
    /// names matched to the source's columns regardless of case. Judges what it is given: it reads and writes nothing.
    /// </summary>
    /// <exception cref="NotSupportedException">A column's type has no Delta type: the column type gate refuses it first.</exception>
    public static (DeltaWritePlan? Plan, IReadOnlyList<TargetRefusal> Refusals) Judge(
        DeltaSnapshot? snapshot, Schema source, DeltaWriteStrategy strategy, IReadOnlyList<string>? key,
        DeltaWallClock? wallClock, DateTimeOffset now)
    {
        var names = DeltaColumns.RefuseNames(source);
        if (names.Count > 0) return (null, names);
        var sourceSchema = DeltaColumns.FromArrowSchema(source);

        var (keyNames, keyRefusals) = IsKeyed(strategy) ? KeyColumns(sourceSchema, strategy, key) : ([], []);
        if (keyRefusals.Count > 0) return (null, keyRefusals);

        if (snapshot is not null && RefuseFeatures(snapshot, strategy) is { Count: > 0 } features)
            return (null, features);
        if (snapshot is not null && IsKeyed(strategy) && RefuseDeletionVectors(snapshot, strategy) is { } vectors)
            return (null, [vectors]);

        var removed = RemovesEveryFile(strategy) && snapshot is not null ? snapshot.Files.Values.ToList() : [];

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
            var plan = new DeltaWritePlan(schema, Enumerable.Range(0, schema.Fields.Count).ToList(), protocol, metadata, removed,
                snapshot is null, PositionsOf(schema, keyNames));
            return (plan, []);
        }

        if (snapshot.Metadata.PartitionColumns.Count > 0)
            return (null,
            [
                new TargetRefusal(null,
                    $"the table is partitioned by {string.Join(", ", snapshot.Metadata.PartitionColumns.Select(c => $"'{c}'"))}, " +
                    $"which dtpipe does not write yet: {Article(strategy)} {strategy} would add files outside its partitions. " +
                    "--strategy Recreate replaces it with an unpartitioned table."),
            ]);

        var (index, refusals) = TableColumns(snapshot.Schema, sourceSchema, wallClock);
        return refusals.Count > 0
            ? (null, refusals)
            : (new DeltaWritePlan(snapshot.Schema, index, null, null, removed, false, PositionsOf(snapshot.Schema, keyNames)), []);
    }

    /// <summary>The source's columns <paramref name="key"/> names, by their own names; or what refuses the key.</summary>
    private static (List<string> Names, List<TargetRefusal> Refusals) KeyColumns(
        DeltaStructType source, DeltaWriteStrategy strategy, IReadOnlyList<string>? key)
    {
        if (key is not { Count: > 0 })
            return ([],
            [
                new TargetRefusal(null,
                    $"--strategy {strategy} needs --key, the columns that match a row of the source to a row of the table: " +
                    "a Delta table declares no key of its own. Name them, comma-separated, as in --key id or --key \"id,region\"."),
            ]);

        var names = new List<string>();
        var refusals = new List<TargetRefusal>();
        foreach (var name in key)
        {
            var column = source.Fields.FirstOrDefault(f => f.Name == name)
                         ?? source.Fields.FirstOrDefault(f => string.Equals(f.Name, name, StringComparison.OrdinalIgnoreCase));
            if (column is null)
                refusals.Add(new TargetRefusal(name,
                    $"is a column of --key, which the source lacks: {string.Join(", ", source.Fields.Select(f => f.Name))}. " +
                    "Name a column of the source, or select it in --sql."));
            else if (column.Type is DeltaArrayType)
                refusals.Add(new TargetRefusal(column.Name,
                    "is a list, which cannot be a column of --key. Key the rows by scalar columns."));
            else if (!names.Contains(column.Name))
                names.Add(column.Name);
        }
        return (names, refusals);
    }

    private static List<int> PositionsOf(DeltaStructType schema, IReadOnlyList<string> names)
        => names.Select(name => schema.Fields.ToList().FindIndex(f => f.Name == name)).ToList();

    private static string Article(DeltaWriteStrategy strategy)
        => strategy is DeltaWriteStrategy.Append or DeltaWriteStrategy.Upsert or DeltaWriteStrategy.Ignore ? "an" : "a";

    /// <summary>The access a strategy makes of an existing table.</summary>
    private static DeltaAccess AccessOf(DeltaWriteStrategy strategy) => strategy switch
    {
        DeltaWriteStrategy.Append or DeltaWriteStrategy.Ignore => DeltaAccess.Append,
        DeltaWriteStrategy.Upsert => DeltaAccess.Rewrite,
        _ => DeltaAccess.Overwrite
    };

    /// <summary>A feature in force, or a protocol version, that refuses the run's access, each with what it asks.</summary>
    private static List<TargetRefusal> RefuseFeatures(DeltaSnapshot snapshot, DeltaWriteStrategy strategy)
    {
        var access = AccessOf(strategy);
        var verb = access switch
        {
            DeltaAccess.Append => "append to",
            DeltaAccess.Rewrite => "rewrite rows of",
            _ => "overwrite"
        };
        return DeltaFeatures.Refusals(snapshot.State, access).Select(r =>
        {
            var wayOut = (DeltaFeatures.Find(r.Feature)?.Decision, access) switch
            {
                (DeltaFeatureDecision.RefusesOverwrite, DeltaAccess.Rewrite) => " --strategy Ignore adds the rows whose key it lacks.",
                (DeltaFeatureDecision.RefusesOverwrite, _) => " --strategy Append adds to it.",
                (DeltaFeatureDecision.RefusesRewrite, _) => " --strategy Ignore adds the rows whose key it lacks, and --strategy Truncate replaces its rows.",
                _ => " Write to another table."
            };
            return new TargetRefusal(null, $"dtpipe cannot {verb} this table, for '{r.Feature}': {r.Reason}.{wayOut}");
        }).ToList();
    }

    /// <summary>
    /// The refusal of a keyed run into a table whose files carry deletion vectors: the run reads the table's rows, and
    /// dtpipe does not apply a deletion vector to the rows it reads.
    /// </summary>
    private static TargetRefusal? RefuseDeletionVectors(DeltaSnapshot snapshot, DeltaWriteStrategy strategy)
    {
        var marked = snapshot.Files.Values.Count(f => f.DeletionVector is not null);
        return marked == 0
            ? null
            : new TargetRefusal(null,
                $"dtpipe cannot {(strategy == DeltaWriteStrategy.Upsert ? "upsert into" : "match the keys of")} this table, for " +
                $"'deletionVectors': {marked} of its {snapshot.Files.Count} files carry a deletion vector, which dtpipe does not " +
                $"apply to the rows it reads, and {Article(strategy)} {strategy} reads the table's rows. Have the engine that wrote " +
                "them purge them (REORG TABLE … APPLY (PURGE) in Spark), or replace the table's rows with --strategy Truncate.");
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
                "the table has this column, which the source lacks. A run into the table writes every column of it, a Recreate " +
                "aside: select it in --sql, or --strategy Recreate to give the table the source's columns."));
        foreach (var extra in source.Fields.Where(s => table.Fields.All(t => t.Name != s.Name)))
            refusals.Add(new TargetRefusal(extra.Name,
                "the source has this column, which the table lacks, and a Delta table gains a column only by a Recreate: " +
                "leave it out in --sql, or --strategy Recreate to give the table the source's columns."));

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
