using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using EngineeredWood.Iceberg;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.IO;
using ArrowSchema = Apache.Arrow.Schema;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// What a run does to a table, decided from the table and the source's columns alone: the metadata its files are written
/// against, the columns written and which column of the source fills each, and the key's columns.
/// </summary>
/// <param name="Working">
/// The metadata the run starts from: the table's own, or the table's under the source's columns for a Recreate that changes
/// them. Null when there is no table yet.
/// </param>
/// <param name="Columns">The table's columns, in the table's order.</param>
/// <param name="SourceIndex">For each of <paramref name="Columns"/>, the ordinal of the source column that fills it.</param>
/// <param name="Key">The ordinals in <paramref name="Columns"/> of the columns of <c>--key</c>, in the order it names them.</param>
internal sealed record IcebergWritePlan(
    TableMetadata? Working, IReadOnlyList<NestedField> Columns, IReadOnlyList<int> SourceIndex, IReadOnlyList<int> Key)
{
    private const string RowGroupSize = "write.parquet.row-group-size-bytes";

    /// <summary>
    /// The table property that turns off Spark's vectorized reads, which refuse the encoding EngineeredWood's Iceberg writer
    /// gives a text or a binary column (DELTA_LENGTH_BYTE_ARRAY) and which no property of the table changes.
    /// </summary>
    private const string VectorizedReads = "read.parquet.vectorization.enabled";

    /// <summary>The properties of a table dtpipe creates.</summary>
    public static IReadOnlyDictionary<string, string> NewTableProperties { get; } = new Dictionary<string, string> { [VectorizedReads] = "false" };

    /// <summary>
    /// What a person who reads the table with Spark must know before this run adds files to it: null when the table's
    /// properties already say it, or when no column is concerned.
    /// </summary>
    public static string? SparkNotice(TableMetadata table, IReadOnlyList<NestedField> columns)
        => (table.Properties.TryGetValue(VectorizedReads, out var set) && bool.TryParse(set, out var vectorized) && !vectorized)
            || !columns.Any(c => c.Type is StringType or BinaryType)
            ? null
            : $"Spark reads the text and binary columns of the files this run adds only without vectorized reads: set the table's property {VectorizedReads} to false.";

    /// <summary>True for a strategy that matches the source's rows to the table's by a key.</summary>
    public static bool IsKeyed(IcebergWriteStrategy strategy) => strategy is IcebergWriteStrategy.Upsert or IcebergWriteStrategy.Ignore;

    /// <summary>
    /// The plan of a run into <paramref name="table"/> (null when there is none), or what refuses it, each reason in plain
    /// text with its way out. <paramref name="key"/> is <c>--key</c> as given, its names matched to the source's columns
    /// regardless of case. It reads and writes nothing.
    /// </summary>
    /// <exception cref="NotSupportedException">A column's type has no Iceberg type: the column type gate refuses it first.</exception>
    public static (IcebergWritePlan? Plan, IReadOnlyList<TargetRefusal> Refusals) Judge(
        TableMetadata? table, ArrowSchema source, IcebergWriteStrategy strategy, IReadOnlyList<string>? key)
    {
        var names = RefuseNames(source);
        if (names.Count > 0) return (null, names);

        var columns = IcebergColumns.NewSchema(source).Fields;
        var (keyNames, keyRefusals) = IsKeyed(strategy) ? KeyColumns(columns, strategy, key) : ([], []);
        if (keyRefusals.Count > 0) return (null, keyRefusals);

        var inOrder = Enumerable.Range(0, columns.Count).ToList();
        if (table is null)
            return (new IcebergWritePlan(null, columns, inOrder, PositionsOf(columns, keyNames)), []);

        if (table.IsEncrypted)
            return (null, [new TargetRefusal(null, "the table is encrypted, which dtpipe does not write. Write to another table.")]);

        if (strategy == IcebergWriteStrategy.Recreate)
        {
            var recreated = IsAsRecreated(table, columns) ? table : Recreated(table, columns);
            return (new IcebergWritePlan(recreated, CurrentColumns(recreated), inOrder, []), []);
        }

        var existing = CurrentColumns(table);
        var (index, refusals) = TableColumns(existing, columns);
        if (refusals.Count == 0 && RefuseLayout(table) is { } layout) refusals.Add(layout);
        return refusals.Count > 0
            ? (null, refusals)
            : (new IcebergWritePlan(table, existing, index, PositionsOf(existing, keyNames)), []);
    }

    private static IReadOnlyList<NestedField> CurrentColumns(TableMetadata table)
        => table.Schemas.First(s => s.SchemaId == table.CurrentSchemaId).Fields;

    /// <summary>
    /// The metadata a data file is written against: <paramref name="table"/>'s, whose row groups close at the size dtpipe
    /// closes them at in every Parquet file, unless the table's properties name one. It is never committed.
    /// </summary>
    public static TableMetadata ForFiles(TableMetadata table)
        => table.Properties.ContainsKey(RowGroupSize)
            ? table
            : table with
            {
                Properties = new Dictionary<string, string>(table.Properties)
                {
                    [RowGroupSize] = ParquetDataWriter.RowGroupMaxBytes.ToString(System.Globalization.CultureInfo.InvariantCulture)
                }
            };

    /// <summary>
    /// Whether a Recreate would give <paramref name="table"/> what it has: the source's columns, no partition and no sort order.
    /// It then changes the rows alone, as a Truncate does: another schema of the same columns would only give them other ids,
    /// which refuses every Append under way and grows the table's metadata at each run.
    /// </summary>
    private static bool IsAsRecreated(TableMetadata table, IReadOnlyList<NestedField> columns)
        => IcebergColumns.SameColumns(CurrentColumns(table), columns)
            && table.PartitionSpecs.First(s => s.SpecId == table.DefaultSpecId).Fields.All(f => f.Transform == Transform.Void)
            && table.SortOrders.First(o => o.OrderId == table.DefaultSortOrderId).Fields.Count == 0;

    /// <summary>
    /// <paramref name="table"/> under the source's columns, unpartitioned and unsorted: its earlier schemas stay for its
    /// earlier snapshots, and every column takes an id of its own, so no file written before is read as one of them.
    /// </summary>
    private static TableMetadata Recreated(TableMetadata table, IReadOnlyList<NestedField> columns)
    {
        var spec = new PartitionSpecUpdate(table);
        foreach (var field in table.PartitionSpecs.First(s => s.SpecId == table.DefaultSpecId).Fields)
            if (field.Transform != Transform.Void) spec.RemoveField(field.Name);

        var schema = new SchemaUpdate(spec.Apply()).SetIdentifierFields();
        foreach (var column in CurrentColumns(table)) schema.DropColumn(column.Name);
        foreach (var column in columns) schema.AddColumn(column.Name, column.Type);

        var unsorted = SortOrder.Unsorted.OrderId;
        return schema.Apply() with
        {
            DefaultSortOrderId = unsorted,
            SortOrders = table.SortOrders.Any(o => o.OrderId == unsorted) ? table.SortOrders : [.. table.SortOrders, SortOrder.Unsorted]
        };
    }

    /// <summary>A layout of the table no data file of ours can be written under: a transform or a write property dtpipe does not honor.</summary>
    private static TargetRefusal? RefuseLayout(TableMetadata table)
    {
        try
        {
            // It opens no file before its first batch, and judges the table's layout when it is built.
            _ = new IcebergDataFileWriter(ForFiles(table), new StorageResolver());
            return null;
        }
        catch (Exception ex) when (ex is NotSupportedException or ArgumentException or InvalidDataException)
        {
            return new TargetRefusal(null, $"dtpipe does not write files under this table's layout: {ex.Message} --strategy Recreate makes it unpartitioned.");
        }
    }

    /// <summary>An empty name, and the second of two that differ only by case, which most engines cannot tell apart.</summary>
    private static List<TargetRefusal> RefuseNames(ArrowSchema schema)
    {
        var refusals = new List<TargetRefusal>();
        var seen = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var field in schema.FieldsList)
        {
            if (string.IsNullOrWhiteSpace(field.Name))
                refusals.Add(new TargetRefusal(field.Name, "cannot be a column name: it is empty. Name it in --sql (… AS new_name)."));
            else if (!seen.TryAdd(field.Name, field.Name))
                refusals.Add(new TargetRefusal(field.Name,
                    $"differs from '{seen[field.Name]}' only by case, which most engines that read an Iceberg table cannot tell apart. " +
                    "Rename one in --sql (… AS new_name)."));
        }
        return refusals;
    }

    /// <summary>For each column of the table, the source column that fills it; or each column that cannot.</summary>
    private static (List<int> Index, List<TargetRefusal> Refusals) TableColumns(
        IReadOnlyList<NestedField> table, IReadOnlyList<NestedField> source)
    {
        var refusals = new List<TargetRefusal>();
        foreach (var missing in table.Where(t => source.All(s => s.Name != t.Name)))
            refusals.Add(new TargetRefusal(missing.Name,
                "the table has this column, which the source lacks. A run into the table writes every column of it, a Recreate " +
                "aside: select it in --sql, or --strategy Recreate to give the table the source's columns."));
        foreach (var extra in source.Where(s => table.All(t => t.Name != s.Name)))
            refusals.Add(new TargetRefusal(extra.Name,
                "the source has this column, which the table lacks, and dtpipe gives a table a column only by a Recreate: " +
                "leave it out in --sql, or --strategy Recreate to give the table the source's columns."));

        var index = new List<int>(table.Count);
        foreach (var column in table)
        {
            var position = PositionOf(source, column.Name);
            index.Add(position);
            if (position >= 0 && !IcebergColumns.SameType(source[position].Type, column.Type))
                refusals.Add(new TargetRefusal(column.Name,
                    $"{IcebergColumns.Spell(source[position].Type)}; the table's column is {IcebergColumns.Spell(column.Type)}. " +
                    $"{Conversion(source[position].Type, column.Type)}, or --strategy Recreate to give the table the source's types."));
        }
        return (index, refusals);
    }

    // A cast between a wall clock and an instant takes the session's zone, which a person must choose, not find out.
    private static string Conversion(IcebergType source, IcebergType table) => (source, table) switch
    {
        (TimestampType, TimestamptzType) => "It is a wall clock, and the column holds instants: give it a zone in --sql",
        (TimestamptzType, TimestampType) => "It is an instant, and the column holds a wall clock: convert it to the wall clock of a zone in --sql",
        _ => $"Cast it to {IcebergColumns.Spell(table)} in --sql"
    };

    /// <summary>The source's columns <paramref name="key"/> names, by their own names; or what refuses the key.</summary>
    private static (List<string> Names, List<TargetRefusal> Refusals) KeyColumns(
        IReadOnlyList<NestedField> source, IcebergWriteStrategy strategy, IReadOnlyList<string>? key)
    {
        if (key is not { Count: > 0 })
            return ([],
            [
                new TargetRefusal(null,
                    $"--strategy {strategy} needs --key, the columns that match a row of the source to a row of the table. " +
                    "Name them, comma-separated, as in --key id or --key \"id,region\"."),
            ]);

        var names = new List<string>();
        var refusals = new List<TargetRefusal>();
        foreach (var name in key)
        {
            var column = source.FirstOrDefault(f => f.Name == name)
                         ?? source.FirstOrDefault(f => string.Equals(f.Name, name, StringComparison.OrdinalIgnoreCase));
            if (column is null)
                refusals.Add(new TargetRefusal(name,
                    $"is a column of --key, which the source lacks: {string.Join(", ", source.Select(f => f.Name))}. " +
                    "Name a column of the source, or select it in --sql."));
            else if (column.Type is NestedType)
                refusals.Add(new TargetRefusal(column.Name,
                    $"is a {IcebergColumns.Spell(column.Type)}, which cannot be a column of --key. Key the rows by scalar columns."));
            else if (!names.Contains(column.Name))
                names.Add(column.Name);
        }
        return (names, refusals);
    }

    private static List<int> PositionsOf(IReadOnlyList<NestedField> columns, IReadOnlyList<string> names)
        => names.Select(name => PositionOf(columns, name)).ToList();

    private static int PositionOf(IReadOnlyList<NestedField> columns, string name)
    {
        for (var i = 0; i < columns.Count; i++)
            if (columns[i].Name == name) return i;
        return -1;
    }
}
