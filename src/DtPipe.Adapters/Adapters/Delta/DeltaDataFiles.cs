using System.Runtime.CompilerServices;
using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DeltaLake;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;

namespace DtPipe.Adapters.Delta;

/// <summary>What a reader of the table's rows knows of one data file beyond the table's columns.</summary>
/// <param name="PhysicalNames">The name of each column in the files, by its name in the table, under column mapping; null without it.</param>
/// <param name="PartitionValues">The serialized value of each partition column for this file, by the column's name in the table.</param>
/// <param name="Deleted">The rows of the file its deletion vector removes, or null.</param>
internal sealed record DeltaFileRead(
    IReadOnlyDictionary<string, string>? PhysicalNames = null,
    IReadOnlyDictionary<string, string?>? PartitionValues = null,
    DeltaDeletedRows? Deleted = null);

/// <summary>
/// The rows of a table's data files, read back as batches of the table's columns in its order, and the batches a
/// rewrite keeps of them. A value is never converted: a column is taken from the file as the Parquet reader gives it
/// when it holds the column's Delta type, and only two storages are brought to it, each value kept.
/// </summary>
/// <remarks>
/// A column is found in a file by its physical name: its own name without column mapping. A nullable column a file
/// lacks (written before the column was added) reads as nulls, and a column of the file the table does not have is
/// left out. A partition column takes the value the log gives the file, and the rows a deletion vector marks are left
/// out by their position in the file. A <c>timestamp</c> column stored as INT96, Spark's default, reads as a wall
/// clock holding the instant's UTC digits, and is retyped as the instant it is; an integer stored at another width than
/// its column's is brought to it. Any other storage refuses the file, naming it.
/// </remarks>
internal static class DeltaDataFiles
{
    /// <summary>The batches of the data file <paramref name="file"/> names, in the table's columns.</summary>
    /// <exception cref="NotSupportedException">The file is named by an absolute path, or stores a column as another type.</exception>
    public static IAsyncEnumerable<RecordBatch> ReadAsync(
        IDeltaStore store, DeltaAddFile file, DeltaStructType schema, CancellationToken ct)
        => ReadAsync(store, file, schema, new DeltaFileRead(), declaredNullability: false, ct);

    /// <summary>
    /// The same, for a reader of the table: the file's columns found as <paramref name="read"/> says, its partition
    /// columns given their values and its deleted rows left out; a batch whose every row is deleted is not yielded.
    /// <paramref name="declaredNullability"/> gives each field the nullability the table declares, where a rewrite
    /// takes every field as nullable.
    /// </summary>
    public static async IAsyncEnumerable<RecordBatch> ReadAsync(
        IDeltaStore store, DeltaAddFile file, DeltaStructType schema, DeltaFileRead read, bool declaredNullability,
        [EnumeratorCancellation] CancellationToken ct)
    {
        var key = DeltaFilePath.RelativeKey(file.Path)
                  ?? throw new NotSupportedException(
                      $"The Delta table at '{store.Location}' names a data file by an absolute path, which dtpipe does not read: '{file.Path}'.");

        await using var reader = new ParquetStreamReader(store.OpenRead(key).AsReaderInput());
        try
        {
            await reader.OpenAsync(ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            throw new FileNotFoundException(
                $"The data file '{key}' of the Delta table at '{store.Location}' is gone, though the log names it: " +
                "a VACUUM deletes the files of the versions the table no longer keeps.", ex);
        }

        long row = 0;
        await foreach (var batch in reader.ReadRecordBatchesAsync(ct).ConfigureAwait(false))
        {
            RecordBatch? columns;
            using (batch)
            {
                columns = InTableColumns(batch, schema, read, declaredNullability, store.Location, key);
                if (read.Deleted is { } deleted)
                {
                    var drop = new bool[batch.Length];
                    for (var i = 0; i < drop.Length; i++) drop[i] = deleted.Contains(row + i);
                    columns = Keep(columns, drop);
                }
                row += batch.Length;
            }
            if (columns is not null) yield return columns;
        }
    }

    /// <summary>
    /// The rows of <paramref name="batch"/> that <paramref name="drop"/> leaves, as one batch; the batch itself when it
    /// drops none, and null when it drops them all. Takes the batch and disposes it unless it returns it.
    /// </summary>
    public static RecordBatch? Keep(RecordBatch batch, IReadOnlyList<bool> drop)
    {
        var runs = new List<(int Start, int Length)>();
        for (var row = 0; row < batch.Length;)
        {
            if (drop[row]) { row++; continue; }
            var start = row;
            while (row < batch.Length && !drop[row]) row++;
            runs.Add((start, row - start));
        }

        if (runs is [(0, var whole)] && whole == batch.Length) return batch;

        using (batch)
        {
            if (runs.Count == 0) return null;
            // A slice holds its own reference to the buffers, so it outlives the batch it was cut from.
            if (runs is [var only]) return batch.SliceShared(only.Start, only.Length);

            var slices = runs.Select(r => batch.SliceShared(r.Start, r.Length)).ToList();
            try
            {
                var arrays = new IArrowArray[batch.ColumnCount];
                for (var c = 0; c < arrays.Length; c++)
                    arrays[c] = ArrowArrayConcatenator.Concatenate(slices.Select(s => s.Column(c)).ToList());
                return new RecordBatch(batch.Schema, arrays, runs.Sum(r => r.Length));
            }
            finally
            {
                foreach (var slice in slices) slice.Dispose();
            }
        }
    }

    private static RecordBatch InTableColumns(
        RecordBatch batch, DeltaStructType schema, DeltaFileRead read, bool declaredNullability, string location, string key)
    {
        var fields = new List<Field>(schema.Fields.Count);
        var arrays = new List<IArrowArray>(schema.Fields.Count);
        try
        {
            foreach (var column in schema.Fields)
            {
                IArrowArray array;
                if (read.PartitionValues is { } partitions && partitions.TryGetValue(column.Name, out var text))
                {
                    array = DeltaPartitionValues.Repeat(column, text, batch.Length, $"The data file '{key}' of the Delta table at '{location}'");
                }
                else
                {
                    var position = Position(batch.Schema, read.PhysicalNames?.GetValueOrDefault(column.Name) ?? column.Name);
                    array = position < 0
                        ? Nulls(column, batch.Length, location, key)
                        : Stored(batch.Column(position), batch.Schema.GetFieldByIndex(position), column, location, key);
                }
                arrays.Add(array);
                fields.Add(new Field(column.Name, array.Data.DataType, declaredNullability ? column.Nullable : true));
            }
        }
        catch
        {
            foreach (var array in arrays) array.Dispose();
            throw;
        }
        return new RecordBatch(new Schema(fields, null), arrays, batch.Length);
    }

    private static int Position(Schema schema, string name)
    {
        var fields = schema.FieldsList;
        for (var i = 0; i < fields.Count; i++)
            if (fields[i].Name == name) return i;
        for (var i = 0; i < fields.Count; i++)
            if (string.Equals(fields[i].Name, name, StringComparison.OrdinalIgnoreCase)) return i;
        return -1;
    }

    /// <summary>The file's column as the table's column holds it, sharing the file's buffers when nothing is brought.</summary>
    private static IArrowArray Stored(IArrowArray array, Field stored, DeltaStructField column, string location, string key)
    {
        DeltaType? type = null;
        try { type = DeltaColumns.TypeOf(stored); }
        catch (NotSupportedException) { }

        var expected = DeltaColumns.ToArrowField(column);
        // The same Delta type is kept as the file stores it only when the table's field describes the buffers too: a
        // file in milliseconds or a fixed-width binary is rebuilt into the table's own column.
        if (type is not null && SameType(type, column.Type))
            return DeclaredTypeGuard.Describes(expected.DataType, array.Data.DataType)
                ? ArrowOwnership.RetainArray(array)
                : Rebuild(array, expected, ArrowTypeMap.CompileValueReader(array, stored));

        return (type, column.Type) switch
        {
            // The wall clock's digits are the instant's in UTC: the same count from the epoch, under the instant's type.
            (DeltaPrimitiveType { Name: "timestamp_ntz" }, DeltaPrimitiveType { Name: "timestamp" }) when array is TimestampArray clocks
                => Rebuild(clocks, expected, i => clocks.GetTimestamp(i)),
            (DeltaPrimitiveType { Name: "byte" or "short" or "integer" or "long" }, DeltaPrimitiveType { Name: "byte" or "short" or "integer" or "long" } target)
                => Rebuild(array, expected, Integer(array, stored, target.Name)),
            _ => throw new NotSupportedException(
                $"The data file '{key}' of the Delta table at '{location}' stores column '{column.Name}' as " +
                $"{ArrowTypeMap.Spell(stored.DataType)}, where the table's column is {column.Type.Spell()}: dtpipe does not convert it."),
        };
    }

    /// <exception cref="OverflowException">A value falls outside the column's width.</exception>
    private static Func<int, object?> Integer(IArrowArray array, Field stored, string target)
    {
        var read = ArrowTypeMap.CompileValueReader(array, stored);
        return i => read(i) is { } value
            ? target switch
            {
                "byte" => Convert.ToSByte(value, CultureInfo.InvariantCulture),
                "short" => Convert.ToInt16(value, CultureInfo.InvariantCulture),
                "integer" => Convert.ToInt32(value, CultureInfo.InvariantCulture),
                _ => Convert.ToInt64(value, CultureInfo.InvariantCulture),
            }
            : null;
    }

    private static IArrowArray Rebuild(IArrowArray array, Field expected, Func<int, object?> value)
    {
        var appender = ArrowTypeMapper.CreateAppender(expected);
        for (var i = 0; i < array.Length; i++)
            appender.Append(value(i));
        return appender.Build();
    }

    private static IArrowArray Nulls(DeltaStructField column, int length, string location, string key)
    {
        if (!column.Nullable)
            throw new NotSupportedException(
                $"The data file '{key}' of the Delta table at '{location}' lacks column '{column.Name}', which the table declares not nullable.");
        var appender = ArrowTypeMapper.CreateAppender(DeltaColumns.ToArrowField(column));
        for (var i = 0; i < length; i++)
            appender.AppendNull();
        return appender.Build();
    }

    private static bool SameType(DeltaType stored, DeltaType column) => (stored, column) switch
    {
        // An array's containsNull is the table's to declare; the values are what they are.
        (DeltaArrayType s, DeltaArrayType t) => SameType(s.ElementType, t.ElementType),
        _ => stored == column
    };
}
