using System.Globalization;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Iceberg;
using DtPipe.Adapters.S3;
using DtPipe.Core.Models;
using EngineeredWood.Iceberg;
using EngineeredWood.IO.Local;
using Table = EngineeredWood.Iceberg.Table;

namespace DtPipe.Tests.Unit.Adapters.Iceberg;

/// <summary>The tables the Iceberg tests write and read, in a directory catalog, with what a catalog of EngineeredWood's own says of them.</summary>
internal static class IcebergTestTables
{
    public static FileSystemCatalog Catalog(string warehouse) => new(new LocalTableFileSystem(warehouse));

    public static TableIdentifier Identifier(string table)
    {
        var parts = table.Split('.');
        return new TableIdentifier(new Namespace(parts[..^1]), parts[^1]);
    }

    /// <summary>The table as the catalog holds it now.</summary>
    public static Table Load(string warehouse, string table) => Catalog(warehouse).LoadTableAsync(Identifier(table)).GetAwaiter().GetResult();

    public static IcebergTables Open(string warehouse, string table)
        => IcebergTables.Of(table, new IcebergReaderOptions { Catalog = warehouse }, new S3ReaderOptions(), new AzureReaderOptions(), null);

    public static IcebergDataWriter Writer(string warehouse, string table, IcebergWriteStrategy strategy, string? key = null)
        => new(Open(warehouse, table), new IcebergWriterOptions { Strategy = strategy, Key = key });

    /// <summary>One run of one batch of rows.</summary>
    public static async Task WriteAsync(
        string warehouse, string table, IcebergWriteStrategy strategy, IReadOnlyList<PipeColumnInfo> columns, object?[][] rows, string? key = null)
    {
        await using var writer = Writer(warehouse, table, strategy, key);
        await writer.InitializeAsync(columns);
        if (rows.Length > 0) await writer.WriteRecordBatchAsync(TestBatchBuilder.FromRows(columns, rows));
        await writer.CompleteAsync();
    }

    /// <summary>The rows a read gives, in the order of their text.</summary>
    public static async Task<List<string>> RowsAsync(string warehouse, string table, long? snapshot = null)
    {
        await using var reader = new IcebergStreamReader(Open(warehouse, table), snapshot);
        await reader.OpenAsync();
        var rows = new List<string>();
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch)
                rows.AddRange(TestBatchBuilder.ToRows(batch).Select(row => string.Join(" | ", row.Select(cell =>
                    cell is null ? "null" : Convert.ToString(cell, CultureInfo.InvariantCulture)))));
        }
        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    /// <summary>The Parquet files under the table's directory, whether or not a snapshot names them.</summary>
    public static IReadOnlyList<string> DataFiles(string warehouse, string table)
    {
        var directory = Path.Combine([warehouse, .. table.Split('.')]);
        return Directory.Exists(directory) ? Directory.GetFiles(directory, "*.parquet", SearchOption.AllDirectories) : [];
    }
}
