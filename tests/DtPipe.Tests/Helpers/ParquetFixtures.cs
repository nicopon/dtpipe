using Apache.Arrow;
using DuckDB.NET.Data;
using EngineeredWood.IO.Local;
using EngineeredWood.Parquet;

namespace DtPipe.Tests.Helpers;

/// <summary>The Parquet files a reader test reads, written by writers other than the one under test.</summary>
internal static class ParquetFixtures
{
    /// <summary>The file DuckDB writes for <paramref name="select"/>.</summary>
    public static void FromDuck(string path, string select, string options = "")
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        using var command = connection.CreateCommand();
        connection.Open();
        command.CommandText = $"COPY ({select}) TO '{path}' (FORMAT parquet{(options.Length == 0 ? "" : ", " + options)})";
        command.ExecuteNonQuery();
    }

    /// <summary>The file EngineeredWood writes for <paramref name="batch"/>, its arrays as they are.</summary>
    public static async Task FromEngineeredWoodAsync(string path, RecordBatch batch)
    {
        await using var writer = new ParquetFileWriter(new LocalSequentialFile(path), ownsFile: true);
        await writer.WriteBatchAsync(batch);
        await writer.CloseAsync();
    }
}
