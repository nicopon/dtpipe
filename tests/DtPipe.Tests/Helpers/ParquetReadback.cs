using DuckDB.NET.Data;

namespace DtPipe.Tests.Helpers;

/// <summary>What DuckDB, a reader other than the one under test, makes of a Parquet file.</summary>
internal static class ParquetReadback
{
    /// <summary>The first cell of the first row <paramref name="select"/> gives, where <c>{file}</c> stands for the file.</summary>
    public static string? Scalar(string path, string select)
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SET TimeZone = 'UTC'; " + select.Replace("{file}", $"read_parquet('{path}')");
        return command.ExecuteScalar() as string;
    }

    /// <summary>The file's <paramref name="column"/> as DuckDB types it, then its first row.</summary>
    public static string? Typed(string path, string column)
        => Scalar(path, $"SELECT typeof({column}) || ' | ' || COALESCE({column}::VARCHAR, 'null') FROM {{file}} LIMIT 1");

    /// <summary>The file's footer, as <c>parquet_schema</c> names the column's storage and logical type.</summary>
    public static string? Storage(string path, string column)
        => Scalar(path, $"SELECT type || ' | ' || COALESCE(converted_type, '') || ' | ' || COALESCE(logical_type, '') FROM parquet_schema('{path}') WHERE name = '{column}'");
}
