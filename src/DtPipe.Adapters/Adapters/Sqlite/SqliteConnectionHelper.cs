using System;
using System.Data;
using Microsoft.Data.Sqlite;

namespace DtPipe.Adapters.Sqlite;

public static class SqliteConnectionHelper
{
    /// <summary>
    /// Interrupts the statement <paramref name="connection"/> runs, from another thread. SQLite runs in the process and
    /// its driver neither watches a token nor does anything of a command's cancel.
    /// </summary>
    internal static void Interrupt(IDbConnection? connection)
    {
        if (connection is SqliteConnection { Handle: { } handle }) SQLitePCL.raw.sqlite3_interrupt(handle);
    }

    public static bool CanHandle(string connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString)) return false;



        // Heuristics for file extensions
        return connectionString.EndsWith(".sqlite", StringComparison.OrdinalIgnoreCase)
               || connectionString.EndsWith(".sqlite3", StringComparison.OrdinalIgnoreCase);
    }

    public static string GetConnectionString(string original)
    {
        return original;

    }

    public static string ToDataSourceConnectionString(string pathOrConnectionString)
    {
        var path = GetConnectionString(pathOrConnectionString);

        if (path.Contains("Data Source=", StringComparison.OrdinalIgnoreCase))
        {
            return path;
        }

        return $"Data Source={path}";
    }
}
