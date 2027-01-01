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

    /// <summary><paramref name="pathOrConnectionString"/> as a connection string: the path of a file becomes its data source.</summary>
    public static string ToDataSourceConnectionString(string pathOrConnectionString)
        => pathOrConnectionString.Contains("Data Source=", StringComparison.OrdinalIgnoreCase) ? pathOrConnectionString : $"Data Source={pathOrConnectionString}";
}
