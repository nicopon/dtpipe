using System.Data.Common;

namespace DtPipe.Adapters.Common;

/// <summary>
/// The time a server's statement may stay without an answer: the limit the run gives, else the one the connection string
/// sets, else none. A driver left to its own default (30 seconds) ends a read that sorts a large table before its first
/// row, and a DELETE, a merge or a COPY of many rows.
/// </summary>
internal static class StatementTimeLimit
{
    /// <summary>
    /// The connection string whose commands take that limit, <paramref name="keyword"/> being the driver's name for it.
    /// </summary>
    public static string ApplyTo(DbConnectionStringBuilder connection, string keyword, int seconds = 0)
    {
        if (seconds > 0 || !connection.ShouldSerialize(keyword)) connection[keyword] = seconds;
        return connection.ConnectionString;
    }
}
