using System.Data.Common;
using DtPipe.Adapters.MySql;
using DtPipe.Adapters.Oracle;
using DtPipe.Adapters.PostgreSQL;
using DtPipe.Adapters.SqlServer;
using DtPipe.Core.Abstractions;
using DtPipe.Tests.Unit.Conformance;
using Microsoft.Data.SqlClient;
using MySqlConnector;
using Npgsql;
using Oracle.ManagedDataAccess.Client;
using Xunit;

namespace DtPipe.Tests.Integration.Conformance;

/// <summary>
/// The server half of <see cref="SourceSchemaTests"/>: the schema a server's reader publishes once open is the one of
/// its batches and of an empty result, and a column an outer join gives nulls in is nullable. Played by
/// <c>validate_type_conformance.sh</c>.
/// </summary>
[Collection("console-serial")]
public sealed class ServerSourceSchemaTests
{
    private const string Table = "source_schema_rows";

    /// <param name="server">The server whose reader is asked.</param>
    /// <param name="saysNotNull">Whether the driver says of a result's column that it is never null: Npgsql says nothing.</param>
    [Theory]
    [InlineData("pg", false)]
    [InlineData("mysql", true)]
    [InlineData("mssql", true)]
    [InlineData("ora", true)]
    public async Task A_Server_Publishes_The_Schema_Of_Its_Batches_Rows_Or_None(string server, bool saysNotNull)
    {
        var connection = ComponentSelector.Select(Endpoint(server), server).Cleaned;
        await CreateTableAsync(server, connection);

        var (table, _) = await HoldsAsync(server, connection, $"SELECT id, v FROM {Table}", " WHERE 1 = 0");
        Assert.Equal(saysNotNull ? 2 : 0, table.Split("\"nullable\":false").Length - 1);

        // The last row has no match: v, declared NOT NULL, holds a NULL.
        await HoldsAsync(server, connection, $"SELECT a.id, b.v FROM {Table} a LEFT JOIN {Table} b ON b.id = a.id + 1", " WHERE 1 = 0");
    }

    /// <summary>The query a server answers with columns it does not name, and their ranks. PostgreSQL and Oracle name every column.</summary>
    [Theory]
    [InlineData("mysql", "SELECT 1, ''", "2")]
    [InlineData("mssql", "SELECT COUNT(*), 1 AS one, 'a' FROM sys.objects", "1, 3")]
    public async Task A_Column_A_Server_Leaves_Unnamed_Is_Refused_At_Open(string server, string query, string ranks)
    {
        await using var reader = Open(server, ComponentSelector.Select(Endpoint(server), server).Cleaned, query);
        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => reader.OpenAsync());
        Assert.Contains($" {ranks} ", refusal.Message);
        Assert.Contains(" AS ", refusal.Message);
    }

    private static async Task<(string Schema, long Rows)> HoldsAsync(string server, string connection, string query, string none)
    {
        var held = await SourceSchema.HeldAsync(Open(server, connection, query));
        Assert.Equal(3, held.Rows);

        var empty = await SourceSchema.HeldAsync(Open(server, connection, query + none));
        Assert.Equal(0, empty.Rows);
        Assert.Equal(held.Schema, empty.Schema);
        return held;
    }

    private static IStreamReader Open(string server, string connection, string query) => server switch
    {
        "pg" => new PostgreSqlReader(connection, query),
        "mysql" => new MySqlReader(connection, query),
        "mssql" => new SqlServerReader(connection, query, new SqlServerReaderOptions()),
        "ora" => new OracleReader(connection, query, new OracleReaderOptions()),
        _ => throw new ArgumentOutOfRangeException(nameof(server)),
    };

    // By each driver: a table a writer creates declares no column NOT NULL.
    private static async Task CreateTableAsync(string server, string connectionString)
    {
        await using DbConnection connection = server switch
        {
            "pg" => new NpgsqlConnection(connectionString),
            "mysql" => new MySqlConnection(connectionString),
            "mssql" => new SqlConnection(connectionString),
            "ora" => new OracleConnection(connectionString),
            _ => throw new ArgumentOutOfRangeException(nameof(server)),
        };
        await connection.OpenAsync();
        foreach (var sql in new[]
        {
            $"DROP TABLE IF EXISTS {Table}",
            $"CREATE TABLE {Table} (id INTEGER NOT NULL, v INTEGER NOT NULL)",
            $"INSERT INTO {Table} (id, v) VALUES (1, 1), (2, 2), (3, 3)",
        })
        {
            await using var command = connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
        }
    }

    private static string Endpoint(string server)
    {
        var endpoint = Environment.GetEnvironmentVariable("DTPIPE_CONFORMANCE_" + server.ToUpperInvariant());
        if (string.IsNullOrEmpty(endpoint)) Assert.Skip("Played by validate_type_conformance.sh.");
        return endpoint;
    }
}
