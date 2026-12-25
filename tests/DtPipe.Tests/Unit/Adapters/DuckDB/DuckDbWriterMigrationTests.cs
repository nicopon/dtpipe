using AwesomeAssertions;
using DtPipe.Adapters.DuckDB;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Validation;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.DuckDB;

/// <summary>
/// The engine inspects and migrates a target before it initialises the writer, so both name the table <c>--table</c>
/// does, qualified or not. Read as an unknown name, a qualified one looks absent and the new column is dropped in code 0.
/// </summary>
public sealed class DuckDbWriterMigrationTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-duck-migrate-").FullName;
    private readonly string _connectionString;

    public DuckDbWriterMigrationTests()
    {
        _connectionString = $"Data Source={Path.Combine(_dir, "target.duckdb")}";
        Execute("CREATE TABLE target (id BIGINT)");
    }

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData("target")]
    [InlineData("main.target")]
    public async Task A_Missing_Column_Is_Added_Before_The_Writer_Is_Initialised(string table)
    {
        PipeColumnInfo[] columns = [new("id", typeof(long), false), new("v", typeof(int), true)];
        await using var writer = new DuckDbDataWriter(_connectionString, new DuckDbWriterOptions { Table = table },
            NullLogger<DuckDbDataWriter>.Instance, DuckDbTypeConverter.Instance);

        var target = await ((ISchemaInspector)writer).InspectTargetAsync();
        target!.Exists.Should().BeTrue();
        await ((ISchemaMigrator)writer).MigrateSchemaAsync(SchemaCompatibilityAnalyzer.Analyze(columns, target, null), CancellationToken.None);

        Scalar("SELECT count(*) FROM information_schema.columns WHERE table_name = 'target' AND column_name = 'v'").Should().Be(1);
    }

    private void Execute(string sql)
    {
        using var connection = new DuckDBConnection(_connectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private long Scalar(string sql)
    {
        using var connection = new DuckDBConnection(_connectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return Convert.ToInt64(command.ExecuteScalar());
    }
}
