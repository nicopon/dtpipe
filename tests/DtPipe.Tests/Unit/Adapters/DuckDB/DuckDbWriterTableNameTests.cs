using Apache.Arrow;
using AwesomeAssertions;
using DtPipe.Adapters.DuckDB;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Validation;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.DuckDB;

/// <summary>
/// <c>--table</c> names the table DuckDB finds under that name, up to <c>catalog.schema.table</c>: what inspects it, creates
/// it, empties it, migrates it and fills it reach that one, and a table of the same name elsewhere is neither read nor touched.
/// </summary>
public sealed class DuckDbWriterTableNameTests : IDisposable
{
    private static readonly PipeColumnInfo[] Columns = [new("id", typeof(int), false), new("v", typeof(string), true)];

    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-duck-name-").FullName;
    private readonly string _attach;

    public DuckDbWriterTableNameTests()
    {
        _attach = $"ATTACH '{Path.Combine(_dir, "lake.duckdb")}' AS lake";
        // The homonym of the main database has another key and another shape: borrowed, either shows.
        Execute("""
            CREATE TABLE lake.target (id INTEGER, v VARCHAR, w INTEGER, PRIMARY KEY (w, id));
            INSERT INTO lake.target VALUES (1, 'old', 0);
            CREATE TABLE target (v VARCHAR PRIMARY KEY, other DATE);
            INSERT INTO target VALUES ('untouched', NULL);
            """);
    }

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData("lake.main.target")]
    [InlineData("lake.target")]
    [InlineData("LAKE.\"Main\".target")]
    public async Task The_Inspection_Reads_The_Table_Of_The_Attached_Catalog_Alone(string table)
    {
        await using var writer = Writer(table, DuckDbWriteStrategy.Append);

        var target = await ((ISchemaInspector)writer).InspectTargetAsync();

        target!.Exists.Should().BeTrue();
        target.Columns.Select(c => c.Name).Should().Equal("id", "v", "w");
        target.PrimaryKeyColumns.Should().Equal("w", "id");
        target.RowCount.Should().Be(1);
    }

    [Theory]
    [InlineData(DuckDbWriteStrategy.Append, "new,old,w")]
    [InlineData(DuckDbWriteStrategy.Recreate, "new")]
    [InlineData(DuckDbWriteStrategy.Truncate, "new,w")]
    [InlineData(DuckDbWriteStrategy.DeleteThenInsert, "new,w")]
    [InlineData(DuckDbWriteStrategy.Upsert, "new,old,w")]
    [InlineData(DuckDbWriteStrategy.Ignore, "new,old,w")]
    public async Task A_Strategy_Reaches_The_Table_Of_The_Attached_Catalog(DuckDbWriteStrategy strategy, string expected)
    {
        // No key column of the source is missing from the target's key, so Upsert and Ignore find theirs.
        Execute("ALTER TABLE lake.target RENAME TO former; CREATE TABLE lake.target (id INTEGER PRIMARY KEY, v VARCHAR, w INTEGER); INSERT INTO lake.target VALUES (1, 'old', 0)");

        await Run("lake.main.target", strategy);

        Text("SELECT string_agg(x, ',' ORDER BY x) FROM (SELECT v AS x FROM lake.target UNION ALL "
           + "SELECT column_name FROM duckdb_columns() WHERE database_name = 'lake' AND table_name = 'target' AND column_name = 'w')").Should().Be(expected);
        MainHoldsItsHomonymAlone();
    }

    [Theory]
    [InlineData("lake.main.fresh", "lake.main.fresh")]
    [InlineData("lake.fresh", "lake.main.fresh")]
    [InlineData("lake.main.\"a.b\"", "lake.main.a.b")]
    public async Task A_Missing_Table_Is_Created_Where_Its_Name_Says(string table, string created)
    {
        await Run(table, DuckDbWriteStrategy.Append);

        Text("SELECT database_name || '.' || schema_name || '.' || table_name || ':' || estimated_size FROM duckdb_tables() WHERE column_count = 2 AND database_name = 'lake'")
            .Should().Be(created + ":1");
        MainHoldsItsHomonymAlone();
    }

    [Fact]
    public async Task A_Missing_Column_Is_Added_To_The_Table_Of_The_Attached_Catalog()
    {
        PipeColumnInfo[] columns = [.. Columns, new("extra", typeof(int), true)];
        await using (var writer = Writer("lake.main.target", DuckDbWriteStrategy.Append))
        {
            var target = await ((ISchemaInspector)writer).InspectTargetAsync();
            await ((ISchemaMigrator)writer).MigrateSchemaAsync(SchemaCompatibilityAnalyzer.Analyze(columns, target, null), CancellationToken.None);
        }

        Text("SELECT string_agg(database_name, ',') FROM duckdb_columns() WHERE column_name = 'extra'").Should().Be("lake");
    }

    [Fact]
    public async Task A_Name_Without_A_Catalog_Is_Not_Found_In_An_Attached_One()
    {
        Execute("CREATE TABLE lake.elsewhere (z DATE)");

        await Run("elsewhere", DuckDbWriteStrategy.Append);

        Text("SELECT string_agg(database_name || ':' || estimated_size, ',' ORDER BY database_name) FROM duckdb_tables() WHERE table_name = 'elsewhere'")
            .Should().Be("lake:0,target:1");
    }

    [Theory]
    [InlineData("nocat.main.t", "*nocat*does not exist*")]
    [InlineData("a.b.c.d", "*a.b.c.d*catalog.schema.table*")]
    [InlineData("lake..t", "*lake..t*catalog.schema.table*")]
    [InlineData("lake.\"t", "*catalog.schema.table*")]
    public async Task A_Name_That_Reaches_No_Catalog_Is_Refused_And_Creates_Nothing(string table, string message)
    {
        var run = () => Run(table, DuckDbWriteStrategy.Append);

        (await run.Should().ThrowAsync<InvalidOperationException>()).WithMessage(message);
        MainHoldsItsHomonymAlone();
    }

    [Fact]
    public async Task A_Name_That_Is_Both_A_Catalog_And_A_Schema_Is_Refused_As_DuckDB_Refuses_It()
    {
        Execute("CREATE SCHEMA target.lake; CREATE TABLE target.lake.target (id INTEGER, v VARCHAR)");

        var run = () => Run("lake.target", DuckDbWriteStrategy.Append);

        (await run.Should().ThrowAsync<InvalidOperationException>()).WithMessage("*Ambiguous reference to catalog or schema*");

        // A sample initialises no writer: it learns of the refusal from the gate.
        await using var writer = Writer("lake.target", DuckDbWriteStrategy.Append);
        (await ((ITargetGate)writer).RefuseAgainstTargetAsync(ArrowSchemaFactory.Create(Columns)))
            .Should().ContainSingle().Which.Reason.Should().Contain("Ambiguous reference to catalog or schema");
    }

    private void MainHoldsItsHomonymAlone()
    {
        Text("SELECT string_agg(table_name, ',') FROM duckdb_tables() WHERE database_name = 'target'").Should().Be("target");
        Text("SELECT string_agg(v, ',') FROM target.main.target").Should().Be("untouched");
    }

    private async Task Run(string table, DuckDbWriteStrategy strategy)
    {
        await using var writer = Writer(table, strategy);
        await writer.InitializeAsync(Columns);
        await writer.WriteRecordBatchAsync(new RecordBatch(ArrowSchemaFactory.Create(Columns),
            [new Int32Array.Builder().Append(2).Build(), new StringArray.Builder().Append("new").Build()], 1));
        await writer.CompleteAsync();
    }

    private DuckDbDataWriter Writer(string table, DuckDbWriteStrategy strategy) => new(ConnectionString,
        new DuckDbWriterOptions { Table = table, Strategy = strategy, InitSql = _attach },
        NullLogger<DuckDbDataWriter>.Instance, DuckDbTypeConverter.Instance);

    private string ConnectionString => $"Data Source={Path.Combine(_dir, "target.duckdb")}";

    private void Execute(string sql) => Text(sql);

    private string? Text(string sql)
    {
        using var connection = new DuckDBConnection(ConnectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = _attach;
        command.ExecuteNonQuery();
        command.CommandText = sql;
        return command.ExecuteScalar()?.ToString();
    }
}
