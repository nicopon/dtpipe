using Apache.Arrow;
using Apache.Arrow.Ipc;
using DeltaLake;
using DtPipe.Adapters.Arrow;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.Delta;
using DtPipe.Adapters.DuckDB;
using DtPipe.Adapters.Generate;
using DtPipe.Adapters.Iceberg;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.Parquet;
using DtPipe.Adapters.Sqlite;
using DtPipe.Adapters.Xml;
using DtPipe.Cli.Infrastructure;
using DtPipe.Contracts;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Models;
using DtPipe.Sessions;
using DtPipe.Tests.Helpers;
using DtPipe.Tests.Unit.Adapters.Iceberg;
using Microsoft.Data.Sqlite;
using Xunit;

namespace DtPipe.Tests.Unit.Conformance;

/// <summary>What a source publishes once open, held against the batches it hands over.</summary>
internal static class SourceSchema
{
    /// <summary>
    /// The schema <paramref name="source"/> publishes, spelled as a contract spells it, and the rows read under it. Each
    /// batch carries that schema, and a column that holds a NULL is nullable in it.
    /// </summary>
    public static async Task<(string Schema, long Rows)> HeldAsync(IStreamReader source)
    {
        await using var reader = source;
        await reader.OpenAsync();
        var published = Spell(reader.Schema!);
        Assert.Equal(published, Spell(ArrowSchemaFactory.Create(reader.Columns!)));

        var rows = 0L;
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch)
            {
                Assert.Equal(published, Spell(batch.Schema));
                for (var i = 0; i < batch.ColumnCount; i++)
                    Assert.True(batch.Column(i).NullCount == 0 || batch.Schema.GetFieldByIndex(i).IsNullable,
                        $"Column '{batch.Schema.GetFieldByIndex(i).Name}' holds a NULL and is published as never null.");
                rows += batch.Length;
            }
        }
        return (published, rows);
    }

    private static string Spell(Schema schema) => ArrowSchemaSerializer.SerializeCompact(schema);
}

/// <summary>
/// A source publishes, once open, the schema of every batch it hands over, and the same one when it holds no row, so a
/// contract taken over an empty source is the one taken over its rows. <c>ServerSourceSchemaTests</c> holds the readers
/// that need a server.
/// </summary>
[Collection(SessionStateCollection.Name)]
public sealed class SourceSchemaTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dtpipe-source-schema-" + Guid.NewGuid().ToString("N"));

    private readonly string? _savedState = Environment.GetEnvironmentVariable(UserStatePaths.RootEnvironmentVariable);

    public SourceSchemaTests()
    {
        Directory.CreateDirectory(_dir);
        Environment.SetEnvironmentVariable(UserStatePaths.RootEnvironmentVariable, Path.Combine(_dir, "state"));
    }

    public void Dispose()
    {
        Environment.SetEnvironmentVariable(UserStatePaths.RootEnvironmentVariable, _savedState);
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private const string Scalars = "7 AS id, 'x' AS v, 1.5::DECIMAL(10,2) AS d, DATE '2024-01-02' AS day, TIMESTAMPTZ '2024-01-02 03:04:05+00' AS at, [1, 2] AS l";
    private const string Nested = Scalars + ", uuid() AS u, 'a'::ENUM('a', 'b') AS e, {'a': 1, 'b': ['p']} AS s, MAP {'k': 1} AS m";

    private const string Tables = """
        CREATE TABLE a(id INTEGER NOT NULL, v VARCHAR(10) NOT NULL, n DOUBLE); INSERT INTO a VALUES (1, 'x', 1.5), (2, 'y', NULL);
        CREATE TABLE b(id INTEGER NOT NULL, v VARCHAR(10) NOT NULL); INSERT INTO b VALUES (1, 'z');
        CREATE TABLE c(id INTEGER, t TEXT, r REAL, d DECIMAL(10,2), b BOOLEAN, day DATE); INSERT INTO c VALUES (1, 'x', 1.5, 2.25, 1, '2024-01-02');
        """;
    private const string OuterJoin = "SELECT a.id, b.v FROM a LEFT JOIN b ON b.id = a.id";

    /// <summary>
    /// A reader, how it is asked, and the source it opens: with rows, or with none. A text whose types come from its
    /// rows alone has no empty form to compare.
    /// </summary>
    private static readonly (string Reader, string Case, bool HasEmpty, Func<SourceSchemaTests, bool, IStreamReader> Open)[] Sources =
    [
        ("duck", "nested", true, (_, rows) => Duck($"SELECT {Nested}{Where(rows)}")),
        ("duck", "table", true, (_, rows) => Duck($"SELECT * FROM a{Where(rows)}")),
        ("duck", "outer join", true, (_, rows) => Duck(OuterJoin + Where(rows))),
        ("sqlite", "table", true, (t, rows) => t.Sqlite($"SELECT * FROM a{Where(rows)}")),
        ("sqlite", "outer join", true, (t, rows) => t.Sqlite(OuterJoin + Where(rows))),
        ("parquet", "nested", true, (t, rows) => new ParquetStreamReader(t.Parquet(Nested, rows))),
        ("parquet", "glob", true, (t, rows) => Glob(p => new ParquetStreamReader(p), t.Parquet(Nested, rows: false), t.Parquet(Nested, rows))),
        ("arrow", "file", true, (t, rows) => new ArrowAdapterStreamReader(t.Arrow(rows, file: true), new ArrowReaderOptions())),
        ("arrow", "stream", true, (t, rows) => new ArrowAdapterStreamReader(t.Arrow(rows, file: false), new ArrowReaderOptions())),
        ("csv", "declared", true, (t, rows) => t.Csv(rows)),
        ("csv", "glob", true, (t, rows) => Glob(p => new CsvStreamReader(p, CsvOptions), t.CsvFile(rows: false), t.CsvFile(rows))),
        ("jsonl", "declared", true, (t, rows) => t.Jsonl(rows, new JsonLReaderOptions { ColumnTypes = "id:int32,v:string,d:decimal" })),
        ("jsonl", "inferred", false, (t, rows) => t.Jsonl(rows, new JsonLReaderOptions { AutoColumnTypes = true })),
        ("xml", "declared", true, (t, rows) => t.Xml(rows, new XmlReaderOptions { Path = "/rows/r", ColumnTypes = "id:int32,v:string,d:decimal" })),
        ("xml", "inferred", false, (t, rows) => t.Xml(rows, new XmlReaderOptions { Path = "/rows/r", AutoColumnTypes = true })),
        ("generate", "", true, (_, rows) => new GenerateReader(rows ? "3" : "0", "", new GenerateReaderOptions())),
        ("delta", "", true, (t, rows) => t.Delta(rows)),
        ("iceberg", "", true, (t, rows) => t.Iceberg(rows)),
        ("checkpoint", "", false, (t, _) => t.Checkpoint()),
    ];

    /// <summary>The readers whose schema is held elsewhere: by a server, by the file reader of the format they fetch, or by the branch they relay.</summary>
    private static readonly string[] Elsewhere = ["pg", "mysql", "mssql", "ora", "s3", "azure", "arrow-memory"];

    public static TheoryData<string, string> Cases()
    {
        var cases = new TheoryData<string, string>();
        foreach (var (reader, name, _, _) in Sources) cases.Add(reader, name);
        return cases;
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task A_Source_Publishes_The_Schema_Of_Its_Batches_Rows_Or_None(string reader, string @case)
    {
        var (_, _, hasEmpty, open) = Sources.Single(s => s.Reader == reader && s.Case == @case);

        var (schema, rows) = await SourceSchema.HeldAsync(open(this, true));
        Assert.True(rows > 0);
        if (!hasEmpty) return;

        var (empty, none) = await SourceSchema.HeldAsync(open(this, false));
        Assert.Equal(0, none);
        Assert.Equal(schema, empty);
    }

    /// <summary>
    /// A source that reads a type off its rows publishes the column marked when it holds none, so its contract breaks neither
    /// when it is emptied nor when it is filled, and the contract its rows give carries no mark.
    /// </summary>
    [Theory]
    [InlineData("sqlite", "d", "b", "day", "n")]
    [InlineData("csv", "id", "v", "d")]
    public async Task A_Type_Read_Off_The_Rows_Is_Told_Apart_When_There_Is_None(string reader, params string[] unseen)
    {
        var (filled, empty) = (await PublishedAsync(rows: true), await PublishedAsync(rows: false));

        Assert.DoesNotContain(filled.FieldsList, PipeColumnInfo.IsTypeUnseen);
        Assert.Equal(unseen, empty.FieldsList.Where(PipeColumnInfo.IsTypeUnseen).Select(f => f.Name));
        Assert.Empty(ContractDiff.Compare(filled, empty));
        Assert.Empty(ContractDiff.Compare(empty, filled));

        async Task<Schema> PublishedAsync(bool rows)
        {
            await using IStreamReader source = reader == "sqlite"
                ? Sqlite($"SELECT id, t, r, d, b, day, count(*) OVER () AS n FROM c{Where(rows)}")
                : new CsvStreamReader(CsvFile(rows), new CsvReaderOptions { AutoColumnTypes = true });
            await source.OpenAsync();
            return source.Schema!;
        }
    }

    /// <summary>A schema taken off an empty source declares no type for the cells of a file that has rows since.</summary>
    [Fact]
    public async Task A_Text_Reader_Handed_A_Type_No_Row_Gave_Reads_It_Off_Its_Rows()
    {
        await using var empty = new CsvStreamReader(CsvFile(rows: false), new CsvReaderOptions { AutoColumnTypes = true });
        await empty.OpenAsync();

        await using var filled = new CsvStreamReader(CsvFile(rows: true),
            new CsvReaderOptions { AutoColumnTypes = true, Schema = ArrowSchemaSerializer.SerializeCompact(empty.Schema!) });
        await filled.OpenAsync();

        Assert.Equal(typeof(int), filled.Columns![0].ClrType);
    }

    [Theory]
    [InlineData("SELECT id, v AS \"\", 1 AS \"\" FROM a", "columns 2, 3 ")]
    [InlineData("SELECT v AS \"\", id FROM a", "column 1 ")]
    public async Task A_Column_With_No_Name_Is_Refused_At_Open(string query, string ranks)
    {
        await using var reader = Sqlite(query);
        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => reader.OpenAsync());
        Assert.Contains(ranks, refusal.Message);
        Assert.Contains(" AS ", refusal.Message);
    }

    [Fact]
    public void Every_Reader_Has_A_Case()
    {
        var readers = ComponentCatalog.Discover(typeof(CsvReaderDescriptor).Assembly).Readers.Select(r => r.ComponentName).Append("checkpoint");
        Assert.Equal(readers.Order(StringComparer.Ordinal), Sources.Select(s => s.Reader).Distinct().Concat(Elsewhere).Order(StringComparer.Ordinal));
    }

    private static string Where(bool rows) => rows ? "" : " WHERE 1 = 0";

    private static DuckDataSourceReader Duck(string query)
        => new("Data Source=:memory:", query, new DuckDbReaderOptions { InitSql = Tables });

    private static ConcatenatedStreamReader Glob(Func<string, IStreamReader> open, params string[] paths) => new(paths, open);

    private string NewPath(string extension) => Path.Combine(_dir, Guid.NewGuid().ToString("N") + extension);

    private SqliteReader Sqlite(string query)
    {
        var path = NewPath(".db");
        using (var connection = new SqliteConnection($"Data Source={path};Pooling=False"))
        using (var command = connection.CreateCommand())
        {
            connection.Open();
            command.CommandText = Tables;
            command.ExecuteNonQuery();
        }
        return new SqliteReader($"Data Source={path}", query);
    }

    /// <summary>The row DuckDB gives for <paramref name="select"/>, its first column published as never null.</summary>
    private static async Task<RecordBatch> RowAsync(string select)
    {
        await using var reader = new DuckDataSourceReader("Data Source=:memory:", $"SELECT {select}", new DuckDbReaderOptions());
        await reader.OpenAsync();
        var batches = new List<RecordBatch>();
        await foreach (var batch in reader.ReadRecordBatchesAsync()) batches.Add(batch);
        var row = Assert.Single(batches);
        var id = row.Schema.GetFieldByIndex(0);
        return new RecordBatch(new Schema([new Field(id.Name, id.DataType, nullable: false), .. row.Schema.FieldsList.Skip(1)], null), row.Arrays, row.Length);
    }

    private string Parquet(string select, bool rows)
    {
        var path = NewPath(".parquet");
        WriteAsync().GetAwaiter().GetResult();
        return path;

        async Task WriteAsync()
        {
            using var row = await RowAsync(select);
            await ParquetFixtures.FromEngineeredWoodAsync(path, rows ? row : row.Slice(0, 0));
        }
    }

    private string Arrow(bool rows, bool file)
    {
        var path = NewPath(file ? ".arrow" : ".arrows");
        using var row = RowAsync(Nested).GetAwaiter().GetResult();
        using var stream = File.Create(path);
        using var writer = file ? new ArrowFileWriter(stream, row.Schema) : new ArrowStreamWriter(stream, row.Schema);
        writer.WriteStart();
        if (rows) writer.WriteRecordBatch(row);
        writer.WriteEnd();
        return path;
    }

    private static CsvReaderOptions CsvOptions => new() { ColumnTypes = "id:int32,d:decimal" };

    private CsvStreamReader Csv(bool rows) => new(CsvFile(rows), CsvOptions);

    private string CsvFile(bool rows)
    {
        var path = NewPath(".csv");
        File.WriteAllText(path, "id,v,d\n" + (rows ? "1,x,1.5\n,,\n" : ""));
        return path;
    }

    private JsonLStreamReader Jsonl(bool rows, JsonLReaderOptions options)
    {
        var path = NewPath(".jsonl");
        File.WriteAllText(path, rows ? "{\"id\":1,\"v\":\"x\",\"d\":1.5,\"s\":{\"a\":1}}\n{\"id\":2,\"s\":null}\n" : "");
        return new JsonLStreamReader(path, options);
    }

    private XmlStreamReader Xml(bool rows, XmlReaderOptions options)
    {
        var path = NewPath(".xml");
        File.WriteAllText(path, $"<rows>{(rows ? "<r><id>1</id><v>x</v><d>1.5</d><s><a>1</a></s></r><r><id>2</id></r>" : "")}</rows>");
        return new XmlStreamReader(path, options);
    }

    private DeltaStreamReader Delta(bool rows)
    {
        var table = NewPath("");
        WriteAsync(new DeltaDataWriter(new LocalDeltaStore(table), new DeltaWriterOptions()), rows).GetAwaiter().GetResult();
        return new DeltaStreamReader(new LocalDeltaStore(table), null);
    }

    private IcebergStreamReader Iceberg(bool rows)
    {
        var lake = NewPath("");
        WriteAsync(IcebergTestTables.Writer(lake, "c.t", IcebergWriteStrategy.Append), rows).GetAwaiter().GetResult();
        return new IcebergStreamReader(IcebergTestTables.Open(lake, "c.t"), null);
    }

    private static async Task WriteAsync(IDataWriter writer, bool rows)
    {
        var row = await RowAsync(Scalars);
        await using (writer)
        {
            await writer.InitializeAsync(ArrowSchemaFactory.ToPipeColumns(row.Schema));
            if (rows) await writer.WriteRecordBatchAsync(row);
            await writer.CompleteAsync();
        }
    }

    private CheckpointStreamReader Checkpoint()
    {
        var store = new CheckpointStore(SessionStore.Resolve(null, _dir));
        store.WriteAsync("stage", One()).GetAwaiter().GetResult();
        return new CheckpointStreamReader(store, "stage");

        static async IAsyncEnumerable<RecordBatch> One()
        {
            yield return await RowAsync(Nested);
        }
    }
}
