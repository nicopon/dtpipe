using System.Data.Common;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using AwesomeAssertions;
using DtPipe.Adapters.DuckDB;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.Sqlite;
using DtPipe.Adapters.Xml;
using DtPipe.Cli.Infrastructure;
using DtPipe.Configuration;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Engine;
using DtPipe.Services;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Engine;

/// <summary>
/// A scan's bound (<c>--limit</c>, <c>--dry-run N</c>) handed to a source: by the engine to the reader
/// factory, by the factory to the reader's batch size and to a SQL source's statement, by the reader to
/// its source.
/// </summary>
public sealed class ScanPushdownEngineTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"dtpipe-pushdown-{Guid.NewGuid():N}");

    public ScanPushdownEngineTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { if (Directory.Exists(_dir)) Directory.Delete(_dir, recursive: true); } catch { }
    }

    // ── Test doubles ────────────────────────────────────────────────────────

    private sealed class StubOptions : IOptionSet
    {
        public static string Prefix => "stub";
        public static string DisplayName => "Stub";
    }

    private sealed class ConfigurableCountingReader : IColumnarStreamReader, IBatchSizeConfigurable
    {
        private readonly int _totalRows;
        private readonly Schema _schema = new Schema.Builder()
            .Field(f => f.Name("id").DataType(Int32Type.Default).Nullable(false))
            .Build();

        public int BatchSize { get; set; } = PipelineOptions.DefaultBatchSize;
        public long MaxBatchBytes { get; set; }
        public int? ObservedBatchSizeAtOpen { get; private set; }

        public ConfigurableCountingReader(int totalRows) => _totalRows = totalRows;

        public IReadOnlyList<PipeColumnInfo>? Columns => [new("id", typeof(int), false)];
        public Schema? Schema => _schema;

        public Task OpenAsync(CancellationToken ct = default)
        {
            ObservedBatchSizeAtOpen = BatchSize;
            return Task.CompletedTask;
        }

        public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync([EnumeratorCancellation] CancellationToken ct = default)
        {
            int sent = 0;
            while (sent < _totalRows)
            {
                int take = Math.Min(Math.Max(1, BatchSize), _totalRows - sent);
                var arr = new Int32Array.Builder().AppendRange(Enumerable.Range(sent, take)).Build();
                sent += take;
                yield return new RecordBatch(_schema, [arr], take);
                await Task.Yield();
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <summary>A file reader that ignores its location and counts the rows it was given.</summary>
    private sealed class CountingReaderDescriptor : IProviderDescriptor<IStreamReader>
    {
        public List<ConfigurableCountingReader> Created { get; } = [];
        public string ComponentName => "counting";
        public string Category => "Test";
        public Type OptionsType => typeof(StubOptions);
        public bool CanHandle(string connectionString) => false;
        public bool RequiresQuery => false;
        public bool YieldsColumnarOutput => true;

        public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
        {
            var reader = new ConfigurableCountingReader(10);
            Created.Add(reader);
            return reader;
        }
    }

    private sealed class CollectingWriter : IColumnarDataWriter
    {
        public long RowsWritten { get; private set; }
        public List<int> Values { get; } = [];
        public List<string> ColumnNames { get; } = [];
        public List<Type> ColumnTypes { get; } = [];

        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
        {
            ColumnNames.AddRange(columns.Select(c => c.Name));
            ColumnTypes.AddRange(columns.Select(c => c.ClrType));
            return ValueTask.CompletedTask;
        }

        public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
        {
            RowsWritten += batch.Length;
            if (batch.Column(0) is Int32Array ints)
            {
                for (int i = 0; i < ints.Length; i++)
                    Values.Add(ints.GetValue(i)!.Value);
            }
            else if (batch.Column(0) is Int64Array longs)
            {
                for (int i = 0; i < longs.Length; i++)
                    Values.Add((int)longs.GetValue(i)!.Value);
            }
            batch.Dispose();
            return ValueTask.CompletedTask;
        }

        public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static ExportRunServices CreateRunServices()
    {
        var observer = new Mock<IExportObserver>();
        var progress = new Mock<IExportProgress>();
        progress.Setup(p => p.GetMetrics()).Returns(new ExportMetrics(DateTime.UtcNow, DateTime.UtcNow, 0, 0, 0, 0, new Dictionary<string, long>()));
        observer.Setup(o => o.CreateProgressReporter(It.IsAny<bool>(), It.IsAny<IReadOnlyList<(string Name, bool IsColumnar)>>(), It.IsAny<bool>(), It.IsAny<string?>(), It.IsAny<bool>()))
            .Returns(progress.Object);

        return new ExportRunServices(
            observer.Object,
            NullLogger.Instance,
            new HookExecutor(observer.Object, NullLogger<HookExecutor>.Instance),
            new MetricsService(observer.Object, NullLogger<MetricsService>.Instance),
            new SchemaValidationService(observer.Object, NullLogger<SchemaValidationService>.Instance),
            new PipelineExecutor([new DtPipe.Adapters.Infrastructure.Arrow.ArrowColumnarToRowBridgeFactory()], NullLogger<PipelineExecutor>.Instance),
            ChannelRegistry: null,
            Reports: null,
            Resolver: null);
    }

    private static IStreamReaderFactory BoundCapturingFactory(IStreamReader reader, bool isSource, List<ScanPushdown> handed)
    {
        var mock = new Mock<IStreamReaderFactory>();
        mock.Setup(f => f.ComponentName).Returns("stub");
        mock.Setup(f => f.OptionsType).Returns(typeof(StubOptions));
        mock.Setup(f => f.OptionTypesFor(It.IsAny<string?>())).Returns([typeof(StubOptions)]);
        mock.Setup(f => f.IsSource).Returns(isSource);
        mock.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(reader);
        mock.As<IBoundedReaderFactory>()
            .Setup(f => f.Create(It.IsAny<OptionsRegistry>(), It.IsAny<ScanPushdown>()))
            .Callback<OptionsRegistry, ScanPushdown>((_, pushdown) => handed.Add(pushdown))
            .Returns(reader);
        return mock.Object;
    }

    private static IDataWriterFactory CollectingWriterFactory(CollectingWriter writer)
    {
        var mock = new Mock<IDataWriterFactory>();
        mock.Setup(f => f.ComponentName).Returns("collect");
        mock.Setup(f => f.OptionsType).Returns(typeof(StubOptions));
        mock.Setup(f => f.OptionTypesFor(It.IsAny<string?>())).Returns([typeof(StubOptions)]);
        mock.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(writer);
        return mock.Object;
    }

    private static async Task<CollectingWriter> ReadAsync(string engine, string path, string query, int limit, double samplingRate = 1.0)
    {
        var registry = new OptionsRegistry();
        IProviderDescriptor<IStreamReader> descriptor;
        IQueryAwareOptions readerOptions;
        if (engine == "sqlite")
        {
            readerOptions = registry.Register(new SqliteReaderOptions { Query = query });
            descriptor = new SqliteReaderDescriptor();
        }
        else
        {
            readerOptions = registry.Register(new DuckDbReaderOptions { Query = query });
            descriptor = new DuckDbReaderDescriptor();
        }
        registry.Register(new ConnectionRoute(path, "out", null, null));
        var options = new PipelineOptions { Limit = limit, SamplingRate = samplingRate, SamplingSeed = 42, NoStats = true };
        registry.Register(options);

        var writer = new CollectingWriter();
        var factory = new CliStreamReaderFactory(descriptor, registry, new ServiceCollection().BuildServiceProvider());
        var state = new ExportRunState(
            CreateRunServices(), options, engine, "out", [],
            factory, CollectingWriterFactory(writer), registry, null, null, true, false);
        await state.RunAsync(CancellationToken.None);

        readerOptions.Query.Should().Be(query, "the bound reaches the reader explicitly, never through its options");
        return writer;
    }

    private static async Task CreateDatabaseAsync(string engine, string path, string script)
    {
        DbConnection connection = engine == "sqlite"
            ? new SqliteConnection($"Data Source={path}")
            : new DuckDB.NET.Data.DuckDBConnection($"Data Source={path}");
        await using (connection)
        {
            await connection.OpenAsync();
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = script;
            await cmd.ExecuteNonQueryAsync();
        }
    }

    // ── The engine hands a source its bound ─────────────────────────────────

    [Theory]
    [InlineData(15, 0, 1.0, true, 15)]
    [InlineData(0, 15, 1.0, true, 15)]
    [InlineData(15, 0, 0.5, true, null)]
    [InlineData(0, 15, 1.0, false, null)]
    public async Task The_Engine_Hands_A_Source_Its_Bound_And_Nothing_Else(int limit, int dryRun, double samplingRate, bool isSource, int? expected)
    {
        var handed = new List<ScanPushdown>();
        var options = new PipelineOptions { Limit = limit, DryRunCount = dryRun, SamplingRate = samplingRate, SamplingSeed = 42, BatchSize = 32_768, NoStats = true };
        var registry = new OptionsRegistry();
        registry.Register(options);
        var state = new ExportRunState(
            CreateRunServices(), options, "stub", "out", [],
            BoundCapturingFactory(new ConfigurableCountingReader(1000), isSource, handed),
            CollectingWriterFactory(new CollectingWriter()),
            registry, alias: null, resultsCollector: null, silenceInternal: true, outputIsStdio: false);

        await state.RunAsync(CancellationToken.None);

        handed.Should().ContainSingle().Which.Limit.Should().Be(expected);
        options.BatchSize.Should().Be(32_768, "the checkpoint key hashes the options, which the bound never changes");
    }

    // ── The factory bounds a reader's batches ───────────────────────────────

    [Fact]
    public async Task The_Factory_Bounds_The_Batches_Of_Every_Reader_A_Glob_Opens()
    {
        File.WriteAllText(Path.Combine(_dir, "a.part"), "");
        File.WriteAllText(Path.Combine(_dir, "b.part"), "");
        var descriptor = new CountingReaderDescriptor();
        var registry = new OptionsRegistry();
        registry.Register(new StubOptions());
        registry.Register(new ConnectionRoute(Path.Combine(_dir, "*.part"), "out", null, null));
        registry.Register(new PipelineOptions { BatchSize = 32_768 });
        var factory = new CliStreamReaderFactory(descriptor, registry, new ServiceCollection().BuildServiceProvider());

        await using (var bounded = factory.Create(registry, new ScanPushdown(3)))
        {
            await bounded.OpenAsync();
            await foreach (var batch in ((IColumnarStreamReader)bounded).ReadRecordBatchesAsync()) batch.Dispose();
        }
        descriptor.Created.Should().HaveCount(2).And.AllSatisfy(r => r.ObservedBatchSizeAtOpen.Should().Be(3));

        descriptor.Created.Clear();
        await using (var unbounded = factory.Create(registry, ScanPushdown.None))
        {
            await unbounded.OpenAsync();
        }
        descriptor.Created.Should().ContainSingle().Which.ObservedBatchSizeAtOpen.Should().Be(32_768);
    }

    [Fact]
    public async Task A_JsonL_Reader_Takes_A_Smaller_Batch_Size_Or_A_Byte_Bound_And_Never_Grows_Past_Its_Own()
    {
        var path = Path.Combine(_dir, "data.jsonl");
        File.WriteAllLines(path, Enumerable.Range(0, 30).Select(i => $"{{\"id\":{i}}}"));

        (await BatchLengthsAsync(new JsonLStreamReader(path, new JsonLReaderOptions()) { BatchSize = 5 }))
            .Should().Equal(5, 5, 5, 5, 5, 5);
        (await BatchLengthsAsync(new JsonLStreamReader(path, new JsonLReaderOptions()) { BatchSize = PipelineOptions.DefaultBatchSize }))
            .Should().Equal(30);
        (await BatchLengthsAsync(new JsonLStreamReader(path, new JsonLReaderOptions()) { MaxBatchBytes = 1 }))
            .Should().Equal(Enumerable.Repeat(1, 30));
    }

    [Fact]
    public async Task An_Xml_Reader_Takes_A_Smaller_Batch_Size_Or_A_Byte_Bound()
    {
        var path = Path.Combine(_dir, "data.xml");
        var rows = string.Concat(Enumerable.Range(0, 30).Select(i => $"<row><id>{i}</id></row>"));
        File.WriteAllText(path, $"<rows>{rows}</rows>");

        (await BatchLengthsAsync(new XmlStreamReader(path, new XmlReaderOptions { Path = "rows/row" }) { BatchSize = 5 }))
            .Should().Equal(5, 5, 5, 5, 5, 5);
        (await BatchLengthsAsync(new XmlStreamReader(path, new XmlReaderOptions { Path = "rows/row" }) { MaxBatchBytes = 1 }))
            .Should().Equal(Enumerable.Repeat(1, 30));
    }

    private static async Task<List<int>> BatchLengthsAsync(IColumnarStreamReader reader)
    {
        var lengths = new List<int>();
        await using (reader)
        {
            await reader.OpenAsync();
            await foreach (var batch in reader.ReadRecordBatchesAsync())
            {
                using (batch) lengths.Add(batch.Length);
            }
        }
        return lengths;
    }

    // ── A SQL source receives the bound in its statement ────────────────────

    [Fact]
    public async Task A_Sqlite_Query_Is_Read_Bounded_And_A_Sampled_Read_Is_Not()
    {
        var path = Path.Combine(_dir, "items.db");
        await CreateDatabaseAsync("sqlite", path,
            "CREATE TABLE items (id INTEGER); " + string.Concat(Enumerable.Range(1, 50).Select(i => $"INSERT INTO items VALUES ({i}); ")));

        var bounded = await ReadAsync("sqlite", path, "SELECT id FROM items ORDER BY id", limit: 5);
        bounded.Values.Should().Equal(1, 2, 3, 4, 5);

        // A sample rate keeps a fraction of what is read: bounding the read would leave fewer rows than the limit.
        var sampled = await ReadAsync("sqlite", path, "SELECT id FROM items ORDER BY id", limit: 5, samplingRate: 0.5);
        sampled.RowsWritten.Should().Be(5);
    }

    [Fact]
    public async Task A_DuckDb_Table_Is_Read_Bounded()
    {
        var path = Path.Combine(_dir, "events.duckdb");
        await CreateDatabaseAsync("duckdb", path, "CREATE TABLE events AS SELECT range AS id FROM range(1, 41);");

        var registry = new OptionsRegistry();
        registry.Register(new DuckDbReaderOptions { Query = "SELECT * FROM \"events\"" });
        registry.Register(new AutoBuiltSourceQuery { Table = "events", QuotedTable = "\"events\"", Query = "SELECT * FROM \"events\"" });
        registry.Register(new ConnectionRoute(path, "out", null, null));
        var options = new PipelineOptions { Limit = 7, NoStats = true };
        registry.Register(options);
        var writer = new CollectingWriter();
        var state = new ExportRunState(
            CreateRunServices(), options, "duck", "out", [],
            new CliStreamReaderFactory(new DuckDbReaderDescriptor(), registry, new ServiceCollection().BuildServiceProvider()),
            CollectingWriterFactory(writer), registry, null, null, true, false);

        await state.RunAsync(CancellationToken.None);

        writer.RowsWritten.Should().Be(7);
    }

    [Theory]
    [InlineData("sqlite")]
    [InlineData("duckdb")]
    public async Task A_Bounded_Read_Keeps_The_Columns_And_The_Order_Of_The_Unbounded_One(string engine)
    {
        // x is NULL in the rows the bound keeps: a type read off those rows would differ from the run's.
        const string query = "SELECT a.id, b.id, CASE WHEN a.id < 2 THEN a.id * 10 END AS x FROM a JOIN b ON a.id = b.id ORDER BY a.id DESC";
        var path = Path.Combine(_dir, engine == "sqlite" ? "joined.db" : "joined.duckdb");
        await CreateDatabaseAsync(engine, path, "CREATE TABLE a (id INTEGER); CREATE TABLE b (id INTEGER); "
            + "INSERT INTO a VALUES (1), (2), (3); INSERT INTO b VALUES (1), (2), (3);");

        var unbounded = await ReadAsync(engine, path, query, limit: 0);
        var bounded = await ReadAsync(engine, path, query, limit: 2);

        unbounded.ColumnNames.Should().Equal("id", "id", "x");
        bounded.ColumnNames.Should().Equal(unbounded.ColumnNames);
        bounded.ColumnTypes.Should().Equal(unbounded.ColumnTypes);
        bounded.Values.Should().Equal(unbounded.Values.Take(2));
    }

    [Theory]
    [InlineData("sqlite")]
    [InlineData("duckdb")]
    public async Task A_Source_Runs_The_Bounded_Statement_And_The_Query_As_Written_When_It_Refuses_That_One(string engine)
    {
        var path = Path.Combine(_dir, engine == "sqlite" ? "refused.db" : "refused.duckdb");
        await CreateDatabaseAsync(engine, path, "CREATE TABLE items (id INTEGER); INSERT INTO items VALUES (1), (2), (3);");
        const string query = "SELECT id FROM items ORDER BY id";
        IStatementReaderDescriptor descriptor = engine == "sqlite" ? new SqliteReaderDescriptor() : new DuckDbReaderDescriptor();
        object options = engine == "sqlite" ? new SqliteReaderOptions { Query = query } : new DuckDbReaderOptions { Query = query };
        var sp = new ServiceCollection().BuildServiceProvider();

        var bounded = descriptor.Dialect!.TryApplyPushdown(new SourceQuerySpec(query), new ScanPushdown(2))!;
        var accepting = (IColumnarStreamReader)descriptor.Create(path, options, new SourceStatement(query, bounded), sp);
        (await BatchLengthsAsync(accepting)).Sum().Should().Be(2);
        Accepted(accepting).Should().Be(bounded);

        var refusing = (IColumnarStreamReader)descriptor.Create(path, options, new SourceStatement(query, query + " LIMIT no_such_column"), sp);
        (await BatchLengthsAsync(refusing)).Sum().Should().Be(3);
        Accepted(refusing).Should().Be(query);
    }

    private static string Accepted(IStreamReader reader) => reader switch
    {
        DtPipe.Adapters.Common.AdoColumnarReader ado => ado.AcceptedStatement,
        DuckDataSourceReader duck => duck.AcceptedStatement,
        _ => throw new ArgumentException(reader.GetType().Name),
    };
}
