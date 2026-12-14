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
using DtPipe.Core.Infrastructure.Readers;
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

    private sealed class CollectingWriter : IColumnarDataWriter
    {
        public long RowsWritten { get; private set; }
        public List<int> Values { get; } = [];
        public List<string> ColumnNames { get; } = [];

        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
        {
            ColumnNames.AddRange(columns.Select(c => c.Name));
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

    private sealed class FallbackTestOptions : IOptionSet, IQueryAwareOptions
    {
        public static string Prefix => "fallback";
        public static string DisplayName => "Fallback";
        public string? Query { get; set; }
    }

    private sealed class FallbackDialect : ISqlDialect
    {
        public string Normalize(string identifier) => identifier;
        public string Quote(string identifier) => $"\"{identifier}\"";
        public bool NeedsQuoting(string identifier) => false;
        public string BuildStagingMerge(MergeSpec spec) => "";
        public string? TryApplyPushdown(SourceQuerySpec source, ScanPushdown pushdown)
            => pushdown.Limit is > 0 ? $"SELECT * FROM ({source.Query}\n) AS dtp_q LIMIT {pushdown.Limit.Value}" : null;
    }

    private sealed class FallbackReaderDescriptor : IProviderDescriptor<IStreamReader>, IHasSqlDialect
    {
        private readonly List<string> _seenQueries;
        private readonly int _totalRows;

        public FallbackReaderDescriptor(List<string> seenQueries, int totalRows)
        {
            _seenQueries = seenQueries;
            _totalRows = totalRows;
        }

        public string ComponentName => "fallback";
        public string Category => "Test";
        public Type OptionsType => typeof(FallbackTestOptions);
        public bool CanHandle(string connectionString) => false;
        public bool RequiresQuery => true;
        public bool YieldsColumnarOutput => true;
        public ISqlDialect Dialect => new FallbackDialect();

        public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
        {
            var q = ((FallbackTestOptions)options).Query!;
            _seenQueries.Add(q);
            return new FailOnWrappedOpenReader(q, _totalRows);
        }
    }

    private sealed class FailOnWrappedOpenReader : IColumnarStreamReader, IBatchSizeConfigurable
    {
        private readonly string _query;
        private readonly int _totalRows;
        private readonly Schema _schema = new Schema.Builder()
            .Field(f => f.Name("id").DataType(Int32Type.Default).Nullable(false))
            .Build();

        public int BatchSize { get; set; } = PipelineOptions.DefaultBatchSize;
        public long MaxBatchBytes { get; set; }

        public FailOnWrappedOpenReader(string query, int totalRows)
        {
            _query = query;
            _totalRows = totalRows;
        }

        public IReadOnlyList<PipeColumnInfo>? Columns => [new("id", typeof(int), false)];
        public Schema? Schema => _schema;

        public Task OpenAsync(CancellationToken ct = default)
        {
            if (_query.Contains("AS dtp_q", StringComparison.Ordinal))
                throw new InvalidOperationException("Simulated subquery wrapping refusal");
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

    private static IStreamReaderFactory StubReaderFactory(Func<IStreamReader> create, bool isSource = true)
    {
        var mock = new Mock<IStreamReaderFactory>();
        mock.Setup(f => f.ComponentName).Returns("stub");
        mock.Setup(f => f.OptionsType).Returns(typeof(StubOptions));
        mock.Setup(f => f.OptionTypesFor(It.IsAny<string?>())).Returns([typeof(StubOptions)]);
        mock.Setup(f => f.IsSource).Returns(isSource);
        mock.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(create);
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

    // ── Palier 0 tests ──────────────────────────────────────────────────────

    [Theory]
    [InlineData(15, 0)]
    [InlineData(0, 15)]
    public async Task ExportRunState_ClampsReaderBatchSize_OnLimitAndDryRun_WithoutMutatingOptionsOrCheckpointKey(int limit, int dryRun)
    {
        var reader = new ConfigurableCountingReader(1000);
        var writer = new CollectingWriter();
        var options = new PipelineOptions { Limit = limit, DryRunCount = dryRun, BatchSize = 32_768, NoStats = true };
        var registry = new OptionsRegistry();
        registry.Register(options);

        var state = new ExportRunState(
            CreateRunServices(), options, "stub", "out", [],
            StubReaderFactory(() => reader, isSource: true),
            CollectingWriterFactory(writer),
            registry, alias: null, resultsCollector: null, silenceInternal: true, outputIsStdio: false);

        await state.RunAsync(CancellationToken.None);

        reader.ObservedBatchSizeAtOpen.Should().Be(15);
        options.BatchSize.Should().Be(32_768);
        if (dryRun == 0)
            writer.RowsWritten.Should().Be(15);

        // CheckpointKey hashes Options.BatchSize (not the runtime clamp), so limit changes stay independent of default BatchSize.
        var keyBefore = state.ComputeCheckpointKey();
        var unClampedOptions = options with { BatchSize = 32_768 };
        var state2 = new ExportRunState(
            CreateRunServices(), unClampedOptions, "stub", "out", [],
            StubReaderFactory(() => new ConfigurableCountingReader(1000), isSource: true),
            CollectingWriterFactory(new CollectingWriter()),
            new OptionsRegistry(), alias: null, resultsCollector: null, silenceInternal: true, outputIsStdio: false);
        state2.ComputeCheckpointKey().Should().Be(keyBefore);
    }

    [Fact]
    public async Task ExportRunState_DoesNotClampBatchSize_WhenSamplingRateBelowOne_OrNonSource()
    {
        // SamplingRate < 1.0
        var sampledReader = new ConfigurableCountingReader(100) { BatchSize = 50 };
        var writer = new CollectingWriter();
        var sampledOpts = new PipelineOptions { Limit = 5, SamplingRate = 0.5, SamplingSeed = 42, BatchSize = 50, NoStats = true };
        var reg1 = new OptionsRegistry();
        reg1.Register(sampledOpts);

        var sampledState = new ExportRunState(
            CreateRunServices(), sampledOpts, "stub", "out", [],
            StubReaderFactory(() => sampledReader, isSource: true),
            CollectingWriterFactory(writer),
            reg1, null, null, true, false);
        await sampledState.RunAsync(CancellationToken.None);
        sampledReader.ObservedBatchSizeAtOpen.Should().Be(50);

        // Non-source (e.g. channel/processor) with DryRunCount
        var nonSourceReader = new ConfigurableCountingReader(100) { BatchSize = 50 };
        var nonSourceOpts = new PipelineOptions { DryRunCount = 5, BatchSize = 50, NoStats = true };
        var reg2 = new OptionsRegistry();
        reg2.Register(nonSourceOpts);

        var nonSourceState = new ExportRunState(
            CreateRunServices(), nonSourceOpts, "stub", "out", [],
            StubReaderFactory(() => nonSourceReader, isSource: false),
            CollectingWriterFactory(new CollectingWriter()),
            reg2, null, null, true, false);
        await nonSourceState.RunAsync(CancellationToken.None);
        nonSourceReader.ObservedBatchSizeAtOpen.Should().Be(50);
    }

    [Fact]
    public async Task ConcatenatedStreamReader_ForwardsBatchSize_AndPreservesDefaultWhenUnconfigured()
    {
        var childReaders = new List<ConfigurableCountingReader>();
        IStreamReader OpenChild(string _)
        {
            var r = new ConfigurableCountingReader(10) { BatchSize = 777, MaxBatchBytes = 888 };
            childReaders.Add(r);
            return r;
        }

        // Configured: forwards explicit BatchSize and MaxBatchBytes
        await using (var configured = new ConcatenatedStreamReader(["a", "b"], OpenChild))
        {
            configured.BatchSize = 12;
            configured.MaxBatchBytes = 4096;
            await configured.OpenAsync();
            await foreach (var b in configured.ReadRecordBatchesAsync()) b.Dispose();
        }
        childReaders.Should().HaveCount(2);
        childReaders.Should().AllSatisfy(r =>
        {
            r.ObservedBatchSizeAtOpen.Should().Be(12);
            r.MaxBatchBytes.Should().Be(4096);
        });

        // Unconfigured: preserves child reader's own BatchSize/MaxBatchBytes
        childReaders.Clear();
        await using (var unconfigured = new ConcatenatedStreamReader(["a"], OpenChild))
        {
            await unconfigured.OpenAsync();
        }
        childReaders.Should().ContainSingle();
        childReaders[0].ObservedBatchSizeAtOpen.Should().Be(777);
        childReaders[0].MaxBatchBytes.Should().Be(888);
    }

    [Fact]
    public async Task JsonLStreamReader_RespectsBatchSize_AndCapsAtDefault()
    {
        var path = Path.Combine(_dir, "data.jsonl");
        File.WriteAllLines(path, Enumerable.Range(0, 30).Select(i => $"{{\"id\":{i}}}"));

        // Small BatchSize emits batches of 5
        await using (var small = new JsonLStreamReader(path, new JsonLReaderOptions()))
        {
            small.BatchSize = 5;
            await small.OpenAsync();
            var lengths = new List<int>();
            await foreach (var batch in small.ReadRecordBatchesAsync())
            {
                using (batch) lengths.Add(batch.Length);
            }
            lengths.Should().Equal(5, 5, 5, 5, 5, 5);
        }

        // Large BatchSize (e.g. PipelineOptions.DefaultBatchSize = 32_768) still works and caps cleanly
        await using (var large = new JsonLStreamReader(path, new JsonLReaderOptions()))
        {
            large.BatchSize = PipelineOptions.DefaultBatchSize;
            await large.OpenAsync();
            var lengths = new List<int>();
            await foreach (var batch in large.ReadRecordBatchesAsync())
            {
                using (batch) lengths.Add(batch.Length);
            }
            lengths.Should().Equal(30);
        }
    }

    [Fact]
    public async Task XmlStreamReader_RespectsBatchSize_AndCapsAtDefault()
    {
        var path = Path.Combine(_dir, "data.xml");
        var rows = string.Concat(Enumerable.Range(0, 30).Select(i => $"<row><id>{i}</id></row>"));
        File.WriteAllText(path, $"<rows>{rows}</rows>");

        await using var reader = new XmlStreamReader(path, new XmlReaderOptions { Path = "rows/row" });
        reader.BatchSize = 5;
        await reader.OpenAsync();

        var lengths = new List<int>();
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch) lengths.Add(batch.Length);
        }
        lengths.Should().Equal(5, 5, 5, 5, 5, 5);
    }

    // ── Palier 1 end-to-end (SQLite, DuckDB, fallback) ──────────────────────

    [Fact]
    public async Task Sqlite_Pushdown_LimitApplied_AndOriginalQueryPreservedInRegistry()
    {
        var dbPath = Path.Combine(_dir, "test.db");
        await using (var conn = new SqliteConnection($"Data Source={dbPath}"))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "CREATE TABLE items (id INTEGER); " +
                              string.Concat(Enumerable.Range(1, 50).Select(i => $"INSERT INTO items VALUES ({i}); "));
            await cmd.ExecuteNonQueryAsync();
        }

        var sp = new ServiceCollection().BuildServiceProvider();
        var registry = new OptionsRegistry();
        var sqlOpts = new SqliteReaderOptions { Query = "SELECT id FROM items ORDER BY id" };
        registry.Register(sqlOpts);
        registry.Register(new ConnectionRoute(dbPath, "out", null, null));

        var factory = new CliStreamReaderFactory(new SqliteReaderDescriptor(), registry, sp);
        var writer = new CollectingWriter();
        var pipeOpts = new PipelineOptions { Limit = 5, BatchSize = 32_768, NoStats = true };
        registry.Register(pipeOpts);

        var state = new ExportRunState(
            CreateRunServices(), pipeOpts, "sqlite", "out", [],
            factory, CollectingWriterFactory(writer), registry, null, null, true, false);
        await state.RunAsync(CancellationToken.None);

        writer.RowsWritten.Should().Be(5);
        writer.Values.Should().Equal(1, 2, 3, 4, 5);
        // Registry query must never be permanently mutated by pushdown.
        sqlOpts.Query.Should().Be("SELECT id FROM items ORDER BY id");

        // Now verify SamplingRate < 1.0 does NOT push down LIMIT 5 (would starve sampling if table has 50 rows and seed drops some)
        var sampledWriter = new CollectingWriter();
        var sampledPipeOpts = new PipelineOptions { Limit = 5, SamplingRate = 0.5, SamplingSeed = 42, BatchSize = 50, NoStats = true };
        registry.Register(sampledPipeOpts);

        var sampledState = new ExportRunState(
            CreateRunServices(), sampledPipeOpts, "sqlite", "out", [],
            factory, CollectingWriterFactory(sampledWriter), registry, null, null, true, false);
        await sampledState.RunAsync(CancellationToken.None);

        sampledWriter.RowsWritten.Should().Be(5);
    }

    [Fact]
    public async Task DuckDb_AutoBuiltTableQuery_PushesLimitDirectly()
    {
        var duckPath = Path.Combine(_dir, "test.duckdb");
        await using (var conn = new DuckDB.NET.Data.DuckDBConnection($"Data Source={duckPath}"))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "CREATE TABLE events AS SELECT range AS id FROM range(1, 41);";
            await cmd.ExecuteNonQueryAsync();
        }

        var sp = new ServiceCollection().BuildServiceProvider();
        var registry = new OptionsRegistry();
        var duckOpts = new DuckDbReaderOptions { Query = "SELECT * FROM events" };
        registry.Register(duckOpts);
        registry.Register(new AutoBuiltSourceQuery { Table = "events", QuotedTable = "events", Query = "SELECT * FROM events" });
        registry.Register(new ConnectionRoute(duckPath, "out", null, null));

        var factory = new CliStreamReaderFactory(new DuckDbReaderDescriptor(), registry, sp);
        var writer = new CollectingWriter();
        var pipeOpts = new PipelineOptions { Limit = 7, BatchSize = 32_768, NoStats = true };
        registry.Register(pipeOpts);

        var state = new ExportRunState(
            CreateRunServices(), pipeOpts, "duck", "out", [],
            factory, CollectingWriterFactory(writer), registry, null, null, true, false);
        await state.RunAsync(CancellationToken.None);

        writer.RowsWritten.Should().Be(7);
        duckOpts.Query.Should().Be("SELECT * FROM events");
    }

    [Theory]
    [InlineData("sqlite")]
    [InlineData("duckdb")]
    public async Task A_Bounded_Read_Keeps_The_Column_Names_And_The_Order_Of_The_Unbounded_One(string engine)
    {
        const string query = "SELECT a.id, b.id FROM a JOIN b ON a.id = b.id ORDER BY a.id DESC";
        var path = Path.Combine(_dir, engine == "sqlite" ? "joined.db" : "joined.duckdb");
        DbConnection connection = engine == "sqlite"
            ? new SqliteConnection($"Data Source={path}")
            : new DuckDB.NET.Data.DuckDBConnection($"Data Source={path}");
        await using (connection)
        {
            await connection.OpenAsync();
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = "CREATE TABLE a (id INTEGER); CREATE TABLE b (id INTEGER); "
                + "INSERT INTO a VALUES (1), (2), (3); INSERT INTO b VALUES (1), (2), (3);";
            await cmd.ExecuteNonQueryAsync();
        }

        var unbounded = await ReadAsync(engine, path, query, limit: 0);
        var bounded = await ReadAsync(engine, path, query, limit: 2);

        unbounded.ColumnNames.Should().Equal("id", "id");
        bounded.ColumnNames.Should().Equal(unbounded.ColumnNames);
        bounded.Values.Should().Equal(unbounded.Values.Take(2));
    }

    private static async Task<CollectingWriter> ReadAsync(string engine, string path, string query, int limit)
    {
        var registry = new OptionsRegistry();
        IProviderDescriptor<IStreamReader> descriptor;
        if (engine == "sqlite")
        {
            registry.Register(new SqliteReaderOptions { Query = query });
            descriptor = new SqliteReaderDescriptor();
        }
        else
        {
            registry.Register(new DuckDbReaderOptions { Query = query });
            descriptor = new DuckDbReaderDescriptor();
        }
        registry.Register(new ConnectionRoute(path, "out", null, null));
        var options = new PipelineOptions { Limit = limit, NoStats = true };
        registry.Register(options);

        var writer = new CollectingWriter();
        var factory = new CliStreamReaderFactory(descriptor, registry, new ServiceCollection().BuildServiceProvider());
        var state = new ExportRunState(
            CreateRunServices(), options, engine, "out", [],
            factory, CollectingWriterFactory(writer), registry, null, null, true, false);
        await state.RunAsync(CancellationToken.None);
        return writer;
    }

    [Fact]
    public async Task WrappedQueryOpenFailure_FallsBackToClientSideLimit()
    {
        var seenQueries = new List<string>();
        var descriptor = new FallbackReaderDescriptor(seenQueries, totalRows: 50);
        var sp = new ServiceCollection().BuildServiceProvider();
        var registry = new OptionsRegistry();
        var opts = new FallbackTestOptions { Query = "SELECT id FROM t" };
        registry.Register(opts);
        registry.Register(new ConnectionRoute("conn", "out", null, null));

        var factory = new CliStreamReaderFactory(descriptor, registry, sp);
        var writer = new CollectingWriter();
        var pipeOpts = new PipelineOptions { Limit = 4, BatchSize = 32_768, NoStats = true };
        registry.Register(pipeOpts);

        var state = new ExportRunState(
            CreateRunServices(), pipeOpts, "fallback", "out", [],
            factory, CollectingWriterFactory(writer), registry, null, null, true, false);
        await state.RunAsync(CancellationToken.None);

        seenQueries.Should().HaveCount(2);
        seenQueries[0].Should().Contain("AS dtp_q LIMIT 4");
        seenQueries[1].Should().Be("SELECT id FROM t");
        writer.RowsWritten.Should().Be(4);
        writer.Values.Should().Equal(0, 1, 2, 3);
    }
}
