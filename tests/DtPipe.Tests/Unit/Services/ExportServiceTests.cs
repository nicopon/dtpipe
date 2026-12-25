using DtPipe.Configuration;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Services;
using AwesomeAssertions;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;
using DtPipe.Engine;
using DtPipe.Tests.Helpers;

namespace DtPipe.Tests.Unit.Services;

public class ExportServiceTests
{
    private readonly Mock<IStreamReaderFactory> _mockReaderFactory;
    private readonly Mock<IDataWriterFactory> _mockWriterFactory;
    private readonly Mock<IExportObserver> _mockObserver;
    private readonly Mock<IExportProgress> _mockProgress;
    private readonly Mock<ILogger<ExportService>> _mockLogger;
    private readonly ExportService _service;

    public ExportServiceTests()
    {
        _mockReaderFactory = new Mock<IStreamReaderFactory>();
        _mockWriterFactory = new Mock<IDataWriterFactory>();
        _mockObserver = new Mock<IExportObserver>();
        _mockProgress = new Mock<IExportProgress>();
        _mockLogger = new Mock<ILogger<ExportService>>();

        // A loose mock answers null for a default interface member: give it the interface's own answer,
        // read when called so each test's OptionsType setup applies. A test's own setup replaces it.
        _mockReaderFactory.Setup(f => f.OptionTypesFor(It.IsAny<string?>()))
                          .Returns(() => new[] { _mockReaderFactory.Object.OptionsType });

        var readerFactoryList = new List<IStreamReaderFactory> { _mockReaderFactory.Object };
        var writerFactoryList = new List<IDataWriterFactory> { _mockWriterFactory.Object };

        _mockObserver.Setup(x => x.CreateProgressReporter(It.IsAny<bool>(), It.IsAny<IReadOnlyList<string>>(), It.IsAny<bool>(), It.IsAny<string?>(), It.IsAny<bool>()))
                     .Returns(_mockProgress.Object);

        _mockProgress.Setup(p => p.GetMetrics())
                     .Returns(new ExportMetrics(DateTime.UtcNow, DateTime.UtcNow, 1, 1, 0, 0, new Dictionary<string, long>()));

        var hookExecutor = new HookExecutor(_mockObserver.Object, new Mock<ILogger<HookExecutor>>().Object);
        var metricsService = new MetricsService(_mockObserver.Object, new Mock<ILogger<MetricsService>>().Object);
        var schemaValidator = new SchemaValidationService(_mockObserver.Object, new Mock<ILogger<SchemaValidationService>>().Object);
        var pipelineExecutor = new PipelineExecutor(new Mock<ILogger<PipelineExecutor>>().Object);

        _service = new ExportService(
            readerFactoryList,
            writerFactoryList,
            new List<IDataTransformerFactory>(),
            new OptionsRegistry(),
            _mockObserver.Object,
            _mockLogger.Object,
            hookExecutor,
            metricsService,
            schemaValidator,
            pipelineExecutor
        );
    }

    [Fact]
    public async Task RunExportAsync_CallsObserverMethods()
    {
        // Arrange
        var options = new PipelineOptions
        {
            NoStats = true
        };

        var cts = new CancellationTokenSource();
        var pipeline = new List<IDataTransformer>(); // Empty pipeline

        // Mock Reader
        var mockReader = new Mock<IStreamReader>();
        var columns = new List<PipeColumnInfo> { new("col1", typeof(int), true) };
        mockReader.Setup(r => r.OpenAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        mockReader.Setup(r => r.Columns).Returns(columns);
        mockReader.Setup(r => r.ReadRecordBatchesAsync(It.IsAny<CancellationToken>()))
                  .Returns(() => StatedRowsReader.Batches(columns, new object?[] { 1 }));
        mockReader.Setup(r => r.DisposeAsync()).Returns(ValueTask.CompletedTask);

        _mockReaderFactory.Setup(f => f.OptionsType).Returns(typeof(EmptyOptions));
        _mockReaderFactory.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(mockReader.Object);

        // Mock Writer
        var mockWriter = new Mock<IDataWriter>();
        mockWriter.Setup(w => w.InitializeAsync(It.IsAny<IReadOnlyList<PipeColumnInfo>>(), It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);
        // Correctly match IReadOnlyList<object?[]>
        mockWriter.Setup(w => w.WriteRecordBatchAsync(It.IsAny<Apache.Arrow.RecordBatch>(), It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);
        mockWriter.Setup(w => w.CompleteAsync(It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);
        mockWriter.Setup(w => w.DisposeAsync()).Returns(ValueTask.CompletedTask);

        _mockWriterFactory.Setup(f => f.ComponentName).Returns("test-target");
        _mockWriterFactory.Setup(f => f.OptionsType).Returns(typeof(EmptyOptions));
        _mockWriterFactory.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(mockWriter.Object);

        // Act
        await _service.RunExportAsync(new PipelineOptions { NoStats = options.NoStats }, "test-source", "target-path", cts.Token, pipeline, _mockReaderFactory.Object, _mockWriterFactory.Object, new OptionsRegistry());

        // Assert
        _mockObserver.Verify(o => o.CreateProgressReporter(false, It.IsAny<IReadOnlyList<string>>(), It.IsAny<bool>(), It.IsAny<string?>(), It.IsAny<bool>()), Times.Once);

        _mockProgress.Verify(p => p.ReportRead(1), Times.AtLeastOnce);
        _mockProgress.Verify(p => p.ReportWrite(1), Times.AtLeastOnce);
        _mockProgress.Verify(p => p.Complete(), Times.Once);
    }

    [Fact]
    public async Task RunExportAsync_AutoAppliedTypes_AnnouncesTheReaderOwnMaxSample()
    {
        var pipeline = new List<IDataTransformer>();

        var mockReader = new Mock<IStreamReader>();
        var columns = new List<PipeColumnInfo> { new("col1", typeof(int), true) };
        mockReader.Setup(r => r.OpenAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        mockReader.Setup(r => r.Columns).Returns(columns);
        mockReader.Setup(r => r.ReadRecordBatchesAsync(It.IsAny<CancellationToken>()))
                  .Returns(() => StatedRowsReader.Batches(columns, new object?[] { 1 }));
        mockReader.Setup(r => r.DisposeAsync()).Returns(ValueTask.CompletedTask);

        var autoApplied = new Dictionary<string, string> { ["col1"] = "int32" };
        var inferenceCapable = mockReader.As<IColumnTypeInferenceCapable>();
        inferenceCapable.Setup(r => r.AutoAppliedTypes).Returns(autoApplied);
        inferenceCapable.Setup(r => r.MaxSample).Returns(7); // a reader default/override that is not 100

        _mockReaderFactory.Setup(f => f.OptionsType).Returns(typeof(EmptyOptions));
        _mockReaderFactory.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(mockReader.Object);

        var mockWriter = new Mock<IDataWriter>();
        mockWriter.Setup(w => w.InitializeAsync(It.IsAny<IReadOnlyList<PipeColumnInfo>>(), It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);
        mockWriter.Setup(w => w.WriteRecordBatchAsync(It.IsAny<Apache.Arrow.RecordBatch>(), It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);
        mockWriter.Setup(w => w.CompleteAsync(It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);
        mockWriter.Setup(w => w.DisposeAsync()).Returns(ValueTask.CompletedTask);

        _mockWriterFactory.Setup(f => f.ComponentName).Returns("test-target");
        _mockWriterFactory.Setup(f => f.OptionsType).Returns(typeof(EmptyOptions));
        _mockWriterFactory.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(mockWriter.Object);

        await _service.RunExportAsync(new PipelineOptions { NoStats = true }, "test-source", "target-path",
            CancellationToken.None, pipeline, _mockReaderFactory.Object, _mockWriterFactory.Object, new OptionsRegistry());

        _mockObserver.Verify(o => o.ShowColumnTypeInferenceSuggestion(autoApplied, 7, true), Times.Once);
    }

    /// <summary>A writer that refuses every unsigned column, and records whether its target was touched.</summary>
    private sealed class UnsignedRefusingWriter : IDataWriter, IColumnTypeGate
    {
        public bool Initialized { get; private set; }

        public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Apache.Arrow.Schema schema)
            => schema.FieldsList
                .Where(f => f.DataType is Apache.Arrow.Types.UInt16Type or Apache.Arrow.Types.UInt32Type)
                .Select(f => new ColumnTypeRefusal(f, [Apache.Arrow.Types.Int64Type.Default]))
                .ToList();

        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
        {
            Initialized = true;
            return ValueTask.CompletedTask;
        }

        public ValueTask WriteRecordBatchAsync(Apache.Arrow.RecordBatch batch, CancellationToken ct = default) { batch.Dispose(); return ValueTask.CompletedTask; }
        public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task A_Writer_Refusing_Columns_Fails_The_Run_And_The_Sample_Alike_Before_Its_Target_Is_Touched(int dryRunCount)
    {
        var mockReader = new Mock<IStreamReader>();
        var columns = new List<PipeColumnInfo>
        {
            new("id", typeof(int), true), new("a", typeof(ushort), true), new("b", typeof(uint), true)
        };
        mockReader.Setup(r => r.OpenAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        mockReader.Setup(r => r.Columns).Returns(columns);
        mockReader.Setup(r => r.ReadRecordBatchesAsync(It.IsAny<CancellationToken>()))
                  .Returns(() => StatedRowsReader.Batches(columns, new object?[] { 1, (ushort)2, 3u }));
        mockReader.Setup(r => r.DisposeAsync()).Returns(ValueTask.CompletedTask);
        _mockReaderFactory.Setup(f => f.OptionsType).Returns(typeof(EmptyOptions));
        _mockReaderFactory.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(mockReader.Object);

        var writer = new UnsignedRefusingWriter();
        _mockWriterFactory.Setup(f => f.ComponentName).Returns("test-target");
        _mockWriterFactory.Setup(f => f.OptionsType).Returns(typeof(EmptyOptions));
        _mockWriterFactory.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(writer);

        var refused = await Assert.ThrowsAsync<ColumnTypeRefusedException>(() => _service.RunExportAsync(
            new PipelineOptions { NoStats = true, DryRunCount = dryRunCount }, "test-source", "target-path", CancellationToken.None,
            new List<IDataTransformer>(), _mockReaderFactory.Object, _mockWriterFactory.Object, new OptionsRegistry()));

        Assert.False(writer.Initialized);
        Assert.Equal(["a", "b"], refused.Refusals.Select(r => r.Received.Name));
        Assert.Equal(
            "The test-target writer cannot write these 2 columns as they arrive, and nothing was written:" + Environment.NewLine +
            "  'a': uint16; accepted instead: int64." + Environment.NewLine +
            "  'b': uint32; accepted instead: int64." + Environment.NewLine +
            "Cast each column to an accepted type in a SQL step before the writer: give this branch --alias src, and write to the target from the step:" + Environment.NewLine +
            "  --from src --sql \"SELECT * REPLACE (CAST(a AS BIGINT) AS a, CAST(b AS BIGINT) AS b) FROM src\" -o <target>",
            refused.Message);
    }

    /// <summary>A writer that takes its first batch and refuses the type of the next, with its target already open.</summary>
    private sealed class RefusingAtASecondBatchWriter : IDataWriter
    {
        private int _batches;

        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default) => ValueTask.CompletedTask;

        public ValueTask WriteRecordBatchAsync(Apache.Arrow.RecordBatch batch, CancellationToken ct = default)
        {
            var field = batch.Schema.FieldsList[0];
            batch.Dispose();
            if (++_batches == 1) return ValueTask.CompletedTask;
            throw new ColumnTypeRefusedException("test-target",
                [new ColumnTypeRefusal(field, [Apache.Arrow.Types.Int64Type.Default])], "the writer's own words");
        }

        public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    [Fact]
    public async Task A_Writer_Refusing_At_A_Later_Batch_Does_Not_Say_Nothing_Was_Written()
    {
        var mockReader = new Mock<IStreamReader>();
        var columns = new List<PipeColumnInfo> { new("a", typeof(uint), true) };
        mockReader.Setup(r => r.OpenAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        mockReader.Setup(r => r.Columns).Returns(columns);
        mockReader.Setup(r => r.ReadRecordBatchesAsync(It.IsAny<CancellationToken>()))
                  .Returns(() => TwoBatches(columns));
        mockReader.Setup(r => r.DisposeAsync()).Returns(ValueTask.CompletedTask);
        _mockReaderFactory.Setup(f => f.OptionsType).Returns(typeof(EmptyOptions));
        _mockReaderFactory.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(mockReader.Object);

        _mockWriterFactory.Setup(f => f.ComponentName).Returns("test-target");
        _mockWriterFactory.Setup(f => f.OptionsType).Returns(typeof(EmptyOptions));
        _mockWriterFactory.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(new RefusingAtASecondBatchWriter());

        var refused = await Assert.ThrowsAsync<ColumnTypeRefusedException>(() => _service.RunExportAsync(
            new PipelineOptions { NoStats = true }, "test-source", "target-path", CancellationToken.None,
            new List<IDataTransformer>(), _mockReaderFactory.Object, _mockWriterFactory.Object, new OptionsRegistry()));

        Assert.DoesNotContain("nothing was written", refused.Message);
        Assert.StartsWith("The test-target writer cannot write this column as it arrives, and the run stopped:", refused.Message);

        static async IAsyncEnumerable<Apache.Arrow.RecordBatch> TwoBatches(List<PipeColumnInfo> columns)
        {
            await Task.Yield();
            foreach (var value in new[] { 1u, 2u })
                await foreach (var batch in StatedRowsReader.Batches(columns, new object?[] { value }))
                    yield return batch;
        }
    }

    /// <summary>
    /// A run that fails reports its own fault, and its writer is disposed: a reader whose dispose throws
    /// neither takes the fault's place nor keeps the writer from its dispose, which is where a target
    /// finalises.
    /// </summary>
    [Fact]
    public async Task A_Reader_Whose_Dispose_Throws_Neither_Replaces_The_Fault_Nor_Skips_The_Writer_Dispose()
    {
        var mockReader = new Mock<IStreamReader>();
        mockReader.Setup(r => r.OpenAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        mockReader.Setup(r => r.Columns).Returns(new List<PipeColumnInfo> { new("col1", typeof(int), true) });
        mockReader.Setup(r => r.ReadRecordBatchesAsync(It.IsAny<CancellationToken>()))
                  .Returns(FailingRead());
        mockReader.Setup(r => r.DisposeAsync())
                  .Returns(() => ValueTask.FromException(new InvalidOperationException("the reader's dispose failed")));
        _mockReaderFactory.Setup(f => f.OptionsType).Returns(typeof(EmptyOptions));
        _mockReaderFactory.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(mockReader.Object);

        var mockWriter = new Mock<IDataWriter>();
        mockWriter.Setup(w => w.InitializeAsync(It.IsAny<IReadOnlyList<PipeColumnInfo>>(), It.IsAny<CancellationToken>())).Returns(ValueTask.CompletedTask);
        mockWriter.Setup(w => w.DisposeAsync()).Returns(ValueTask.CompletedTask);
        _mockWriterFactory.Setup(f => f.ComponentName).Returns("test-target");
        _mockWriterFactory.Setup(f => f.OptionsType).Returns(typeof(EmptyOptions));
        _mockWriterFactory.Setup(f => f.Create(It.IsAny<OptionsRegistry>())).Returns(mockWriter.Object);

        var fault = await Record.ExceptionAsync(() => _service.RunExportAsync(
            new PipelineOptions { NoStats = true }, "test-source", "target-path", CancellationToken.None,
            new List<IDataTransformer>(), _mockReaderFactory.Object, _mockWriterFactory.Object, new OptionsRegistry()));

        Assert.Equal("the read failed", fault?.GetBaseException().Message);
        mockWriter.Verify(w => w.DisposeAsync(), Times.Once);

        static async IAsyncEnumerable<Apache.Arrow.RecordBatch> FailingRead()
        {
            await Task.Yield();
            throw new InvalidOperationException("the read failed");
#pragma warning disable CS0162
            yield break;
#pragma warning restore CS0162
        }
    }

    [Fact]
    public void InjectSchema_GivesAReaderThatTakesColumnTypeHints_TheHintsOfTheSchemaScalars()
    {
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(f => f.Name("Id").DataType(Apache.Arrow.Types.Int32Type.Default))
            .Field(f => f.Name("Born").DataType(new Apache.Arrow.Types.TimestampType(Apache.Arrow.Types.TimeUnit.Microsecond, (string?)null)))
            .Field(f => f.Name("Day").DataType(Apache.Arrow.Types.Date32Type.Default))
            .Field(f => f.Name("Tags").DataType(new Apache.Arrow.Types.ListType(Apache.Arrow.Types.StringType.Default)))
            .Build();
        _mockReaderFactory.Setup(f => f.OptionTypesFor(It.IsAny<string?>())).Returns(new[] { typeof(DtPipe.Adapters.Csv.CsvReaderOptions) });
        var registry = new OptionsRegistry();
        registry.Register(new DtPipe.Adapters.Csv.CsvReaderOptions());

        ExportService.InjectSchema(_mockReaderFactory.Object, registry,
            DtPipe.Core.Infrastructure.Arrow.ArrowSchemaSerializer.SerializeCompact(schema));

        registry.Get<DtPipe.Adapters.Csv.CsvReaderOptions>().ColumnTypes.Should().Be("Id:int32,Born:datetime");
    }
}

public class PipelinePhaseOrderTests
{
    /// <summary>
    /// Phase composition: a successful run persists metrics (MetricsPhase) only
    /// after the writer completed its output (ExecutionPhase).
    /// </summary>
    [Fact]
    public async Task Phases_Execute_In_Documented_Order()
    {
        var dir = Path.Combine(Path.GetTempPath(), "dtpipe-phase-order-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        var outputCsv = Path.Combine(dir, "out.csv");
        var metrics = Path.Combine(dir, "metrics.json");

        try
        {
            var registry = new DtPipe.Core.Options.OptionsRegistry();
            var readerFactory = new PhaseStubReaderFactory();
            var writerFactory = new PhaseStubWriterFactory(outputCsv);

            var svc = BuildExportService(registry, readerFactory, writerFactory);
            await svc.RunExportAsync(
                new PipelineOptions { MetricsPath = metrics },
                providerName: "generate",
                outputPath: outputCsv,
                CancellationToken.None,
                pipeline: new List<IDataTransformer>(),
                readerFactory,
                writerFactory,
                registry);

            File.Exists(outputCsv).Should().BeTrue("ExecutionPhase wrote the output");
            File.Exists(metrics).Should().BeTrue("MetricsPhase persisted metrics after execution");
        }
        finally
        {
            TryDeleteDirectory(dir);
        }
    }

    /// <summary>The pre-hook runs before the target is read, so what it creates or alters is what the run judges and writes.</summary>
    [Fact]
    public async Task The_PreHook_Runs_Before_The_Target_Is_Inspected()
    {
        var calls = new List<string>();

        await RunWithHooksAsync(new RecordingWriterFactory(calls));

        calls.Should().ContainInOrder("pre", "inspect", "initialize", "post", "finally");
        calls.Should().NotContain("on-error");
    }

    /// <summary>A run that stops after the pre-hook still runs what undoes it.</summary>
    [Fact]
    public async Task A_Writer_That_Cannot_Start_After_The_PreHook_Runs_The_OnError_And_Finally_Hooks()
    {
        var calls = new List<string>();

        var run = () => RunWithHooksAsync(new RecordingWriterFactory(calls, failsToStart: true));

        await run.Should().ThrowAsync<InvalidOperationException>().WithMessage("cannot start");
        calls.Should().ContainInOrder("pre", "initialize", "on-error", "finally");
        calls.Should().NotContain("post");
    }

    private static Task RunWithHooksAsync(IDataWriterFactory writerFactory)
    {
        var registry = new DtPipe.Core.Options.OptionsRegistry();
        registry.Register(new DtPipe.Adapters.Sqlite.SqliteWriterOptions
        {
            PreExec = "pre",
            PostExec = "post",
            OnErrorExec = "on-error",
            FinallyExec = "finally",
        });
        var readerFactory = new PhaseStubReaderFactory();
        return BuildExportService(registry, readerFactory, writerFactory).RunExportAsync(
            new PipelineOptions { NoStats = true }, providerName: "generate", outputPath: "unused", CancellationToken.None,
            pipeline: new List<IDataTransformer>(), readerFactory, writerFactory, registry);
    }

    internal static ExportService BuildExportService(
        DtPipe.Core.Options.OptionsRegistry registry,
        IStreamReaderFactory readerFactory,
        IDataWriterFactory writerFactory)
    {
        var observer = new Moq.Mock<IExportObserver>();
        observer.Setup(o => o.CreateProgressReporter(It.IsAny<bool>(), It.IsAny<System.Collections.Generic.IReadOnlyList<string>>(),
                        It.IsAny<bool>(), It.IsAny<string?>(), It.IsAny<bool>()))
                .Returns(new StubExportProgress());
        return new ExportService(
            new List<IStreamReaderFactory> { readerFactory },
            new List<IDataWriterFactory> { writerFactory },
            new List<IDataTransformerFactory>(),
            registry,
            observer.Object,
            Microsoft.Extensions.Logging.Abstractions.NullLogger<ExportService>.Instance,
            new HookExecutor(observer.Object, Microsoft.Extensions.Logging.Abstractions.NullLogger<HookExecutor>.Instance),
            new MetricsService(observer.Object, Microsoft.Extensions.Logging.Abstractions.NullLogger<MetricsService>.Instance),
            new SchemaValidationService(observer.Object, Microsoft.Extensions.Logging.Abstractions.NullLogger<SchemaValidationService>.Instance),
            new PipelineExecutor(Microsoft.Extensions.Logging.Abstractions.NullLogger<PipelineExecutor>.Instance));
    }

    private static void TryDeleteDirectory(string d)
    {
        try { if (Directory.Exists(d)) Directory.Delete(d, true); } catch { }
    }
}

internal sealed class PhaseStubReaderFactory : IStreamReaderFactory
{
    public string ComponentName => "generate";
    public string Category => "Test";
    public Type OptionsType => typeof(PhaseStubOptions);
    public bool CanHandle(string cs) => false;
    public bool RequiresQuery => false;
    public IEnumerable<Type> GetSupportedOptionTypes() => new[] { OptionsType };
    public IStreamReader Create(OptionsRegistry registry)
        => new StatedRowsReader(new List<PipeColumnInfo> { new("Id", typeof(int), false) }, new object?[] { 1 }, new object?[] { 2 });
}

internal sealed class PhaseStubOptions : IOptionSet
{
    public static string Prefix => "gen";
    public static string DisplayName => "Gen";
}

internal sealed class PhaseStubWriterFactory(string outputPath) : IDataWriterFactory
{
    public string ComponentName => "csv";
    public string Category => "Test";
    public Type OptionsType => typeof(DtPipe.Adapters.Csv.CsvWriterOptions);
    public bool CanHandle(string cs) => false;
    public IEnumerable<Type> GetSupportedOptionTypes() => new[] { OptionsType };
    public IDataWriter Create(OptionsRegistry registry) => new MarkerWriter(outputPath);
}

/// <summary>Writes the output file at Initialize — the observable ExecutionPhase marker.</summary>
internal sealed class MarkerWriter(string outputPath) : IDataWriter
{
    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        File.WriteAllText(outputPath, "Id\n1\n2\n");
        return ValueTask.CompletedTask;
    }
    public ValueTask WriteRecordBatchAsync(Apache.Arrow.RecordBatch batch, CancellationToken ct = default) { batch.Dispose(); return ValueTask.CompletedTask; }
    public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}


internal sealed class RecordingWriterFactory(List<string> calls, bool failsToStart = false) : IDataWriterFactory
{
    public string ComponentName => "csv";
    public string Category => "Test";
    public Type OptionsType => typeof(DtPipe.Adapters.Sqlite.SqliteWriterOptions);
    public bool CanHandle(string cs) => false;
    public IEnumerable<Type> GetSupportedOptionTypes() => new[] { OptionsType };
    public IDataWriter Create(OptionsRegistry registry) => new RecordingWriter(calls, failsToStart);
}

/// <summary>Records what the engine asks of it, a hook by its command, and can fail to start.</summary>
internal sealed class RecordingWriter(List<string> calls, bool failsToStart) : IDataWriter, ISchemaInspector
{
    public bool RequiresTargetInspection => true;

    public Task<TargetSchemaInfo?> InspectTargetAsync(CancellationToken ct = default)
    {
        calls.Add("inspect");
        return Task.FromResult<TargetSchemaInfo?>(new TargetSchemaInfo([], false, null, null, null));
    }

    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        calls.Add("initialize");
        return failsToStart ? throw new InvalidOperationException("cannot start") : ValueTask.CompletedTask;
    }

    public ValueTask WriteRecordBatchAsync(Apache.Arrow.RecordBatch batch, CancellationToken ct = default) { batch.Dispose(); return ValueTask.CompletedTask; }
    public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) { calls.Add(command); return ValueTask.CompletedTask; }
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}


internal sealed class StubExportProgress : IExportProgress
{
    public void ReportRead(int count) { }
    public void ReportTransform(int stage, int count) { }
    public void ReportWrite(int count) { }
    public void Complete() { }
    public void Abandon() { }
    public ExportMetrics GetMetrics() => new ExportMetrics(DateTime.UtcNow, DateTime.UtcNow, 0, 0, 0, 0,
        new System.Collections.Generic.Dictionary<string, long>());
    public void Dispose() { }
}
