# DtPipe.Core

The core pipeline engine for DtPipe. Contains all abstractions, models, and pipeline logic with **no external dependencies** beyond `Microsoft.Extensions.Logging.Abstractions`.

> Suitable for use as a standalone NuGet package in custom ETL pipelines.

---

## Package

```xml
<PackageReference Include="DtPipe.Core" Version="1.*" />
```

---

## What's Inside

```
DtPipe.Core/
├── Abstractions/       # Core interfaces (row and columnar)
├── Attributes/         # [ComponentOption] attribute
├── Dialects/           # ISqlDialect, SQL generation helpers
├── Helpers/            # Shared utility helpers
├── Infrastructure/     # Arrow type mapping, schema factory, row↔columnar bridges
│   └── Arrow/
├── Models/             # Shared data models (PipeColumnInfo, etc.)
├── Options/            # IOptionSet, IQueryAwareOptions, IKeyAwareOptions, OptionsRegistry
├── Pipelines/          # PipelineExecutionPlan, PipelineSegment, DAG orchestration
│   └── Dag/
├── Security/           # SQL query validator
└── Validation/         # Schema and constraint validators
```

---

## Key Abstractions

| Interface | Purpose |
|---|---|
| `IStreamReader` | A source: its columns and its opening; its rows are read as `IColumnarStreamReader` |
| `IStreamReaderFactory` | Creates `IStreamReader` instances |
| `IColumnarStreamReader` | Reads Apache Arrow `RecordBatch` streams, as every reader does |
| `IDataWriter` | Base contract for all writers |
| `IRowDataWriter` | Writes `object?[]` rows to a destination |
| `IColumnarDataWriter` | Writes Arrow `RecordBatch` directly (no row conversion) |
| `IDataWriterFactory` | Creates `IDataWriter` instances |
| `IDataTransformer` | Transforms the rows of the pipeline, one at a time |
| `IDataTransformerFactory` | Creates `IDataTransformer` instances |
| `IColumnarTransformer` | Columnar (Arrow-level) variant of `IDataTransformer` |
| `IMultiRowTransformer` | Transformer that may produce multiple rows per input row |
| `IColumnTypeInferenceCapable` | Reader that supports `--auto-column-types` inference |
| `IProviderDescriptor<T>` | Describes a provider: name, options type, factory method |
| `ISchemaInspector` | Introspects target schema |
| `ISchemaMigrator` | Applies schema migrations (auto-migrate) |
| `ISqlDialect` | Generates provider-specific DDL/DML SQL |

## Key Options Interfaces

| Interface | Purpose |
|---|---|
| `IOptionSet` | Base contract for all Options classes |
| `IQueryAwareOptions` | Implement on reader options to receive the global `--query` |
| `IKeyAwareOptions` | Implement on writer options to receive the global `--key` |

---

## Implementing a Custom Reader

```csharp
// 1. Define options
public record MyReaderOptions : IProviderOptions, IQueryAwareOptions
{
    public static string Prefix => "mydb";
    public static string DisplayName => "MyDB Reader";
    public string? Query { get; set; }
}

// 2. Implement IColumnarStreamReader: a reader hands the engine Arrow batches
public class MyStreamReader : IColumnarStreamReader
{
    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }
    public Schema? Schema { get; private set; }
    public Task OpenAsync(CancellationToken ct) { ... }
    public IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(CancellationToken ct) { ... }
    public ValueTask DisposeAsync() { ... }
}

// 3. Implement IProviderDescriptor<IStreamReader>
public class MyReaderDescriptor : IProviderDescriptor<IStreamReader>
{
    public string ComponentName => "mydb";
    public string Category => "Readers";
    public Type OptionsType => typeof(MyReaderOptions);
    public bool RequiresQuery => true;
    // Judge the raw string by its content (an extension, a connection-string keyword), never by
    // your own "mydb:" prefix: the router has not stripped it here.
    public bool CanHandle(string cs) => cs.EndsWith(".mydb", StringComparison.OrdinalIgnoreCase);
    public IStreamReader Create(string cs, object options, IServiceProvider sp)
        => new MyStreamReader(cs, ((MyReaderOptions)options).Query!);
}
```

---

## Running the Pipeline Directly

Headless execution goes through `DagOrchestrator` — even a single-branch (linear)
run goes through it once, giving uniform cancellation and channel wiring:

```csharp
var orchestrator = new DagOrchestrator(logger, channelRegistry, readerFactories);
var job = new JobDefinition { Input = "csv:in.csv", Output = "parquet:out.parquet" };
var dag = new JobDagDefinition
{
    // BranchDefinition.FromJob is the one projection from a job to a branch; building the
    // record by hand is how four call sites drifted apart.
    Branches = new[] { BranchDefinition.FromJob("main", job) }
};

int exitCode = await orchestrator.ExecuteAsync(dag, (branch, ctx, ct) =>
{
    // Open the branch's reader, run transformers, write to its writer.
    return RunBranchAsync(branch, ctx, ct);
}, cancellationToken);
```

---

## License
MIT
