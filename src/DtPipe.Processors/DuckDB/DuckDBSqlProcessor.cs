using System.Threading.Channels;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Adapters.Shared.Infrastructure.DuckDb;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Expressions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Runtime;
using DtPipe.Core.Models;
using DtPipe.Core.Security;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;

namespace DtPipe.Processors.DuckDB;

public sealed class DuckDBSqlProcessor : IStreamReader, ISqlBearing, IDisposable
{
    private readonly IMemoryChannelRegistry _registry;
    private readonly string _query;
    private readonly string? _initSql;
    private readonly IStringContentResolver? _resolver;
    private readonly string _mainAlias;
    private readonly string _mainChannelAlias;
    private readonly string[] _refAliases;
    private readonly string[] _refChannelAliases;
    private readonly ILogger<DuckDBSqlProcessor> _logger;
    private readonly bool _edgesOnly;

    private readonly List<DuckDbArrowTableSource> _sources = new();

    private DuckDBConnection? _conn;
    private DuckDbArrowResultReader? _resultReader;
    private Schema? _resultSchema;
    private IReadOnlyList<PipeColumnInfo>? _columns;
    private string? _spillDirectory;
    private long? _memoryLimitBytes;

    public IReadOnlyList<PipeColumnInfo>? Columns => _columns;
    public Schema? Schema => _resultSchema;
    public IEnumerable<string?> SqlBearingValues => [_query, _initSql];

    public DuckDBSqlProcessor(
        IMemoryChannelRegistry registry,
        string query,
        string mainAlias,
        string mainChannelAlias,
        string[] refAliases,
        string[] refChannelAliases,
        ILogger<DuckDBSqlProcessor> logger,
        string? initSql = null,
        IStringContentResolver? resolver = null,
        bool edgesOnly = false)
    {
        _registry = registry;
        _query = query;
        _initSql = initSql;
        _resolver = resolver;
        _mainAlias = mainAlias;
        _mainChannelAlias = mainChannelAlias;
        _refAliases = refAliases;
        _refChannelAliases = refChannelAliases;
        _logger = logger;
        _edgesOnly = edgesOnly;
    }

    public async Task OpenAsync(CancellationToken ct = default)
    {
        _logger.LogDebug("DuckDBSqlProcessor: OpenAsync — query={Query}", _query);
        try
        {
            if (_edgesOnly && !string.IsNullOrWhiteSpace(_initSql))
                throw new InvalidOperationException(
                    "--duck-init is refused under --edges-only: the SQL processor reads the channels its branch declares and nothing else.");

            _conn = new DuckDBConnection("DataSource=:memory:");
            await _conn.OpenAsync(ct);

            await InterruptibleCall.RunAsync(_conn.NativeConnection.Interrupt, () => PrepareQueryAsync(_conn, ct), ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogError(ex, "DuckDBSqlProcessor: OpenAsync FAILED: {Message}", ex.Message);
            throw;
        }
    }

    private async Task PrepareQueryAsync(DuckDBConnection conn, CancellationToken ct)
    {
        var spillBase = RunTempDirectory.Current ?? Path.GetTempPath();
        _spillDirectory = Path.Combine(spillBase, $"dtpipe-duck-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_spillDirectory);

        // Arrow extension types are exported faithfully (UUID -> FixedSizeBinary(16)+arrow.uuid), and the spill
        // directory is this processor's own, set before --duck-init runs or the configuration is locked.
        List<string> settings =
        [
            "arrow_lossless_conversion = true",
            $"temp_directory = '{_spillDirectory.Replace("'", "''")}'",
        ];
        if (_edgesOnly)
        {
            // No file, database, extension or ATTACH: the query reads the channels its branch declares,
            // while DuckDB still spills to its dedicated temporary directory. Memory is bounded from the
            // container quota divided by the configured fragment concurrency so sibling runs stay within
            // the cgroup budget. The configuration is locked so the query cannot turn a setting back.
            _memoryLimitBytes = DuckDbMemoryBudget.ComputeMemoryLimitBytes(
                GC.GetGCMemoryInfo().TotalAvailableMemoryBytes, DuckDbMemoryBudget.ConfiguredConcurrency());
            if (_memoryLimitBytes is { } limit)
                settings.Add($"memory_limit = '{DuckDbMemoryBudget.ToMegabytes(limit)}MB'");
            settings.Add("enable_external_access = false");
            settings.Add($"threads = {Environment.ProcessorCount}");
            settings.Add("lock_configuration = true");
        }
        foreach (var setting in settings)
            await ExecuteAsync(conn, $"SET {setting}", ct);

        await DuckInitSqlRunner.RunAsync(conn, _initSql, _resolver, ct);

        RefuseNamesDifferingByCase("stream aliases", _refChannelAliases.Prepend(_mainChannelAlias).Where(a => !string.IsNullOrEmpty(a)));

        await RegisterRefTablesAsync(conn, ct);

        DuckDbArrowTableSource? mainSource = null;
        if (!string.IsNullOrEmpty(_mainAlias))
        {
            var (schema, reader) = await OpenChannelAsync(_mainChannelAlias, ct);
            mainSource = Register(conn, _mainAlias, schema, refBatches: null, reader, ct);
            await ExposeAsync(conn, "VIEW", mainSource, ct);
        }

        mainSource?.BeginPrepare();
        try
        {
            _logger.LogDebug("DuckDBSqlProcessor: Inspecting schema from prepared statement...");
            _resultReader = new DuckDbArrowResultReader(conn, _query, _logger);
            _resultSchema = _resultReader.Prepare();
        }
        finally
        {
            mainSource?.EndPrepare();
        }

        _columns = ArrowSchemaFactory.ToPipeColumns(_resultSchema).ToList();
    }

    // ── Input registration ───────────────────────────────────────────────────────────

    // A single --ref under --edges-only streams directly into a DuckDB TEMP TABLE when its schema can be
    // materialized, avoiding buffering Arrow batches on the managed heap and allowing DuckDB to spill to
    // temp_directory. Multiple --ref sources drain concurrently (wait time dominates), then materialize into
    // TEMP TABLE when their estimated size reaches the spill threshold; all registration mutates the single
    // DuckDB connection sequentially in _refAliases order.
    private async Task RegisterRefTablesAsync(DuckDBConnection conn, CancellationToken ct)
    {
        if (_edgesOnly && _refAliases.Length == 1)
        {
            var (schema, reader) = await OpenChannelAsync(_refChannelAliases[0], ct);
            if (CanMaterializeAsTempTable(schema))
            {
                await ExposeAsync(conn, "TEMP TABLE", Register(conn, _refAliases[0], schema, refBatches: null, reader, ct), ct);
                return;
            }
        }

        var drains = _refChannelAliases.Select(alias => DrainRefAsync(alias, ct)).ToArray();
        try
        {
            await Task.WhenAll(drains);
        }
        catch
        {
            DisposeDrained(drains, from: 0);
            throw;
        }

        var spillThreshold = _memoryLimitBytes is { } limit
            ? DuckDbMemoryBudget.RefSpillThresholdBytes(limit)
            : long.MaxValue;

        for (var i = 0; i < drains.Length; i++)
        {
            var (schema, batches) = drains[i].Result;
            try
            {
                var source = Register(conn, _refAliases[i], schema, batches, stream: null, ct);
                if (CanMaterializeAsTempTable(schema) && EstimateBatchBytes(batches) >= spillThreshold)
                {
                    await ExposeAsync(conn, "TEMP TABLE", source, ct);
                    source.ReleaseRefBatches();
                }
                else
                {
                    await ExposeAsync(conn, "VIEW", source, ct);
                }
            }
            catch
            {
                DisposeDrained(drains, from: i + 1);
                throw;
            }
        }
    }

    private static void DisposeDrained(Task<(Schema Schema, List<RecordBatch> Batches)>[] drains, int from)
    {
        foreach (var drain in drains.Skip(from).Where(d => d.IsCompletedSuccessfully))
            DisposeAll(drain.Result.Batches);
    }

    private static void DisposeAll(List<RecordBatch> batches)
    {
        foreach (var batch in batches)
            batch.Dispose();
    }

    // Materialises a --ref source fully into an in-memory list of RecordBatches.
    // Draining is required because ref tables may be scanned multiple times and inform join cardinality.
    private async Task<(Schema Schema, List<RecordBatch> Batches)> DrainRefAsync(string channelAlias, CancellationToken ct)
    {
        var (schema, reader) = await OpenChannelAsync(channelAlias, ct);
        var batches = new List<RecordBatch>();
        try
        {
            await foreach (var batch in reader.ReadAllAsync(ct))
                batches.Add(batch);
        }
        catch
        {
            DisposeAll(batches);
            throw;
        }

        return (schema, batches);
    }

    // A branch's channel, once the branch has announced its columns.
    private async Task<(Schema Schema, ChannelReader<RecordBatch> Reader)> OpenChannelAsync(string channelAlias, CancellationToken ct)
    {
        var schema = await _registry.WaitForArrowChannelSchemaAsync(channelAlias, ct);
        RefuseNamesDifferingByCase($"columns for stream '{channelAlias}'", schema.FieldsList.Select(f => f.Name));
        var channel = _registry.GetArrowChannel(channelAlias)
            ?? throw new InvalidOperationException($"Arrow channel '{channelAlias}' not found");
        return (schema, channel.Channel.Reader);
    }

    // DuckDB reads an identifier without its case: two names that differ by it alone would be one.
    private static void RefuseNamesDifferingByCase(string what, IEnumerable<string> names)
    {
        var ambiguous = names.GroupBy(n => n.ToLowerInvariant())
            .Where(g => g.Count() > 1)
            .Select(g => $"'{string.Join("' vs '", g)}'")
            .ToList();
        if (ambiguous.Count > 0)
            throw new InvalidOperationException($"Case ambiguity detected in {what}: {string.Join(", ", ambiguous)}");
    }

    private DuckDbArrowTableSource Register(
        DuckDBConnection conn, string alias, Schema schema,
        List<RecordBatch>? refBatches, ChannelReader<RecordBatch>? stream, CancellationToken ct)
    {
        foreach (var field in schema.FieldsList)
        {
            if (ArrowExtensionInfo.TryRead(field, out var extension)
                && extension.Name is not ("arrow.uuid" or "arrow.json" or "arrow.bool8" or "arrow.opaque" or "arrow.parquet.variant"))
            {
                _logger.LogWarning(
                    "DuckDBSqlProcessor: Unhandled canonical Arrow extension '{Extension}' on field '{Field}'. Falling back to physical type.",
                    extension.Name, field.Name);
            }
        }

        var source = new DuckDbArrowTableSource(
            conn.NativeConnection, $"__dtp_scan_{_sources.Count + 1}", alias, schema, refBatches, stream, ct, _logger);
        _sources.Add(source);
        return source;
    }

    // Gives the query its source under the alias it knows it by: a view reads the source in place, a temporary
    // table takes its rows now.
    private Task ExposeAsync(DuckDBConnection conn, string kind, DuckDbArrowTableSource source, CancellationToken ct)
    {
        _logger.LogDebug("DuckDBSqlProcessor: Exposing '{Alias}' as a {Kind} over table function {Function}", source.Alias, kind, source.FunctionName);
        return ExecuteAsync(conn, $"CREATE {kind} {QuoteIdentifier(source.Alias)} AS SELECT * FROM {source.FunctionName}()", ct);
    }

    private static async Task ExecuteAsync(DuckDBConnection conn, string sql, CancellationToken ct)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static bool CanMaterializeAsTempTable(Schema schema) => schema.FieldsList.All(CanMaterializeField);

    private static bool CanMaterializeField(Field field)
        => (!ArrowExtensionInfo.TryRead(field, out var extension) || extension.Is("arrow.uuid"))
            && (field.DataType is not NestedType nested || nested.Fields.All(CanMaterializeField));

    private static long EstimateBatchBytes(List<RecordBatch> batches)
        => batches.Sum(batch => batch.Arrays.Sum(column => EstimateArrayDataBytes(column.Data)));

    private static long EstimateArrayDataBytes(ArrayData? data)
        => data is null
            ? 0
            : (data.Buffers?.Sum(buffer => (long)buffer.Length) ?? 0)
                + (data.Children?.Sum(EstimateArrayDataBytes) ?? 0)
                + EstimateArrayDataBytes(data.Dictionary);

    private static string QuoteIdentifier(string name) => "\"" + name.Replace("\"", "\"\"") + "\"";

    // ── Streaming output ─────────────────────────────────────────────────────────────

    public IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(CancellationToken ct = default)
        => _resultReader?.ReadRecordBatchesAsync(ct) ?? AsyncEnumerable.Empty<RecordBatch>();

    // ── Disposal ──────────────────────────────────────────────────────────────────────

    // DuckDB goes before the registered table sources. Closing the connection after the reader
    // destroys every scan state and releases exported Arrow slices before sources free their
    // converted schemas, logical types, and --ref batches.
    public void Dispose()
    {
        _resultReader?.Dispose();
        _resultReader = null;

        _conn?.Dispose();
        _conn = null;

        foreach (var source in _sources)
            source.Dispose();
        _sources.Clear();

        CleanupSpillDirectory();
    }

    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    private void CleanupSpillDirectory()
    {
        var dir = Interlocked.Exchange(ref _spillDirectory, null);
        if (dir is null) return;
        try
        {
            if (Directory.Exists(dir))
                Directory.Delete(dir, recursive: true);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "DuckDBSqlProcessor: Failed to remove temporary directory '{Directory}'", dir);
        }
    }
}
