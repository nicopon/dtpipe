using System.Runtime.CompilerServices;
using Apache.Arrow;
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
using DtPipe.Processors.Sql;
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
    private int _streamOrdinal;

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

        using (var cmd = conn.CreateCommand())
        {
            // Export Arrow extension types faithfully (UUID -> FixedSizeBinary(16)+arrow.uuid)
            cmd.CommandText = "SET arrow_lossless_conversion = true";
            await cmd.ExecuteNonQueryAsync(ct);

            // Configure a dedicated per-processor spill directory before locking configuration or running --duck-init.
            var escapedSpill = _spillDirectory.Replace("'", "''");
            cmd.CommandText = $"SET temp_directory = '{escapedSpill}'";
            await cmd.ExecuteNonQueryAsync(ct);

            if (_edgesOnly)
            {
                // No file, database, extension or ATTACH: the query reads the channels its branch declares,
                // while DuckDB still spills to its dedicated temporary directory. Memory is bounded from the
                // container quota divided by the configured fragment concurrency so sibling runs stay within
                // the cgroup budget. The configuration is locked so the query cannot turn a setting back.
                if (GC.GetGCMemoryInfo().TotalAvailableMemoryBytes is > 0 and var available
                    && DuckDbMemoryBudget.ComputeMemoryLimitBytes(available, DuckDbMemoryBudget.ConfiguredConcurrency()) is { } limitBytes)
                {
                    _memoryLimitBytes = limitBytes;
                    cmd.CommandText = $"SET memory_limit = '{DuckDbMemoryBudget.ToMegabytes(limitBytes)}MB'";
                    await cmd.ExecuteNonQueryAsync(ct);
                }
                cmd.CommandText = "SET enable_external_access = false";
                await cmd.ExecuteNonQueryAsync(ct);
                cmd.CommandText = $"SET threads = {Environment.ProcessorCount}";
                await cmd.ExecuteNonQueryAsync(ct);
                cmd.CommandText = "SET lock_configuration = true";
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        await DuckInitSqlRunner.RunAsync(conn, _initSql, _resolver, ct);

        ValidateAliases();

        if (_refAliases.Length > 0)
            await RegisterRefTablesAsync(ct);

        DuckDbArrowTableSource? mainSource = null;
        if (!string.IsNullOrEmpty(_mainAlias))
            mainSource = await RegisterStreamingTableAsync(_mainAlias, _mainChannelAlias, ct);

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
    private async Task RegisterRefTablesAsync(CancellationToken ct)
    {
        if (_edgesOnly && _refAliases.Length == 1)
        {
            var alias = _refAliases[0];
            var channelAlias = _refChannelAliases[0];
            var schema = await _registry.WaitForArrowChannelSchemaAsync(channelAlias, ct);
            ValidateSchema(channelAlias, schema);
            if (CanMaterializeAsTempTable(schema))
            {
                var channelTuple = _registry.GetArrowChannel(channelAlias)
                    ?? throw new Exception($"Arrow channel '{channelAlias}' not found");
                WarnUnhandledExtensions(schema);
                var fnName = NextFunctionName();
                var source = DuckDbArrowTableSource.RegisterStream(
                    _conn!.NativeConnection, fnName, alias, schema, channelTuple.Channel.Reader, ct, _logger);
                _sources.Add(source);
                await CreateTempTableAsync(alias, fnName, ct);
                return;
            }
        }

        var drains = _refAliases.Select((_, i) => DrainRefAsync(_refChannelAliases[i], ct)).ToArray();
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
            var taken = false;
            try
            {
                WarnUnhandledExtensions(schema);
                var fnName = NextFunctionName();
                var source = DuckDbArrowTableSource.RegisterRef(_conn!.NativeConnection, fnName, _refAliases[i], schema, batches, _logger);
                _sources.Add(source);
                taken = true;

                if (CanMaterializeAsTempTable(schema) && EstimateBatchBytes(batches) >= spillThreshold)
                {
                    await CreateTempTableAsync(_refAliases[i], fnName, ct);
                    source.ReleaseRefBatches();
                }
                else
                {
                    await CreateSourceViewAsync(_refAliases[i], fnName, ct);
                }
            }
            catch
            {
                if (!taken)
                {
                    foreach (var batch in batches)
                        batch.Dispose();
                }
                DisposeDrained(drains, from: i + 1);
                throw;
            }
        }
    }

    private static void DisposeDrained(Task<(Schema Schema, List<RecordBatch> Batches)>[] drains, int from)
    {
        for (var i = from; i < drains.Length; i++)
        {
            if (!drains[i].IsCompletedSuccessfully) continue;
            foreach (var batch in drains[i].Result.Batches)
                batch.Dispose();
        }
    }

    // Materialises a --ref source fully into an in-memory list of RecordBatches.
    // Draining is required because ref tables may be scanned multiple times and inform join cardinality.
    private async Task<(Schema Schema, List<RecordBatch> Batches)> DrainRefAsync(string channelAlias, CancellationToken ct)
    {
        var schema = await _registry.WaitForArrowChannelSchemaAsync(channelAlias, ct);
        ValidateSchema(channelAlias, schema);
        var channelTuple = _registry.GetArrowChannel(channelAlias)
            ?? throw new Exception($"Arrow channel '{channelAlias}' not found");

        var batches = new List<RecordBatch>();
        try
        {
            await foreach (var batch in channelTuple.Channel.Reader.ReadAllAsync(ct))
                batches.Add(batch);
        }
        catch
        {
            foreach (var batch in batches)
                batch.Dispose();
            throw;
        }

        return (schema, batches);
    }

    private async Task<DuckDbArrowTableSource> RegisterStreamingTableAsync(string alias, string channelAlias, CancellationToken ct)
    {
        var schema = await _registry.WaitForArrowChannelSchemaAsync(channelAlias, ct);
        ValidateSchema(channelAlias, schema);
        var channelTuple = _registry.GetArrowChannel(channelAlias)
            ?? throw new Exception($"Arrow channel '{channelAlias}' not found");

        WarnUnhandledExtensions(schema);
        var fnName = NextFunctionName();
        var source = DuckDbArrowTableSource.RegisterStream(
            _conn!.NativeConnection, fnName, alias, schema, channelTuple.Channel.Reader, ct, _logger);
        _sources.Add(source);
        await CreateSourceViewAsync(alias, fnName, ct);
        return source;
    }

    private string NextFunctionName() => $"__dtp_scan_{Interlocked.Increment(ref _streamOrdinal)}";

    private async Task CreateSourceViewAsync(string alias, string fnName, CancellationToken ct)
    {
        _logger.LogDebug("DuckDBSqlProcessor: Exposing '{Alias}' over table function {Function}", alias, fnName);
        using var cmd = _conn!.CreateCommand();
        cmd.CommandText = $"CREATE VIEW {QuoteIdentifier(alias)} AS SELECT * FROM {fnName}()";
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private async Task CreateTempTableAsync(string alias, string fnName, CancellationToken ct)
    {
        _logger.LogDebug("DuckDBSqlProcessor: Materializing '{Alias}' into TEMP TABLE from {Function}", alias, fnName);
        using var cmd = _conn!.CreateCommand();
        cmd.CommandText = $"CREATE TEMP TABLE {QuoteIdentifier(alias)} AS SELECT * FROM {fnName}()";
        await cmd.ExecuteNonQueryAsync(ct);
    }

    internal static bool CanMaterializeAsTempTable(Schema schema)
    {
        foreach (var field in schema.FieldsList)
        {
            if (!CanMaterializeField(field))
                return false;
        }
        return true;
    }

    private static bool CanMaterializeField(Field field)
    {
        if (field.HasMetadata && field.Metadata.TryGetValue("ARROW:extension:name", out var ext)
            && !string.Equals(ext, "arrow.uuid", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        return field.DataType switch
        {
            StructType s => s.Fields.All(CanMaterializeField),
            ListType l => CanMaterializeField(l.ValueField),
            LargeListType ll => CanMaterializeField(ll.ValueField),
            FixedSizeListType fsl => CanMaterializeField(fsl.ValueField),
            MapType m => CanMaterializeField(m.KeyField) && CanMaterializeField(m.ValueField),
            _ => true,
        };
    }

    internal static long EstimateBatchBytes(IEnumerable<RecordBatch> batches)
    {
        long total = 0;
        foreach (var batch in batches)
        {
            foreach (var column in batch.Arrays)
                total += EstimateArrayDataBytes(column.Data);
        }
        return total;
    }

    private static long EstimateArrayDataBytes(ArrayData? data)
    {
        if (data is null) return 0;
        long total = 0;
        if (data.Buffers is not null)
        {
            foreach (var buffer in data.Buffers)
            {
                if (!buffer.IsEmpty)
                    total += buffer.Length;
            }
        }
        if (data.Children is not null)
        {
            foreach (var child in data.Children)
                total += EstimateArrayDataBytes(child);
        }
        if (data.Dictionary is not null)
            total += EstimateArrayDataBytes(data.Dictionary);
        return total;
    }

    private void WarnUnhandledExtensions(Schema schema)
    {
        foreach (var f in schema.FieldsList)
        {
            if (f.HasMetadata && f.Metadata.TryGetValue("ARROW:extension:name", out var ext)
                && ext is not ("arrow.uuid" or "arrow.json" or "arrow.bool8" or "arrow.opaque" or "arrow.parquet.variant"))
            {
                _logger.LogWarning(
                    "DuckDBSqlProcessor: Unhandled canonical Arrow extension '{Extension}' on field '{Field}'. Falling back to physical type.",
                    ext, f.Name);
            }
        }
    }

    private static string QuoteIdentifier(string name) => "\"" + name.Replace("\"", "\"\"") + "\"";

    // ── Streaming output ─────────────────────────────────────────────────────────────

    public IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(CancellationToken ct = default)
        => _resultReader?.ReadRecordBatchesAsync(ct) ?? EmptyBatches();

    private static async IAsyncEnumerable<RecordBatch> EmptyBatches()
    {
        await Task.CompletedTask;
        yield break;
    }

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

        DisposeSources();
        CleanupSpillDirectory();
    }

    public async ValueTask DisposeAsync()
    {
        _resultReader?.Dispose();
        _resultReader = null;

        if (_conn is not null) { await _conn.DisposeAsync(); _conn = null; }

        DisposeSources();
        CleanupSpillDirectory();
    }

    private void DisposeSources()
    {
        foreach (var source in _sources)
            source.Dispose();
        _sources.Clear();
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

    // ── Helpers ───────────────────────────────────────────────────────────────────────

    private void ValidateAliases()
        => SqlProcessorHelpers.ValidateAliases(_mainChannelAlias, _refChannelAliases);

    private static void ValidateSchema(string alias, Schema schema)
        => SqlProcessorHelpers.ValidateSchema(alias, schema);
}
