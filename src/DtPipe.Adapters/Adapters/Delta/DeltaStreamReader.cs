using System.Runtime.CompilerServices;
using Apache.Arrow;
using DeltaLake;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// Reads a Delta table: the active files of the version its log gives, through <see cref="DeltaDataFiles"/>, each as
/// the table's columns. The table's schema decides the types, a deletion vector removes its rows, column mapping by
/// name gives the logical names and a partition column takes its value from the log.
/// </summary>
/// <remarks>
/// <see cref="OpenAsync"/> replays the log and judges the table (<see cref="DeltaFeatures"/>, as a read) and its
/// columns before a data file is opened, so a refusal comes at <c>--dry-run</c> as it does at the run, and names the
/// way out through DuckDB. Files are read one after the other, in the order of their modification time, then of their
/// path. A read writes nothing under the table.
/// </remarks>
public sealed class DeltaStreamReader : IColumnarStreamReader
{
    private readonly IDeltaStore _store;
    private readonly long? _version;
    private readonly ILogger _logger;
    private DeltaSnapshot? _snapshot;

    internal DeltaStreamReader(IDeltaStore store, long? version, ILogger? logger = null)
    {
        _store = store;
        _version = version;
        _logger = logger ?? NullLogger.Instance;
    }

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }

    public Schema? Schema { get; private set; }

    /// <exception cref="DeltaFeatureRefusedException">A feature in force refuses the read, named with the way out.</exception>
    /// <exception cref="NotSupportedException">A column has no type dtpipe reads, named with the way out.</exception>
    /// <exception cref="InvalidOperationException">The location holds no table, or not the version asked for.</exception>
    public async Task OpenAsync(CancellationToken ct = default)
    {
        var snapshot = await ReadSnapshotAsync(ct).ConfigureAwait(false);
        try
        {
            snapshot.EnsureSupported(DeltaAccess.Read);
            foreach (var column in snapshot.Schema.Fields)
            {
                if (DeltaColumns.ListElementOf(column) is { } element && !ParquetStreamReader.ReadsListOf(element))
                    throw new NotSupportedException(
                        $"Delta column '{column.Name}' is of type {column.Type.Spell()}, whose data files dtpipe does not read: " +
                        "it reads a list of numbers, booleans, dates and timestamps only.");
            }
            Schema = DeltaColumns.ToArrowSchema(snapshot.Schema);
        }
        catch (DeltaFeatureRefusedException ex)
        {
            throw new DeltaFeatureRefusedException(ex.Features, ex.Message + WayOut());
        }
        catch (NotSupportedException ex)
        {
            throw new NotSupportedException(ex.Message + WayOut(), ex);
        }

        Columns = ArrowSchemaFactory.ToPipeColumns(Schema);
        _snapshot = snapshot;
        if (_logger.IsEnabled(LogLevel.Debug))
            _logger.LogDebug("Opened Delta table {Location} at version {Version}: {Files} files", _store.Location, snapshot.Version, snapshot.Files.Count);
    }

    private async Task<DeltaSnapshot> ReadSnapshotAsync(CancellationToken ct)
    {
        if (_version is not { } version)
        {
            return await DeltaLogReplay.ReadLatestAsync(_store, ct).ConfigureAwait(false)
                   ?? throw new InvalidOperationException($"'{_store.Location}' holds no Delta table: its _delta_log has no commit.");
        }

        if (version < 0) throw new ArgumentException($"--delta-version {version} is no version: a version is 0 or more.");

        DeltaSnapshot? snapshot;
        try
        {
            snapshot = await DeltaLogReplay.ReadAtAsync(_store, version, ct).ConfigureAwait(false);
        }
        catch (InvalidDataException ex)
        {
            throw new InvalidOperationException(
                $"Version {version} of the Delta table at '{_store.Location}' cannot be read, its log being incomplete " +
                $"(the log's retention deletes the commits of old versions): {ex.Message}", ex);
        }

        if (snapshot is null)
            throw new InvalidOperationException(
                $"Version {version} of the Delta table at '{_store.Location}' is not there: its log keeps no commit and no checkpoint " +
                "up to it, which the log's retention deletes for old versions.");
        if (snapshot.Version != version)
            throw new InvalidOperationException(
                $"Version {version} of the Delta table at '{_store.Location}' does not exist: the table is at version {snapshot.Version}.");
        return snapshot;
    }

    private string WayOut()
        => " To read it anyway, go through DuckDB's delta extension: dtpipe -i duck::memory: --duck-init \"INSTALL delta; LOAD delta\" " +
           $"--query \"SELECT * FROM delta_scan('{_store.Location}')\".";

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync([EnumeratorCancellation] CancellationToken ct = default)
    {
        var snapshot = _snapshot ?? throw new InvalidOperationException("Call OpenAsync first.");
        // A mapped table names its columns, in the files and in the partition values, by their physical names.
        var physical = snapshot.Metadata.Configuration.GetValueOrDefault("delta.columnMapping.mode") == "name"
            ? snapshot.Schema.Fields.ToDictionary(f => f.Name, f => f.PhysicalName!, StringComparer.Ordinal)
            : null;
        var partitionColumns = snapshot.Metadata.PartitionColumns;

        var files = snapshot.Files.Values.OrderBy(f => f.ModificationTime).ThenBy(f => f.Path, StringComparer.Ordinal);
        foreach (var file in files)
        {
            ct.ThrowIfCancellationRequested();

            var partitions = partitionColumns.Count == 0
                ? null
                : partitionColumns.ToDictionary(
                    name => name,
                    name => file.PartitionValues.GetValueOrDefault(physical?.GetValueOrDefault(name) ?? name),
                    StringComparer.Ordinal);

            var deleted = file.DeletionVector is { } vector
                ? await DeltaDeletionVectors.LoadAsync(_store, vector, file.Path, ct).ConfigureAwait(false)
                : null;

            var read = new DeltaFileRead(physical, partitions, deleted);
            await foreach (var batch in DeltaDataFiles.ReadAsync(_store, file, snapshot.Schema, read, declaredNullability: true, ct).ConfigureAwait(false))
                yield return batch;
        }
    }

    public async IAsyncEnumerable<ReadOnlyMemory<object?[]>> ReadBatchesAsync(
        int batchSize, [EnumeratorCancellation] CancellationToken ct = default)
    {
        await foreach (var batch in ReadRecordBatchesAsync(ct).ConfigureAwait(false))
        {
            using (batch)
            {
                foreach (var rows in ArrowRowConverter.FlattenBatch(batch, batchSize))
                    yield return rows;
            }
        }
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
