using System.Runtime.CompilerServices;
using Apache.Arrow;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using EngineeredWood.Iceberg;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Expressions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Schema = Apache.Arrow.Schema;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// Reads an Iceberg table: the data files of one snapshot, each as the columns of the schema that snapshot is read
/// under, the rows its delete files and deletion vectors name left out.
/// </summary>
/// <remarks>
/// <see cref="OpenAsync"/> asks the catalog, plans the scan and judges the columns before a data file is opened, so a
/// refusal comes at <c>--dry-run</c> as it does at the run. Files are read one after the other, in the order the plan
/// lists them. EngineeredWood reads a row group whole, and the batches handed on are slices of it of at most
/// <see cref="ParquetStreamReader.BatchRows"/> rows, so what the reader holds is one row group. A read writes nothing.
/// </remarks>
public sealed class IcebergStreamReader : IStreamReader
{
    private readonly IcebergTables _tables;
    private readonly long? _snapshot;
    private readonly ILogger _logger;
    private TableMetadata? _metadata;
    private ScanPlan? _plan;

    internal IcebergStreamReader(IcebergTables tables, long? snapshot, ILogger? logger = null)
    {
        _tables = tables;
        _snapshot = snapshot;
        _logger = logger ?? NullLogger.Instance;
    }

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }

    public Schema? Schema { get; private set; }

    /// <exception cref="InvalidOperationException">The catalog holds no such table, or the table no such snapshot.</exception>
    /// <exception cref="NotSupportedException">A column has no type dtpipe reads, named with the way out.</exception>
    public async Task OpenAsync(CancellationToken ct = default)
    {
        var table = await _tables.LoadAsync(ct).ConfigureAwait(false)
                    ?? throw new InvalidOperationException($"There is no Iceberg table {_tables.DisplayName}.");
        _metadata = table.Metadata;
        _plan = await _tables.Explained("read", () => PlanAsync(table.Metadata, ct), ct).ConfigureAwait(false);

        try
        {
            Schema = IcebergColumns.ToArrowSchema(_plan.Schema);
        }
        catch (NotSupportedException ex)
        {
            throw new NotSupportedException(
                ex.Message + " To read the other columns, go through an engine that has the type, DuckDB's iceberg extension among them, and leave it out.", ex);
        }

        Columns = ArrowSchemaFactory.ToPipeColumns(Schema);
        if (_logger.IsEnabled(LogLevel.Debug))
            _logger.LogDebug("Opened Iceberg table {Table} at snapshot {Snapshot}: {Files} files", _tables.DisplayName, _plan.Snapshot?.SnapshotId, _plan.Tasks.Count);
    }

    private async Task<ScanPlan> PlanAsync(TableMetadata metadata, CancellationToken ct)
    {
        var scan = new TableScan(metadata, _tables.Storage);
        if (_snapshot is { } id)
        {
            if (metadata.Snapshots.All(s => s.SnapshotId != id))
                throw new InvalidOperationException(
                    $"The Iceberg table {_tables.DisplayName} has no snapshot {id}: it never had it, or its maintenance has expired it. " +
                    (metadata.CurrentSnapshotId is { } current ? $"Its current snapshot is {current}." : "It has no snapshot yet."));
            scan = scan.UseSnapshot(id);
        }
        return await scan.PlanFilesAsync(ct).ConfigureAwait(false);
    }

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync([EnumeratorCancellation] CancellationToken ct = default)
    {
        if (_plan is null || _metadata is null) throw new InvalidOperationException("Call OpenAsync first.");

        await using var rows = new IcebergTableReader(_metadata, _tables.Storage).ReadAsync(_plan, ct).GetAsyncEnumerator(ct);
        while (await _tables.Explained("read", () => rows.MoveNextAsync().AsTask(), ct).ConfigureAwait(false))
        {
            using var read = Announce(rows.Current);
            for (var start = 0; start < read.Length; start += ParquetStreamReader.BatchRows)
                yield return read.SliceShared(start, Math.Min(ParquetStreamReader.BatchRows, read.Length - start));
        }
    }

    // The batch EngineeredWood read is not disposed: its arrays move to the batch announced, which owns them.
    private RecordBatch Announce(RecordBatch read)
    {
        var arrays = new IArrowArray[read.ColumnCount];
        for (var i = 0; i < arrays.Length; i++)
            arrays[i] = ParquetArrays.Retyped(read.Column(i), Schema!.GetFieldByIndex(i).DataType);

        var announced = new RecordBatch(Schema!, arrays, read.Length);
        try
        {
            for (var i = 0; i < arrays.Length; i++)
                if (HeldCells.Judges(arrays[i].Data.DataType))
                    HeldCells.Require(arrays[i], Schema!.GetFieldByIndex(i).Name);
            return announced;
        }
        catch (Apache.Arrow.Serialization.ArrowValueException fault)
        {
            announced.Dispose();
            throw ColumnValueRefusedException.Unfit(fault, Schema!, $"A record of the Iceberg table {_tables.DisplayName}",
                "Read the table through an engine that takes the value, and cast it there.");
        }
    }

    public ValueTask DisposeAsync() => _tables.DisposeAsync();
}
