using System.Reflection;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using DeltaLake;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Models;
using Microsoft.Extensions.Logging;
using Parquet.Schema;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// Writes a run into a Delta table: Parquet data files under the table's root, then one commit that adds them, and for
/// an Upsert removes the files it rewrote.
/// </summary>
/// <remarks>
/// <para>
/// <b>The table is judged before anything is written, by the sample as by the run.</b>
/// <see cref="RefuseAgainstTargetAsync"/> reads the log, judges the table's features, its partitions, the columns, the
/// key and the wall-clock option (<see cref="DeltaWritePlan"/>), and creates nothing, a table that does not exist
/// included; what it read is kept for <see cref="InitializeAsync"/>, which judges again only when it was not asked. A
/// refusal that needs the schema alone is <see cref="RefuseColumns"/>'s.
/// </para>
/// <para>
/// <b>A run creates at most one version.</b> The data files are written first, unseen by any reader since no commit
/// names them. <see cref="CompleteAsync"/> closes them and creates the next version only if no other
/// writer has (<see cref="IDeltaStore.CreateIfAbsentAsync"/>): that is the run's one publication, never made on a flush
/// or a disposal. A failed or cancelled run commits nothing, and <see cref="DisposeAsync"/> deletes its files as best
/// it can. An Append with no row into an existing table creates no version, nor does an Upsert or an Ignore that adds
/// and removes nothing; any other run creates exactly one.
/// </para>
/// <para>
/// <b>Conflicts.</b> The version a run commits is the one after the version it read. When another writer has taken
/// it, the commits in between are read: an Append, which reads none of the table's data, tries the next version, up
/// to <see cref="MaxCommitAttempts"/> times, as long as none of them changed the protocol or the metadata, which its
/// files were written against. Every other run fails, naming the version that won: a run that creates the table, a
/// Truncate and a Recreate remove or replace what another writer may have just added, and an Upsert or an Ignore
/// decided which rows to replace or leave out from the version it read.
/// </para>
/// <para>
/// <b>Upsert and Ignore</b> match rows by the key <c>--key</c> names. The source's rows go to data files as they come,
/// as an Append's do, and their keys into a set held in memory, which refuses a null key, a key given twice and a set
/// past <see cref="KeyBudgetBytes"/>, each stopping the run. Once the source has ended, the table's files whose
/// statistics may hold one of those keys are read (<see cref="DeltaKeySet.MayHold"/>, <see cref="DeltaDataFiles"/>).
/// An Upsert rewrites each that holds one without the rows of those keys, every row of a key included, and removes it
/// in the version that adds its rewrite and the source's rows. An Ignore notes the keys the table holds already and
/// rewrites its own files, which no commit names yet, without the source's rows of those keys; the table's files are
/// never rewritten. A candidate is read once up to its first matching row before it is rewritten, so a file that holds
/// none is read and left.
/// </para>
/// <para>
/// <b>Files.</b> Batches gather into a row group until they hold <see cref="RowGroupBytes"/> of Arrow buffers, and a
/// file is closed once it reaches <see cref="TargetFileBytes"/>: a reader's cost and a lakehouse's limits grow with
/// the number of row groups and files. Every timestamp is INT64 microseconds, adjusted to UTC for a <c>timestamp</c>
/// column and not for a <c>timestamp_ntz</c>; never INT96. Each file carries its statistics (<see cref="DeltaFileStats"/>).
/// </para>
/// <para>
/// <b>The engine's compatibility report does not judge the table</b> (<see cref="RequiresTargetInspection"/> is false):
/// its tolerant mode would skip a column a Delta table refuses, and a decimal of another width is refused by
/// <see cref="DeltaWritePlan"/> before a value could be rounded. No hook runs: a Delta table has no command to run.
/// </para>
/// </remarks>
internal sealed class DeltaDataWriter : IColumnarDataWriter, ISchemaInspector, IColumnTypeGate, ITargetGate, IKeyValidator, IHoldsDeclaredColumns
{
    /// <summary>The Arrow buffers a row group gathers before it is written.</summary>
    internal const long RowGroupBytes = 64L * 1024 * 1024;

    /// <summary>The size past which a data file is closed and the next one opened.</summary>
    internal const long TargetFileBytes = 512L * 1024 * 1024;

    internal const int MaxCommitAttempts = 10;

    /// <summary>
    /// The memory the keys of an Upsert's or an Ignore's source may take, as <see cref="DeltaKeyColumns.Footprint"/>
    /// counts it. A source past it stops the run: the keys are held whole, never spilled to disk.
    /// </summary>
    internal const long KeyBudgetBytes = 512L * 1024 * 1024;

    private readonly IDeltaStore _store;
    private readonly DeltaWriteStrategy _strategy;
    private readonly DeltaWallClock? _wallClock;
    private readonly string? _key;
    private readonly long _rowGroupBytes;
    private readonly long _targetFileBytes;
    private readonly long _keyBudgetBytes;
    private readonly ILogger? _logger;

    private DeltaSnapshot? _snapshot;
    private DeltaWritePlan? _plan;
    private Schema? _judged;
    private IReadOnlyList<PipeColumnInfo>? _fileColumns;
    private IReadOnlyList<DeltaType>? _sourceTypes;
    // The schema of the last batch judged: a batch of the same one is not judged again.
    private Schema? _batchJudged;
    private long _rowsReceived;

    private DeltaKeySet? _keys;
    private long _keyBytes;

    private readonly List<FileSink> _sinks = [];
    private FileSink? _sink;
    private readonly List<string> _written = [];
    private readonly List<DeltaAddFile> _removed = [];
    private bool _completed;

    public DeltaDataWriter(IDeltaStore store, DeltaWriterOptions options, ILogger? logger = null)
        : this(store, options, RowGroupBytes, TargetFileBytes, logger)
    {
    }

    /// <summary>
    /// A writer whose row groups and files close at other sizes, and whose keys take another budget, for a test that
    /// needs several of each or a budget it can pass.
    /// </summary>
    internal DeltaDataWriter(
        IDeltaStore store, DeltaWriterOptions options, long rowGroupBytes, long targetFileBytes, ILogger? logger = null,
        long keyBudgetBytes = KeyBudgetBytes)
    {
        _logger = logger;
        _store = store;
        _strategy = options.Strategy ?? DeltaWriteStrategy.Append;
        _wallClock = options.WallClock;
        _key = options.Key;
        _rowGroupBytes = rowGroupBytes;
        _targetFileBytes = targetFileBytes;
        _keyBudgetBytes = keyBudgetBytes;
    }

    public bool RequiresTargetInspection => false;

    /// <summary>The table's columns, with each decimal's width, as its latest version holds them. Reads the log only.</summary>
    public async Task<TargetSchemaInfo?> InspectTargetAsync(CancellationToken ct = default)
    {
        var snapshot = await DeltaLogReplay.ReadLatestAsync(_store, ct).ConfigureAwait(false);
        if (snapshot is null) return new TargetSchemaInfo([], false, null, null, null);

        var columns = snapshot.Schema.Fields.Select(f =>
        {
            Type? clr = null;
            try { clr = ArrowTypeMapper.GetClrTypeFromField(DeltaColumns.ToArrowField(f)); }
            catch (NotSupportedException) { }
            var (precision, scale) = f.Type is DeltaDecimalType d ? (d.Precision, d.Scale) : ((int?)null, (int?)null);
            return new TargetColumnInfo(f.Name, f.Type.Spell(), clr, f.Nullable, IsPrimaryKey: false, IsUnique: false,
                Precision: precision, Scale: scale, IsCaseSensitive: true);
        }).ToList();

        var records = snapshot.Files.Values.Select(RecordsOf).ToList();
        return new TargetSchemaInfo(
            columns, true,
            records.All(r => r is not null) ? records.Sum(r => r!.Value) : null,
            snapshot.Files.Values.Sum(f => f.Size),
            null);
    }

    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Schema schema) => DeltaColumns.RefuseColumns(schema);

    public string? GetWriteStrategy() => _strategy.ToString();

    public IReadOnlyList<string>? GetRequestedPrimaryKeys() => KeyHelper.ParseKeySpec(_key);

    public bool RequiresPrimaryKey() => DeltaWritePlan.IsKeyed(_strategy);

    /// <summary>
    /// What the table, as it stands, refuses of a run that brings <paramref name="schema"/>: a feature in force, a
    /// partitioning, a column name, a column missing, added or of another type, a wall clock with no way to be stored, a
    /// key missing or of a list, a file whose deletion vector a keyed run would have to apply.
    /// Reads the log alone and creates nothing. When it refuses nothing, the table it read and the plan it made are kept
    /// for <see cref="InitializeAsync"/>.
    /// </summary>
    public async Task<IReadOnlyList<TargetRefusal>> RefuseAgainstTargetAsync(Schema schema, CancellationToken ct = default)
    {
        DeltaSnapshot? snapshot;
        try
        {
            snapshot = await DeltaLogReplay.ReadLatestAsync(_store, ct).ConfigureAwait(false);
        }
        catch (DeltaFeatureRefusedException refused)
        {
            return [new TargetRefusal(null, refused.Message)];
        }

        var (plan, refusals) = DeltaWritePlan.Judge(snapshot, schema, _strategy, GetRequestedPrimaryKeys(), _wallClock, DateTimeOffset.UtcNow);
        (_snapshot, _plan, _judged) = (snapshot, plan, plan is null ? null : schema);
        return refusals;
    }

    public async ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        // The engine asked the gate with the columns it hands over here; a caller that did not is judged now.
        if (_judged is null || !_judged.FieldsList.Select(f => f.Name).SequenceEqual(columns.Select(c => c.Name)))
        {
            var refusals = await RefuseAgainstTargetAsync(ArrowSchemaFactory.Create(columns), ct).ConfigureAwait(false);
            if (refusals.Count > 0)
                throw new TargetRefusedException(DeltaWriterDescriptor.Name, refusals,
                    $"The Delta table at '{_store.Location}' refuses this run as it stands, and nothing was written:" + Environment.NewLine +
                    string.Join(Environment.NewLine, refusals.Select(r => r.Column is null ? $"  {r.Reason}" : $"  '{r.Column}': {r.Reason}")));
        }

        _sourceTypes = _judged!.FieldsList.Select(DeltaColumns.TypeOf).ToList();
        _fileColumns = DeltaColumns.ToPipeColumns(_plan!.Schema);
        _removed.AddRange(_plan.Removed);
        _sink = NewSink();
        if (DeltaWritePlan.IsKeyed(_strategy))
            _keys = new DeltaKeySet(new DeltaKeyColumns(_plan.Schema, _plan.Key));
    }

    public async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_plan is null) { batch.Dispose(); throw new InvalidOperationException("Call InitializeAsync first."); }

        RecordBatch ordered;
        try
        {
            ct.ThrowIfCancellationRequested();
            if (!ReferenceEquals(batch.Schema, _batchJudged))
            {
                RefuseWhatTheColumnsDidNotAnnounce(batch.Schema);
                _batchJudged = batch.Schema;
            }

            RefuseNulls(batch);
            ordered = InTableOrder(batch);
        }
        catch
        {
            batch.Dispose();
            throw;
        }
        if (!ReferenceEquals(ordered, batch)) batch.Dispose();

        try
        {
            if (_keys is not null) AddKeys(ordered);
        }
        catch
        {
            ordered.Dispose();
            throw;
        }

        _rowsReceived += ordered.Length;
        await _sink!.AddAsync(ordered, ct).ConfigureAwait(false);
    }

    public async ValueTask CompleteAsync(CancellationToken ct = default)
    {
        if (_plan is null) throw new InvalidOperationException("Call InitializeAsync first.");

        await _sink!.CloseAsync(ct).ConfigureAwait(false);

        if (_keys is not null && _rowsReceived > 0 && !_plan.CreatesTable)
        {
            if (_strategy == DeltaWriteStrategy.Upsert) await ReplaceMatchedRowsAsync(ct).ConfigureAwait(false);
            else await LeaveOutMatchedRowsAsync(ct).ConfigureAwait(false);
        }

        var added = Added();
        var changesNothing = _strategy switch
        {
            DeltaWriteStrategy.Append => !_plan.CreatesTable && added.Count == 0,
            DeltaWriteStrategy.Upsert or DeltaWriteStrategy.Ignore => added.Count == 0 && _removed.Count == 0,
            _ => false
        };
        if (changesNothing)
        {
            _completed = true;
            return;
        }

        ct.ThrowIfCancellationRequested();
        var version = await CommitAsync(added, ct).ConfigureAwait(false);
        _completed = true;
        await CheckpointAsync(version, ct).ConfigureAwait(false);
    }

    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
        => throw new NotSupportedException("A Delta table runs no command: hooks are not supported for delta targets.");

    public async ValueTask DisposeAsync()
    {
        foreach (var sink in _sinks)
            await sink.DisposeAsync().ConfigureAwait(false);

        if (_completed) return;
        foreach (var key in _written)
        {
            try { await _store.DeleteAsync(key, CancellationToken.None).ConfigureAwait(false); }
            catch { /* best effort: no commit names the file, so no reader sees it */ }
        }
    }

    /// <summary>
    /// A batch is what the files receive: a column that arrives as a type the gate refuses, or as another Delta type than
    /// the columns announced, is refused, the first batch before a file exists. A <c>--merge</c> hands on each branch's
    /// batches under their own fields: a decimal of another width or a timestamp of another unit, a zone on both or on
    /// neither, goes into the column the announcement fixed, the engine having refused a value that column would not keep
    /// (<c>TargetColumnGuard</c>). A wall clock where the column holds instants, or the reverse, is refused, as the plan
    /// refuses it from a schema.
    /// </summary>
    private void RefuseWhatTheColumnsDidNotAnnounce(Schema schema)
    {
        var refusals = DeltaColumns.RefuseColumns(schema)
            .Where(r => !IntoAnnounced(OrdinalOf(schema, r.Received), r.Received))
            .ToList();
        for (var i = 0; i < schema.FieldsList.Count; i++)
        {
            var field = schema.GetFieldByIndex(i);
            if (refusals.Any(r => ReferenceEquals(r.Received, field)) || IntoAnnounced(i, field)) continue;

            DeltaType? type = null;
            try { type = DeltaColumns.TypeOf(field); }
            catch (NotSupportedException) { }

            if (type != _sourceTypes![i])
                refusals.Add(new ColumnTypeRefusal(field, [DeltaColumns.ToArrowField(new DeltaStructField(field.Name, _sourceTypes[i], true)).DataType]));
        }

        if (refusals.Count > 0)
            throw new ColumnTypeRefusedException(DeltaWriterDescriptor.Name, refusals,
                "The delta writer received columns of other types than announced: " +
                string.Join(", ", refusals.Select(r => $"'{r.Received.Name}' ({r.Received.DataType.Name})")));
    }

    private static int OrdinalOf(Schema schema, Apache.Arrow.Field field)
    {
        for (var i = 0; i < schema.FieldsList.Count; i++)
            if (ReferenceEquals(schema.GetFieldByIndex(i), field)) return i;
        return -1;
    }

    // A decimal of another width than the announced column, or a timestamp of another unit with a zone where it has one.
    private bool IntoAnnounced(int ordinal, Apache.Arrow.Field field)
    {
        if (ordinal < 0 || ordinal >= _judged!.FieldsList.Count) return false;
        var announced = _judged.GetFieldByIndex(ordinal);
        if (ReferenceEquals(announced, field)) return false;
        return (announced.DataType, field.DataType) switch
        {
            (Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type, Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type) => true,
            (TimestampType a, TimestampType b) => string.IsNullOrEmpty(a.Timezone) == string.IsNullOrEmpty(b.Timezone),
            _ => false
        };
    }

    /// <summary>
    /// A null the file would not hold as one: in a column the table declares not nullable, in a list whose elements
    /// it declares not nullable, and in a binary column, which the Parquet encoder writes as an empty binary.
    /// </summary>
    private void RefuseNulls(RecordBatch batch)
    {
        for (var c = 0; c < _plan!.Schema.Fields.Count; c++)
        {
            var column = _plan.Schema.Fields[c];
            var array = batch.Column(_plan.SourceIndex[c]);
            var field = batch.Schema.GetFieldByIndex(_plan.SourceIndex[c]);

            string? problem = null, remedy = null;
            if (!column.Nullable && array.NullCount > 0)
                (problem, remedy) = ("holds a null, which the table's column does not take",
                    "Filter out or replace the nulls in --sql before the writer.");
            else if (column.Type is DeltaArrayType { ContainsNull: false } && array is ListArray { Values.NullCount: > 0 })
                (problem, remedy) = ("holds a list with a null element, which the table's column does not take",
                    "Remove the null elements in --sql before the writer.");
            else if (column.Type is DeltaPrimitiveType { Name: "binary" } && array.NullCount > 0)
                (problem, remedy) = ("holds a null, which dtpipe's Parquet encoder would write as an empty binary",
                    "Replace the nulls in --sql before the writer, as in COALESCE(col, ''::BLOB), or filter them out.");
            if (problem is null) continue;

            var row = Enumerable.Range(0, array.Length).First(i => problem.Contains("element")
                ? ((ListArray)array).GetSlicedValues(i) is { NullCount: > 0 }
                : array.IsNull(i));
            throw new ColumnValueRefusedException($"Record {_rowsReceived + row + 1}", column.Name,
                ColumnValueRefusedException.TypeOf(field), problem, remedy!);
        }
    }

    /// <summary>The batch with its columns in the table's order, its own when they already are.</summary>
    private RecordBatch InTableOrder(RecordBatch batch)
    {
        var index = _plan!.SourceIndex;
        if (index.Select((source, position) => source == position).All(same => same) && index.Count == batch.ColumnCount)
            return batch;

        var fields = index.Select(i => batch.Schema.GetFieldByIndex(i));
        var arrays = index.Select(i => ArrowOwnership.RetainArray(batch.Column(i)));
        return new RecordBatch(new Schema(fields, batch.Schema.Metadata), arrays, batch.Length);
    }

    /// <summary>
    /// Adds the keys of a batch in the table's columns to the source's set: a null key, a key the set holds already and
    /// a set past the budget stop the run before the batch is written.
    /// </summary>
    private void AddKeys(RecordBatch batch)
    {
        var columns = _keys!.Columns;
        var keys = columns.Read(batch);
        for (var row = 0; row < keys.Length; row++)
        {
            var record = _rowsReceived + row + 1;
            if (keys[row].Key is not { } key)
            {
                var column = columns.Fields[keys[row].NullColumn];
                var position = _plan!.Key[keys[row].NullColumn];
                throw new ColumnValueRefusedException($"Record {record}", column.Name,
                    ColumnValueRefusedException.TypeOf(batch.Schema.GetFieldByIndex(position)),
                    $"holds a null in a column of --key, which matches no row: {Article} {_strategy} needs a key in every row",
                    "Filter out the rows whose key is null in --sql before the writer, or give them a key.");
            }

            if (!_keys.Add(key))
                throw new DeltaKeyRefusedException(
                    $"Record {record} carries the key of an earlier record of the source, in --key {columns.Names}: {Article} {_strategy} " +
                    "takes one row per key, since each of two would match the same rows of the table, and this run committed nothing. " +
                    $"Keep one row per key in --sql before the writer, as in QUALIFY row_number() OVER (PARTITION BY {string.Join(", ", columns.Fields.Select(f => f.Name))}) = 1.");

            _keyBytes += DeltaKeyColumns.Footprint(key, columns.Fields.Count);
            if (_keyBytes > _keyBudgetBytes)
                throw new DeltaKeyRefusedException(
                    $"The keys of the source, in --key {columns.Names}, take more than {Size(_keyBudgetBytes)} by record {record}, " +
                    $"the memory {Article} {_strategy} holds them in, and this run committed nothing. Split the source into runs of fewer " +
                    "keys, a range of the key in --sql each, or replace the table's rows with --strategy Truncate.");
        }
    }

    private static string Size(long bytes) => bytes % (1024 * 1024) == 0 ? $"{bytes / (1024 * 1024)} MB" : $"{bytes} bytes";

    private string Article => _strategy == DeltaWriteStrategy.Upsert || _strategy == DeltaWriteStrategy.Ignore ? "an" : "a";

    /// <summary>
    /// An Upsert's match: each file of the table that holds a key of the source is rewritten without the rows of those
    /// keys, and removed in the run's version.
    /// </summary>
    private async Task ReplaceMatchedRowsAsync(CancellationToken ct)
    {
        var rewrite = NewSink();
        foreach (var file in _snapshot!.Files.Values)
        {
            if (!_keys!.MayHold(file) || !await HoldsAnyAsync(file, _keys, ct).ConfigureAwait(false)) continue;
            await RewriteWithoutAsync(file, _keys, rewrite, ct).ConfigureAwait(false);
            _removed.Add(file);
        }
        await rewrite.CloseAsync(ct).ConfigureAwait(false);
    }

    /// <summary>
    /// An Ignore's match: the keys of the source the table holds already are noted from its files, then the run's own
    /// files, which no version names yet, are rewritten without the rows of those keys. No file of the table changes.
    /// </summary>
    private async Task LeaveOutMatchedRowsAsync(CancellationToken ct)
    {
        var present = new DeltaKeySet(_keys!.Columns);
        foreach (var file in _snapshot!.Files.Values)
        {
            if (!_keys.MayHold(file)) continue;
            await foreach (var batch in DeltaDataFiles.ReadAsync(_store, file, _plan!.Schema, ct).ConfigureAwait(false))
            {
                using (batch)
                {
                    foreach (var (key, _) in _keys.Columns.Read(batch))
                        if (key is { } k && _keys.Contains(k)) present.Add(k);
                }
            }
        }
        if (present.Count == 0) return;

        var rewrite = NewSink();
        foreach (var own in _sink!.Added.ToList())
        {
            if (!present.MayHold(own) || !await HoldsAnyAsync(own, present, ct).ConfigureAwait(false)) continue;
            await RewriteWithoutAsync(own, present, rewrite, ct).ConfigureAwait(false);
            _sink.Added.Remove(own);
            await _store.DeleteAsync(own.Path, ct).ConfigureAwait(false);
        }
        await rewrite.CloseAsync(ct).ConfigureAwait(false);
    }

    /// <summary>True when a row of <paramref name="file"/> has a key of <paramref name="keys"/>; reads up to the first.</summary>
    private async Task<bool> HoldsAnyAsync(DeltaAddFile file, DeltaKeySet keys, CancellationToken ct)
    {
        await foreach (var batch in DeltaDataFiles.ReadAsync(_store, file, _plan!.Schema, ct).ConfigureAwait(false))
        {
            using (batch)
            {
                foreach (var (key, _) in keys.Columns.Read(batch))
                    if (key is { } k && keys.Contains(k)) return true;
            }
        }
        return false;
    }

    /// <summary>Writes the rows of <paramref name="file"/> whose key <paramref name="keys"/> does not hold into <paramref name="sink"/>.</summary>
    private async Task RewriteWithoutAsync(DeltaAddFile file, DeltaKeySet keys, FileSink sink, CancellationToken ct)
    {
        await foreach (var batch in DeltaDataFiles.ReadAsync(_store, file, _plan!.Schema, ct).ConfigureAwait(false))
        {
            bool[] drop;
            try
            {
                drop = keys.Columns.Read(batch).Select(r => r.Key is { } k && keys.Contains(k)).ToArray();
            }
            catch
            {
                batch.Dispose();
                throw;
            }
            if (DeltaDataFiles.Keep(batch, drop) is not { } kept) continue;
            try
            {
                RefuseNullBinaries(kept, file.Path);
            }
            catch
            {
                kept.Dispose();
                throw;
            }
            await sink.AddAsync(kept, ct).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// A null in a binary column of a rewritten row: dtpipe's Parquet encoder would write it as an empty binary, so the
    /// row would not keep its value.
    /// </summary>
    private void RefuseNullBinaries(RecordBatch batch, string path)
    {
        for (var c = 0; c < _plan!.Schema.Fields.Count; c++)
        {
            var column = _plan.Schema.Fields[c];
            if (column.Type is not DeltaPrimitiveType { Name: "binary" } || batch.Column(c).NullCount == 0) continue;
            throw new ColumnValueRefusedException($"Data file '{path}' of the table", column.Name,
                ColumnValueRefusedException.TypeOf(batch.Schema.GetFieldByIndex(c)),
                $"holds a null in a row {Article} {_strategy} would rewrite, which dtpipe's Parquet encoder writes as an empty binary",
                "This run committed nothing. Replace the table's rows with --strategy Truncate, or rewrite those rows with the engine that wrote them.");
        }
    }

    /// <summary>Every file the run adds: the source's and those rewritten from another.</summary>
    private List<DeltaAddFile> Added() => _sinks.SelectMany(s => s.Added).ToList();

    private FileSink NewSink()
    {
        var sink = new FileSink(this);
        _sinks.Add(sink);
        return sink;
    }

    /// <summary>
    /// Batches of the table's columns gathered into row groups and data files: each batch is taken, and disposed once
    /// written; each file closed is an <c>add</c> of <see cref="Added"/>.
    /// </summary>
    private sealed class FileSink(DeltaDataWriter writer) : IAsyncDisposable
    {
        private readonly List<RecordBatch> _pending = [];
        private long _pendingBytes;
        private DataFile? _file;

        public List<DeltaAddFile> Added { get; } = [];

        public async ValueTask AddAsync(RecordBatch batch, CancellationToken ct)
        {
            // A row group gathers batches of one schema: arrays of two decimal scales or two time units do not concatenate.
            if (_pending.Count > 0 && !OneSchema(_pending[^1].Schema, batch.Schema))
            {
                try { await FlushRowGroupAsync(ct).ConfigureAwait(false); }
                catch { batch.Dispose(); throw; }
            }

            _pending.Add(batch);
            _pendingBytes += batch.Arrays.Sum(a => BufferBytes(a.Data));
            if (_pendingBytes >= writer._rowGroupBytes)
                await FlushRowGroupAsync(ct).ConfigureAwait(false);
        }

        public async ValueTask CloseAsync(CancellationToken ct)
        {
            await FlushRowGroupAsync(ct).ConfigureAwait(false);
            if (_file is not null) await CloseFileAsync(ct).ConfigureAwait(false);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var batch in _pending) batch.Dispose();
            _pending.Clear();

            if (_file is not null)
            {
                try { await _file.Writer.DisposeAsync().ConfigureAwait(false); }
                catch { /* the writer deletes the file */ }
                _file = null;
            }
        }

        private static bool OneSchema(Schema a, Schema b)
        {
            if (ReferenceEquals(a, b)) return true;
            for (var c = 0; c < a.FieldsList.Count; c++)
                if (ArrowTypeSignature.Of(a.GetFieldByIndex(c).DataType) != ArrowTypeSignature.Of(b.GetFieldByIndex(c).DataType)) return false;
            return true;
        }

        private async ValueTask FlushRowGroupAsync(CancellationToken ct)
        {
            if (_pending.Count == 0) return;

            RecordBatch rowGroup;
            if (_pending.Count == 1)
            {
                rowGroup = _pending[0];
            }
            else
            {
                var columns = new IArrowArray[_pending[0].ColumnCount];
                for (var c = 0; c < columns.Length; c++)
                    columns[c] = ArrowArrayConcatenator.Concatenate(_pending.Select(b => b.Column(c)).ToList());
                rowGroup = new RecordBatch(_pending[0].Schema, columns, _pending.Sum(b => b.Length));
                foreach (var batch in _pending) batch.Dispose();
            }
            _pending.Clear();
            _pendingBytes = 0;

            DataFile file;
            try
            {
                file = _file ??= await OpenFileAsync(ct).ConfigureAwait(false);
                file.Stats.Add(rowGroup);
            }
            catch
            {
                rowGroup.Dispose();
                throw;
            }

            // The Parquet writer takes the batch and disposes it.
            await file.Writer.WriteRecordBatchAsync(rowGroup, ct).ConfigureAwait(false);
            if (file.Output.Written >= writer._targetFileBytes)
                await CloseFileAsync(ct).ConfigureAwait(false);
        }

        private async ValueTask<DataFile> OpenFileAsync(CancellationToken ct)
        {
            var key = $"part-{writer._written.Count:D5}-{Guid.NewGuid()}-c000.snappy.parquet";
            writer._written.Add(key);
            var output = new CountingOutput(writer._store.OpenWrite(key));
            var parquet = new ParquetDataWriter(output.AsWriterOutput(), DeltaDataField);
            var file = new DataFile(key, output, parquet, new DeltaFileStats(writer._plan!.Schema));
            try
            {
                await parquet.InitializeAsync(writer._fileColumns!, ct).ConfigureAwait(false);
            }
            catch
            {
                await parquet.DisposeAsync().ConfigureAwait(false);
                throw;
            }
            return file;
        }

        private async ValueTask CloseFileAsync(CancellationToken ct)
        {
            var file = _file!;
            await file.Writer.CompleteAsync(ct).ConfigureAwait(false);
            _file = null;
            await file.Writer.DisposeAsync().ConfigureAwait(false);

            Added.Add(new DeltaAddFile
            {
                Path = file.Key,
                PartitionValues = new Dictionary<string, string?>(),
                Size = file.Output.Written,
                ModificationTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                DataChange = true,
                Stats = file.Stats.ToJson(),
            });
        }
    }

    /// <summary>
    /// The Parquet field of a column whose encoding Delta fixes: a wall clock is INT64 microseconds not adjusted to
    /// UTC, where the Parquet writer's own choice would be INT96. Every other column keeps the Parquet writer's field,
    /// which an instant already gets as INT64 microseconds adjusted to UTC.
    /// </summary>
    private static DataField? DeltaDataField(PipeColumnInfo column)
        => (Nullable.GetUnderlyingType(column.ClrType) ?? column.ClrType) == typeof(DateTime)
            ? new DateTimeDataField(column.Name, DateTimeFormat.Timestamp, isAdjustedToUTC: false, unit: DateTimeTimeUnit.Micros, isNullable: true)
            : null;

    private async ValueTask<long> CommitAsync(IReadOnlyList<DeltaAddFile> added, CancellationToken ct)
    {
        var version = (_snapshot?.Version ?? -1) + 1;
        for (var attempt = 1; ; attempt++)
        {
            var content = DeltaLogJson.WriteActions(Actions(added, DateTimeOffset.UtcNow));
            // Not cancellable once begun: the version is created whole or not at all.
            if (await _store.CreateIfAbsentAsync(DeltaLogFile.CommitKey(version), content, CancellationToken.None).ConfigureAwait(false))
                return version;

            var (latest, changed) = await CommitsSinceAsync(version, ct).ConfigureAwait(false);
            var location = _store.Location;
            if (_plan!.CreatesTable)
                throw new DeltaCommitConflictException(
                    $"Another writer created the Delta table at '{location}' while this run wrote it: version {version} is taken, " +
                    "and this run committed nothing. Run it again to write into the table that writer created.");
            if (_strategy != DeltaWriteStrategy.Append)
                throw new DeltaCommitConflictException(
                    $"Another writer committed version {version} of the Delta table at '{location}' first, and {Article} {_strategy} " +
                    $"{ConflictReason}: this run committed nothing. Run it again.");
            if (changed is { } at)
                throw new DeltaCommitConflictException(
                    $"Another writer committed version {at} of the Delta table at '{location}', which changes its schema or " +
                    "its protocol, while this run wrote files for the previous one: this run committed nothing. Run it again.");
            if (attempt == MaxCommitAttempts)
                throw new DeltaCommitConflictException(
                    $"Other writers took each of the {MaxCommitAttempts} versions this run tried to commit to the Delta table at " +
                    $"'{location}', the last {version}: this run committed nothing. Run it again.");

            ct.ThrowIfCancellationRequested();
            version = latest + 1;
        }
    }

    /// <summary>
    /// Writes the checkpoint of the version this run committed when it is one the table checkpoints. The commit is
    /// made: a checkpoint that cannot be written is a warning, never a failure, and the next run that reaches a
    /// multiple of the interval writes one. The table is replayed to the committed version, never to the latest, since a
    /// writer that committed after this run is not part of what the checkpoint names.
    /// </summary>
    private async Task CheckpointAsync(long version, CancellationToken ct)
    {
        var metadata = _plan!.Metadata ?? _snapshot?.Metadata;
        if (metadata is null || !DeltaCheckpointWriter.IsDue(metadata, version)) return;

        try
        {
            var snapshot = await DeltaLogReplay.ReadAtAsync(_store, version, ct).ConfigureAwait(false);
            if (snapshot is null || snapshot.Version != version) return;
            if (DeltaCheckpointWriter.WhyNone(snapshot.Protocol, snapshot.Metadata) is { } why)
            {
                _logger?.LogWarning("No checkpoint written for version {Version} of the Delta table at '{Location}': {Why}.", version, _store.Location, why);
                return;
            }
            await DeltaCheckpointWriter.WriteAsync(_store, snapshot, DateTimeOffset.UtcNow, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(
                "No checkpoint written for version {Version} of the Delta table at '{Location}': {Message} The run's commit is made and the table reads without it.",
                version, _store.Location, ex.Message);
        }
    }

    /// <summary>The latest version from <paramref name="version"/> on, and the first of them that changed the protocol or the metadata.</summary>
    private async Task<(long Latest, long? Changed)> CommitsSinceAsync(long version, CancellationToken ct)
    {
        var commits = new List<DeltaLogFile>();
        await foreach (var entry in _store.ListAsync(DeltaLogFile.Directory, DeltaLogFile.VersionPrefix(version), ct).ConfigureAwait(false))
        {
            if (DeltaLogFile.Parse(entry.Key) is { Kind: DeltaLogFileKind.Commit } commit && commit.Version >= version)
                commits.Add(commit);
        }

        var latest = version;
        foreach (var commit in commits.OrderBy(c => c.Version))
        {
            latest = Math.Max(latest, commit.Version);
            var content = await _store.ReadAllBytesAsync(commit.Key, ct).ConfigureAwait(false);
            if (content is null) continue;
            if (DeltaLogJson.ReadActions(content, commit.Key).Any(a => a.Protocol is not null || a.Metadata is not null))
                return (latest, commit.Version);
        }
        return (latest, null);
    }

    private string ConflictReason => _strategy switch
    {
        DeltaWriteStrategy.Upsert => "chose the rows it replaces from the version before it",
        DeltaWriteStrategy.Ignore => "chose the rows it leaves out from the version before it",
        _ => "removes what it may have added"
    };

    private List<DeltaAction> Actions(IReadOnlyList<DeltaAddFile> added, DateTimeOffset now)
    {
        var plan = _plan!;
        var actions = new List<DeltaAction> { new() { CommitInfo = CommitInfo(now) } };
        if (plan.Protocol is { } protocol) actions.Add(new DeltaAction { Protocol = protocol });
        if (plan.Metadata is { } metadata) actions.Add(new DeltaAction { Metadata = metadata });
        foreach (var file in _removed)
        {
            actions.Add(new DeltaAction
            {
                Remove = new DeltaRemoveFile
                {
                    Path = file.Path,
                    DeletionTimestamp = now.ToUnixTimeMilliseconds(),
                    DataChange = true,
                    ExtendedFileMetadata = true,
                    PartitionValues = file.PartitionValues,
                    Size = file.Size,
                    Tags = file.Tags,
                    DeletionVector = file.DeletionVector,
                    BaseRowId = file.BaseRowId,
                    DefaultRowCommitVersion = file.DefaultRowCommitVersion,
                },
            });
        }
        actions.AddRange(added.Select(add => new DeltaAction { Add = add }));
        return actions;
    }

    /// <summary>
    /// What the version says of the run: a <c>WRITE</c> in its mode for a strategy that matches no row, a <c>MERGE</c>
    /// on the key's equality for an Upsert and an Ignore, as Spark and delta-rs spell theirs.
    /// </summary>
    private DeltaCommitInfo CommitInfo(DateTimeOffset now)
    {
        if (!DeltaWritePlan.IsKeyed(_strategy))
            return new DeltaCommitInfo
            {
                Timestamp = now.ToUnixTimeMilliseconds(),
                Operation = "WRITE",
                OperationParameters = new Dictionary<string, JsonElement>
                {
                    ["mode"] = JsonSerializer.SerializeToElement(_strategy == DeltaWriteStrategy.Append ? "Append" : "Overwrite"),
                },
                IsBlindAppend = _strategy == DeltaWriteStrategy.Append,
                EngineInfo = EngineInfo,
            };

        var key = _keys!.Columns.Fields.Select(f => $"target.{f.Name} = source.{f.Name}");
        return new DeltaCommitInfo
        {
            Timestamp = now.ToUnixTimeMilliseconds(),
            Operation = "MERGE",
            OperationParameters = new Dictionary<string, JsonElement>
            {
                ["predicate"] = JsonSerializer.SerializeToElement(string.Join(" AND ", key)),
                ["matchedPredicates"] = JsonSerializer.SerializeToElement(
                    _strategy == DeltaWriteStrategy.Upsert ? """[{"actionType":"update"}]""" : "[]"),
                ["notMatchedPredicates"] = JsonSerializer.SerializeToElement("""[{"actionType":"insert"}]"""),
            },
            IsBlindAppend = false,
            EngineInfo = EngineInfo,
        };
    }

    private static readonly string EngineInfo = "dtpipe/" +
        (typeof(DeltaDataWriter).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion?.Split('+')[0]
         ?? typeof(DeltaDataWriter).Assembly.GetName().Version?.ToString(3));

    /// <summary>The rows a file holds, from its statistics and its deletion vector, or null when it gives no count.</summary>
    private static long? RecordsOf(DeltaAddFile file)
    {
        if (file.Stats is null) return null;
        try
        {
            using var stats = JsonDocument.Parse(file.Stats);
            return stats.RootElement.TryGetProperty("numRecords", out var records) && records.TryGetInt64(out var count)
                ? count - (file.DeletionVector?.Cardinality ?? 0)
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static long BufferBytes(ArrayData data)
        => data.Buffers.Sum(b => (long)b.Length)
           + (data.Children?.Sum(BufferBytes) ?? 0)
           + (data.Dictionary is { } dictionary ? BufferBytes(dictionary) : 0);

    private sealed record DataFile(string Key, CountingOutput Output, ParquetDataWriter Writer, DeltaFileStats Stats);
}

/// <summary>Another writer committed the version a run needed; the run committed nothing.</summary>
internal sealed class DeltaCommitConflictException(string message) : InvalidOperationException(message);

/// <summary>The source's keys cannot be matched: a key given twice, or more keys than the writer holds.</summary>
internal sealed class DeltaKeyRefusedException(string message) : InvalidOperationException(message);
