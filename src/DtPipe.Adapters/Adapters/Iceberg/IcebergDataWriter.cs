using System.Globalization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using EngineeredWood.Iceberg;
using EngineeredWood.Iceberg.Data;
using EngineeredWood.Iceberg.Manifest;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Schema = Apache.Arrow.Schema;
using Table = EngineeredWood.Iceberg.Table;

namespace DtPipe.Adapters.Iceberg;

/// <summary>
/// Writes a run into an Iceberg table: Parquet data files where the table keeps them, then one commit to its catalog.
/// </summary>
/// <remarks>
/// <para>
/// <b>The table is judged before anything is written, by the sample as by the run.</b>
/// <see cref="RefuseAgainstTargetAsync"/> loads the table, judges its columns, its layout and the key
/// (<see cref="IcebergWritePlan"/>), and creates nothing, a table or a namespace that does not exist included; what it read
/// is kept for <see cref="InitializeAsync"/>, which judges again only when it was not asked. A refusal that needs the
/// schema alone is <see cref="RefuseColumns"/>'s.
/// </para>
/// <para>
/// <b>A run commits at most one snapshot.</b> The data files are written first, unseen by any reader since no snapshot
/// names them, and <see cref="CompleteAsync"/> makes the run's one commit. A missing table is created with the first
/// row, or at the end of a run that has none, because only the catalog decides where its files go; a run that fails
/// after that leaves it, empty. An Append with no row into an existing table commits nothing, and an Upsert or an Ignore
/// with no row does nothing at all.
/// </para>
/// <para>
/// <b>Conflicts</b> (<see cref="IcebergRunCatalog"/>). An Append reads none of the table's rows, so it tries again on
/// another writer's snapshot, as often as the table's properties allow, and fails when that writer changed the table's
/// columns. Every other strategy commits against the version the run read and fails when another writer has committed
/// since: the rows it removes, replaces or leaves out are those it read.
/// </para>
/// <para>
/// <b>Upsert and Ignore</b> write the source's rows to data files as they come, as an Append does, and hold its keys alone
/// (<see cref="SourceKeys"/>): a null key, a key given twice and keys past the budget each stop the run. Once the source has
/// ended, its keys are matched to the table's (<see cref="IcebergKeyJoin"/>). An Upsert writes each file of the table that
/// holds one again, without the rows of that key. An Ignore writes again its own files, which no snapshot names yet,
/// without the rows whose key the table holds, and commits nothing when none is left.
/// </para>
/// <para>
/// <b>The files of a run that did not commit are deleted only when it is certain that no snapshot names them</b>: the
/// failure came before the commit, or it is one the catalog says left nothing
/// (<see cref="IcebergRunCatalog.MayHaveCommitted"/>). When the answer to a commit is lost, the files stay, since a snapshot
/// may name them.
/// </para>
/// <para>
/// <b>The engine's compatibility report does not judge the table</b> (<see cref="RequiresTargetInspection"/> is false): its
/// tolerant mode would skip a column the table refuses. No hook runs: an Iceberg table has no command to run.
/// </para>
/// </remarks>
internal sealed class IcebergDataWriter : IDataWriter, ISchemaInspector, IColumnTypeGate, ITargetGate, IKeyValidator, IHoldsDeclaredColumns
{
    /// <summary>
    /// How long a commit under way may still take once the run is cancelled. Most answers come well within it, and the run
    /// then knows whether its rows are in the table; past it the run stops without knowing.
    /// </summary>
    internal static readonly TimeSpan CommitGrace = TimeSpan.FromSeconds(5);

    private readonly IcebergTables _tables;
    private readonly IcebergWriteStrategy _strategy;
    private readonly string? _key;
    private readonly long _keyBudgetBytes;
    private readonly TimeSpan _commitGrace;
    private readonly ILogger _logger;

    private Table? _table;
    private IcebergWritePlan? _plan;
    private Schema? _judged;

    // How the columns of a batch are written, for the schema of the last batch: one of the same schema is not judged again.
    private Schema? _writtenFrom;
    private IcebergColumnWriting[]? _writings;
    private long _rowsReceived;

    private IcebergDataFileWriter? _files;
    // The files the run is to commit, until its commit says what became of them.
    private IReadOnlyList<DataFile> _uncommitted = [];
    // The files an Ignore wrote again, which no snapshot will ever name.
    private IReadOnlyList<DataFile> _writtenAgain = [];
    private SourceKeys? _keys;

    public IcebergDataWriter(IcebergTables tables, IcebergWriterOptions options, ILogger? logger = null, long keyBudgetBytes = SourceKeys.DefaultBudgetBytes, TimeSpan? commitGrace = null)
    {
        _tables = tables;
        _strategy = options.Strategy ?? IcebergWriteStrategy.Append;
        _key = options.Key;
        _keyBudgetBytes = keyBudgetBytes;
        _commitGrace = commitGrace ?? CommitGrace;
        _logger = logger ?? NullLogger.Instance;
    }

    private bool IsKeyed => IcebergWritePlan.IsKeyed(_strategy);

    private string Article => _strategy is IcebergWriteStrategy.Append or IcebergWriteStrategy.Upsert or IcebergWriteStrategy.Ignore ? "an" : "a";

    public bool RequiresTargetInspection => false;

    /// <summary>The table's columns, and the rows and bytes its current snapshot counts. Reads the catalog only.</summary>
    public async Task<TargetSchemaInfo?> InspectTargetAsync(CancellationToken ct = default)
    {
        if (await _tables.LoadAsync(ct).ConfigureAwait(false) is not { } table) return new TargetSchemaInfo([], false, null, null, null);

        var columns = table.CurrentSchema.Fields.Select(f =>
        {
            Type? clr = null;
            try { clr = ArrowTypeMapper.GetClrTypeFromField(IcebergColumns.ToArrowField(f)); }
            catch (NotSupportedException) { }
            var (precision, scale) = f.Type is DecimalType d ? (d.Precision, d.Scale) : ((int?)null, (int?)null);
            return new TargetColumnInfo(f.Name, IcebergColumns.Spell(f.Type), clr, !f.IsRequired, IsPrimaryKey: false, IsUnique: false,
                Precision: precision, Scale: scale, IsCaseSensitive: true);
        }).ToList();

        var summary = table.Metadata.Snapshots.FirstOrDefault(s => s.SnapshotId == table.Metadata.CurrentSnapshotId)?.Summary;
        return new TargetSchemaInfo(columns, true, Total("total-records"), Total("total-files-size"), null);

        long? Total(string name)
            => summary is null ? 0
                : summary.TryGetValue(name, out var text) && long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var count) ? count
                : null;
    }

    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Schema schema) => IcebergColumns.RefuseColumns(schema);

    public string? GetWriteStrategy() => _strategy.ToString();

    public IReadOnlyList<string>? GetRequestedPrimaryKeys() => KeyHelper.ParseKeySpec(_key);

    public bool RequiresPrimaryKey() => IsKeyed;

    /// <summary>
    /// What the table, as it stands, refuses of a run that brings <paramref name="schema"/>: a column name, a column missing,
    /// added or of another type, a layout dtpipe does not write under, a key missing or nested. Reads the catalog alone and
    /// creates nothing. When it refuses nothing, the table it read and the plan it made are kept for
    /// <see cref="InitializeAsync"/>.
    /// </summary>
    public async Task<IReadOnlyList<TargetRefusal>> RefuseAgainstTargetAsync(Schema schema, CancellationToken ct = default)
    {
        var table = await _tables.LoadAsync(ct).ConfigureAwait(false);
        var (plan, refusals) = IcebergWritePlan.Judge(table?.Metadata, schema, _strategy, GetRequestedPrimaryKeys());
        (_table, _plan, _judged) = (table, plan, plan is null ? null : schema);
        if (table is not null && plan is not null && IcebergWritePlan.SparkNotice(table.Metadata, plan.Columns) is { } notice)
            _logger.LogWarning("Iceberg table {Table}: {Notice}", _tables.DisplayName, notice);
        return refusals;
    }

    public async ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        // The engine asked the gate with the columns it hands over here; a caller that did not is judged now.
        if (_judged is not null && _judged.FieldsList.Select(f => f.Name).SequenceEqual(columns.Select(c => c.Name))) return;

        ThrowIfRefused(await RefuseAgainstTargetAsync(ArrowSchemaFactory.Create(columns), ct).ConfigureAwait(false));
    }

    private void ThrowIfRefused(IReadOnlyList<TargetRefusal> refusals)
    {
        if (refusals.Count > 0)
            throw new TargetRefusedException(IcebergWriterDescriptor.Name, refusals,
                $"The Iceberg table {_tables.DisplayName} refuses this run as it stands, and nothing was written:" + Environment.NewLine +
                string.Join(Environment.NewLine, refusals.Select(r => r.Column is null ? $"  {r.Reason}" : $"  '{r.Column}': {r.Reason}")));
    }

    public async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        List<IDisposable> built = [batch];
        try
        {
            if (_plan is null) throw new InvalidOperationException("Call InitializeAsync first.");
            ct.ThrowIfCancellationRequested();

            if (!ReferenceEquals(batch.Schema, _writtenFrom))
            {
                RefuseWhatTheColumnsDidNotAnnounce(batch.Schema);
                _writings = _plan.Columns.Select((column, i) => new IcebergColumnWriting(batch.Schema.GetFieldByIndex(_plan.SourceIndex[i]), column)).ToArray();
                _writtenFrom = batch.Schema;
            }
            if (batch.Length == 0) return;

            RefuseNulls(batch);
            var arrays = new IArrowArray[_writings!.Length];
            for (var i = 0; i < arrays.Length; i++)
                arrays[i] = _writings[i].Write(batch.Column(_plan.SourceIndex[i]), built);

            // Not disposed: its arrays share their buffers with the batch's, or are those built here.
            var rows = new RecordBatch(new Schema(_writings.Select(w => w.Field), null), arrays, batch.Length);

            // Judged before the table is created, so a first batch with a key no row can have leaves nothing behind.
            if (IsKeyed)
            {
                _keys ??= new SourceKeys(IcebergKeyJoin.Reader(_plan.Key), _plan.Key.Select(p => (_plan.Columns[p].Name, p)).ToList(),
                    $"{Article} {_strategy}", _keyBudgetBytes, message => new InvalidOperationException(message));
                _keys.Add(rows, _rowsReceived, position => batch.Schema.GetFieldByIndex(_plan.SourceIndex[position]));
            }

            if (_files is null)
            {
                await EnsureTableAsync(ct).ConfigureAwait(false);
                // An Upsert's files also take the rows it keeps of the table's, with their lineage where the table has one.
                _files = NewFiles(rowLineage: _strategy == IcebergWriteStrategy.Upsert && IcebergKeyJoin.HasLineage(_plan.Working!));
            }
            await _tables.Explained("write", async () => { await _files.WriteAsync(rows, ct).ConfigureAwait(false); return true; }, ct).ConfigureAwait(false);
            _rowsReceived += rows.Length;
        }
        finally
        {
            foreach (var held in built) held.Dispose();
        }
    }

    public async ValueTask CompleteAsync(CancellationToken ct = default)
    {
        if (_plan is null) throw new InvalidOperationException("Call InitializeAsync first.");

        if (IsKeyed)
        {
            if (_rowsReceived == 0) return;
            if (_strategy == IcebergWriteStrategy.Upsert) await UpsertAsync(ct).ConfigureAwait(false);
            else await IgnoreAsync(ct).ConfigureAwait(false);
            return;
        }

        await EnsureTableAsync(ct).ConfigureAwait(false);
        await CloseFilesAsync(ct).ConfigureAwait(false);

        ct.ThrowIfCancellationRequested();
        if (_strategy == IcebergWriteStrategy.Append) await AppendAsync(ct).ConfigureAwait(false);
        else await ReplaceAsync(ct).ConfigureAwait(false);
    }

    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
        => throw new NotSupportedException("An Iceberg table runs no command: hooks are not supported for iceberg targets.");

    public async ValueTask DisposeAsync()
    {
        // It deletes the files of a run that did not complete them.
        if (_files is not null) await _files.DisposeAsync().ConfigureAwait(false);
        await DeleteUncommittedAsync().ConfigureAwait(false);
        await _tables.DisposeAsync().ConfigureAwait(false);
    }

    // ---- The table and its commit --------------------------------------------------------------------------------

    /// <summary>
    /// Creates the table when the run found none. What the catalog created is judged as any table is: a server numbers the
    /// columns itself, and may refuse or change what it was asked.
    /// </summary>
    private async ValueTask EnsureTableAsync(CancellationToken ct)
    {
        if (_table is not null) return;

        try
        {
            _table = await _tables.CreateAsync(IcebergColumns.NewSchema(_judged!), ct).ConfigureAwait(false);
        }
        catch (TableAlreadyExistsException)
        {
            throw new InvalidOperationException(
                $"Another writer created the Iceberg table {_tables.DisplayName} while this run read its source, and this run wrote nothing. " +
                "Run it again to write into the table that writer created.");
        }

        var (plan, refusals) = IcebergWritePlan.Judge(
            _table.Metadata, _judged!, IsKeyed ? _strategy : IcebergWriteStrategy.Append, GetRequestedPrimaryKeys());
        ThrowIfRefused(refusals);
        // The first batch is laid out in the columns asked for.
        if (!plan!.SourceIndex.SequenceEqual(_plan!.SourceIndex))
            throw new InvalidOperationException(
                $"The catalog created the Iceberg table {_tables.DisplayName} with its columns in another order than asked, and this run wrote nothing. " +
                "Run it again to write into the table as it stands.");
        _plan = plan;
        _logger.LogDebug("Created the Iceberg table {Table} at {Location}", _tables.DisplayName, _table.Location);
    }

    private IcebergDataFileWriter NewFiles(bool rowLineage = false)
        => new(IcebergWritePlan.ForFiles(_plan!.Working!), _tables.Storage, rowLineage: rowLineage);

    /// <summary>Closes the files being written: from here on they are the run's to commit, and no longer their writer's to delete.</summary>
    private async Task CloseFilesAsync(CancellationToken ct)
    {
        if (_files is not null)
            _uncommitted = await _tables.Explained("write", () => _files.CompleteAsync(ct).AsTask(), ct).ConfigureAwait(false);
    }

    private Task AppendAsync(CancellationToken ct)
    {
        if (_uncommitted.Count == 0) return Task.CompletedTask;

        var append = new AppendFiles(_tables.Storage).MergeManifests().BasedOn(_plan!.Working!);
        foreach (var file in _uncommitted) append.AppendFile(file);
        return CommitAsync(pinned: false, (catalog, stop) => append.CommitAsync(catalog, _tables.Identifier, ct: stop), ct);
    }

    /// <summary>A Truncate and a Recreate: every row of the table goes, and the run's come, in one snapshot.</summary>
    private Task ReplaceAsync(CancellationToken ct)
    {
        var overwrite = new OverwriteFiles(_tables.Storage).BasedOn(_plan!.Working!)
            .OverwriteByRowFilter(EngineeredWood.Expressions.Expressions.True);
        foreach (var file in _uncommitted) overwrite.AddFile(file);
        return CommitAsync(pinned: true, (catalog, stop) => overwrite.CommitAsync(catalog, _tables.Identifier, IcebergRunCatalog.NoRetry, stop), ct);
    }

    /// <summary>
    /// An Upsert's match. The table's files are changed by copy: one that holds a key of the source leaves the table with the
    /// snapshot that adds its other rows and the source's.
    /// </summary>
    private async Task UpsertAsync(CancellationToken ct)
    {
        var join = new IcebergKeyJoin(_plan!.Working!, _tables.Storage, _plan.Key, _keys!.Keys);
        var replaced = new List<DataFile>();
        await _tables.Explained("merge into", async () =>
        {
            foreach (var file in await join.FilesAsync(ct).ConfigureAwait(false))
            {
                if (!await join.HoldsAsync(file, null, ct).ConfigureAwait(false)) continue;

                replaced.Add(file.File);
                await foreach (var rows in join.OtherRowsAsync(file, IcebergKeyJoin.HasLineage(_plan.Working!), ct).ConfigureAwait(false))
                    using (rows) await _files!.WriteAsync(rows, ct).ConfigureAwait(false);
            }
            return true;
        }, ct).ConfigureAwait(false);

        await CloseFilesAsync(ct).ConfigureAwait(false);
        await MergeAsync(replaced, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// An Ignore's match. The keys of the source the table holds are found in its files, then each file of the run that holds
    /// one of them is written again without the rows of those keys. No file of the table changes.
    /// </summary>
    private async Task IgnoreAsync(CancellationToken ct)
    {
        await CloseFilesAsync(ct).ConfigureAwait(false);
        await _tables.Explained("merge into", async () =>
        {
            var working = _plan!.Working!;
            var join = new IcebergKeyJoin(working, _tables.Storage, _plan.Key, _keys!.Keys);
            var found = new HashSet<RowKey>();
            foreach (var file in await join.FilesAsync(ct).ConfigureAwait(false))
                await join.HoldsAsync(file, found, ct).ConfigureAwait(false);
            if (found.Count == 0) return true;

            var own = new IcebergKeyJoin(working, _tables.Storage, _plan.Key, found);
            var (kept, again) = (new List<DataFile>(), new List<DataFile>());
            await _files!.DisposeAsync().ConfigureAwait(false);
            _files = NewFiles();
            foreach (var file in _uncommitted)
            {
                var written = own.Unpublished(file);
                if (!await own.HoldsAsync(written, null, ct).ConfigureAwait(false))
                {
                    kept.Add(file);
                    continue;
                }

                again.Add(file);
                await foreach (var rows in own.OtherRowsAsync(written, lineage: false, ct).ConfigureAwait(false))
                    using (rows) await _files.WriteAsync(rows, ct).ConfigureAwait(false);
            }
            kept.AddRange(await _files.CompleteAsync(ct).ConfigureAwait(false));
            (_uncommitted, _writtenAgain) = (kept, again);
            return true;
        }, ct).ConfigureAwait(false);

        await MergeAsync([], ct).ConfigureAwait(false);
    }

    /// <summary>Commits the run's files in place of <paramref name="replaced"/>, on the version its keys were matched against.</summary>
    private async Task MergeAsync(IReadOnlyList<DataFile> replaced, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        if (_uncommitted.Count == 0) return;

        var overwrite = new OverwriteFiles(_tables.Storage).BasedOn(_plan!.Working!);
        foreach (var file in replaced) overwrite.DeleteFile(file);
        foreach (var file in _uncommitted) overwrite.AddFile(file);
        await CommitAsync(pinned: true, (catalog, stop) => overwrite.CommitAsync(catalog, _tables.Identifier, IcebergRunCatalog.NoRetry, stop), ct).ConfigureAwait(false);
    }

    /// <summary>
    /// The run's one commit, made whole or not at all. A run cancelled meanwhile leaves it <see cref="CommitGrace"/> to end,
    /// then stops without its answer and says so. What a failure left is judged on the fault as it came, before it is put in a
    /// person's words: told first, it no longer says that nothing was written.
    /// </summary>
    private async Task CommitAsync(bool pinned, Func<ICatalog, CancellationToken, Task> commit, CancellationToken ct)
    {
        var catalog = new IcebergRunCatalog(_tables.Catalog, _table!, _plan!.Working!, pinned);
        using var stop = new CancellationTokenSource();
        await using var grace = ct.Register(() => stop.CancelAfter(_commitGrace));
        try
        {
            await commit(catalog, stop.Token).ConfigureAwait(false);
            _uncommitted = [];
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            // The exit code of a cancelled run says nothing of the table, so the warning does.
            if (catalog.MayHaveCommitted)
            {
                _uncommitted = [];
                _logger.LogWarning("The run was cancelled before the catalog answered its commit to the Iceberg table {Table}: its rows may be in the table or not. {Kept}",
                    _tables.DisplayName, KeptFiles);
            }
            throw new OperationCanceledException(ct);
        }
        catch (Exception ex)
        {
            // Files a snapshot may name are not this run's to delete any more.
            if (catalog.MayHaveCommitted) _uncommitted = [];
            if (FailedCommit(ex, catalog.MayHaveCommitted) is { } told) throw told;
            throw;
        }
    }

    /// <summary>The fault to raise for a commit that failed on <paramref name="cause"/>, or null for one that says enough by itself.</summary>
    private Exception? FailedCommit(Exception cause, bool mayHaveCommitted) => cause switch
    {
        CommitStateUnknownException => new InvalidOperationException(
            $"The answer to the commit to the Iceberg table {_tables.DisplayName} was lost: the run's rows may be in the table or not. " + KeptFiles),
        IcebergTableChangedException changed => new InvalidOperationException(
            $"Another writer {changed.What} after this run read it: the Iceberg table {_tables.DisplayName} no longer has the columns this run's " +
            "files were written for, and this run committed nothing. Run it again to write into the table as it stands."),
        CommitFailedException or CommitValidationException => new InvalidOperationException(_strategy == IcebergWriteStrategy.Append
            ? $"Other writers kept committing to the Iceberg table {_tables.DisplayName} while this run tried to: this run committed nothing. " +
              $"Run it again. ({cause.Message})"
            : $"Another writer committed to the Iceberg table {_tables.DisplayName} after this run read it, and {Article} {_strategy} " +
              $"replaces, matches or removes the rows it read: this run committed nothing. Run it again. ({cause.Message})"),
        _ when _tables.Explain("commit to", cause, CancellationToken.None) is { } told => mayHaveCommitted
            ? new InvalidOperationException($"{told.Message}{Environment.NewLine}The run's rows may be in the table or not. " + KeptFiles)
            : cause is TimeoutException or HttpIOException
                ? new InvalidOperationException($"{told.Message} {IcebergTables.CommittedNothing}")
                : told,
        _ => null
    };

    private const string KeptFiles =
        "Look at the table's snapshots before running it again. The files the run wrote are left where they are, since a snapshot may name them.";

    // Best effort: no snapshot names these files, so no reader sees them.
    private async Task DeleteUncommittedAsync()
    {
        foreach (var file in _uncommitted.Concat(_writtenAgain))
        {
            try
            {
                var stored = _tables.Storage.Resolve(file.FilePath);
                await stored.FileSystem.DeleteAsync(stored.Path, CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                _logger.LogDebug("Could not delete {File}, which no snapshot names: {Reason}", file.FilePath, ex.GetType().Name);
            }
        }
        (_uncommitted, _writtenAgain) = ([], []);
    }

    // ---- What a batch holds --------------------------------------------------------------------------------------

    /// <summary>
    /// A column that arrives as a type the gate refuses, or as another Iceberg type than the columns announced, is refused:
    /// the table's column was judged against the announcement, not against this batch. The one difference taken is
    /// <see cref="AnnouncedColumn.Takes"/>'s.
    /// </summary>
    private void RefuseWhatTheColumnsDidNotAnnounce(Schema schema)
    {
        var refusals = new List<ColumnTypeRefusal>();
        for (var i = 0; i < _judged!.FieldsList.Count; i++)
        {
            var (announced, received) = (_judged.GetFieldByIndex(i), schema.GetFieldByIndex(i));
            if (AnnouncedColumn.Takes(announced, received)) continue;

            IcebergType? type = null;
            try { type = IcebergColumns.TypeOf(received); }
            catch (NotSupportedException) { }
            if (type is null || !IcebergColumns.SameType(type, IcebergColumns.TypeOf(announced)))
                refusals.Add(new ColumnTypeRefusal(received, [announced.DataType]));
        }

        if (refusals.Count > 0)
            throw new ColumnTypeRefusedException(IcebergWriterDescriptor.Name, refusals,
                "The iceberg writer received columns of other types than announced: " +
                string.Join(", ", refusals.Select(r => $"'{r.Received.Name}' ({ArrowTypeMap.Spell(r.Received)})")));
    }

    /// <summary>A null in a column the table requires. One below a parent is refused by the file's writer, which names its path.</summary>
    private void RefuseNulls(RecordBatch batch)
    {
        for (var c = 0; c < _plan!.Columns.Count; c++)
        {
            var array = batch.Column(_plan.SourceIndex[c]);
            if (!_plan.Columns[c].IsRequired || array.NullCount == 0) continue;

            var row = Enumerable.Range(0, array.Length).First(array.IsNull);
            throw new ColumnValueRefusedException($"Record {_rowsReceived + row + 1}", _plan.Columns[c].Name,
                ColumnValueRefusedException.TypeOf(batch.Schema.GetFieldByIndex(_plan.SourceIndex[c])),
                "holds a null, which the table's column does not take",
                "Filter out or replace the nulls in --sql before the writer.");
        }
    }
}
