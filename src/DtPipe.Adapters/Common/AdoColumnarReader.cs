using System;
using System.Data;
using System.Data.Common;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using System.Collections.Generic;
using Apache.Arrow;
using Apache.Arrow.Ado;
using Apache.Arrow.Ado.Consumer;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Common;

/// <summary>
/// Base class of the ADO.NET readers: the batches of a query, read through <c>Apache.Arrow.Ado</c>,
/// and the query's validation.
/// </summary>
public abstract partial class AdoColumnarReader : IStreamReader, IBatchSizeConfigurable
{
    protected DbConnection? Connection;
    protected DbCommand? Command;
    protected DbDataReader? Reader;
    protected AdoToArrowConfig? Config;

    private bool _readToEnd;

    public int BatchSize { get; set; } = PipelineOptions.DefaultBatchSize;
    public long MaxBatchBytes { get; set; }

    public IReadOnlyList<PipeColumnInfo>? Columns { get; protected set; }
    public Schema? Schema { get; protected set; }

    /// <summary>The statement this reader runs, set by its constructor.</summary>
    protected SourceStatement Statement { get; init; } = new("");

    /// <summary>The text the source accepted at open: the bounded form, or the query as written.</summary>
    internal string AcceptedStatement { get; private set; } = "";

    public abstract Task OpenAsync(CancellationToken ct = default);

    /// <summary>
    /// Interrupts what the source runs for this reader, from another thread than the one that waits for it
    /// (<see cref="InterruptibleCall"/>). A driver watches the token between two rows and reads the cells of a row
    /// synchronously, so one that crosses two packets holds the run as long as the query needs for the second.
    /// </summary>
    protected virtual void Interrupt() => Command?.Cancel();

    /// <summary>
    /// Executes <see cref="Statement"/> through <see cref="Command"/> on the open connection, bounded form
    /// first (<see cref="BoundedStatement"/>), and records the text the source accepted.
    /// </summary>
    /// <exception cref="InvalidOperationException">The result has a column with no name.</exception>
    protected async Task<DbDataReader> ExecuteStatementAsync(CommandBehavior behavior, CancellationToken ct, Func<Task>? afterRefusal = null)
    {
        var (reader, text) = await InterruptibleCall.RunAsync(Interrupt, () => BoundedStatement.RunAsync(Statement, sql =>
        {
            Command!.CommandText = sql;
            return Command.ExecuteReaderAsync(behavior, ct);
        }, BoundedStatement.IsRefusal, ct, afterRefusal), ct);
        AcceptedStatement = text;
        Reader = reader;
        RequireNames(reader);
        return reader;
    }

    // A target, a step and a contract know a column by its name, and none is made up here: the author would meet it nowhere
    // in the query, and it would move with the column's rank.
    private static void RequireNames(DbDataReader reader)
    {
        var unnamed = Enumerable.Range(0, reader.FieldCount).Where(i => string.IsNullOrEmpty(reader.GetName(i))).Select(i => i + 1).ToList();
        if (unnamed.Count == 0) return;

        throw new InvalidOperationException(
            $"The query gives no name to column{(unnamed.Count == 1 ? "" : "s")} {string.Join(", ", unnamed)} of its result, and nothing was read. " +
            "Name each one in the query with AS, for example: SELECT COUNT(*) AS total.");
    }

    /// <summary>
    /// Publishes the columns of the open result: their schema, and the conversion its rows are read by. Every ADO reader calls it
    /// once from <see cref="OpenAsync"/>, so the schema of a batch is the one published.
    /// </summary>
    private protected void Publish(IReadOnlyList<PipeColumnInfo> columns)
    {
        Columns = columns;
        Schema = ArrowSchemaFactory.Create(columns);
        Config = DeclaredConversion();
    }

    /// <summary>
    /// The one type resolver the ADO readers share: a column of the batches is the field <see cref="Columns"/> publishes for it
    /// (matched by ordinal), its decimal width and its marks included, whatever the driver reports. A column nobody published
    /// takes the type the driver gives it.
    /// </summary>
    protected Func<DbColumn, ArrowTypeResult> DeclaredTypeResolver => col => Published(col)?.Field is { } published
        ? new ArrowTypeResult(published.DataType, published.HasMetadata ? published.Metadata : null)
        : ArrowTypeMapper.GetLogicalType(col.DataType ?? typeof(string));

    /// <summary>
    /// The conversion every ADO reader hands its rows to, built once <see cref="Columns"/> is set: a column has the type and
    /// the nullability the reader published, so a batch carries the schema a source with no row has. Never leave either
    /// to the driver's own column schema: the contract of a source then depends on its rows.
    /// </summary>
    protected AdoToArrowConfig DeclaredConversion()
        => new AdoToArrowConfigBuilder()
            .SetTypeResolver(DeclaredTypeResolver)
            .SetNullabilityResolver(col => Published(col)?.IsNullable ?? true)
            .SetTargetBatchSize(BatchSize)
            .SetMaxBatchBytes(MaxBatchBytes)
            .Build();

    /// <summary>The column of <see cref="Columns"/> the driver describes as <paramref name="col"/>, matched by ordinal.</summary>
    private PipeColumnInfo? Published(DbColumn col)
        => col.ColumnOrdinal is int i && Columns is { } columns && i >= 0 && i < columns.Count ? columns[i] : null;

    public virtual async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        if (Reader is null || Schema is null)
            throw new InvalidOperationException("Call OpenAsync first.");

        // No yield inside a try that catches: the enumerator is driven by hand so the refusal below
        // wraps the read of a batch and never the consumer of the stream.
        await using var batches = AdoToArrow.ReadToArrowBatchesAsync(Reader, Config, GetConsumerFactory(), ct)
            .GetAsyncEnumerator(ct);
        Func<Task<bool>> next = () => batches.MoveNextAsync().AsTask();
        while (true)
        {
            bool hasBatch;
            try
            {
                hasBatch = await InterruptibleCall.RunAsync(Interrupt, next, ct);
            }
            catch (ArrowValueException fault)
            {
                var ordinal = Schema.GetFieldIndex(fault.Column);
                throw AdoValueRefusal.Of(Schema.GetFieldByIndex(ordinal), Reader.GetDataTypeName(ordinal), fault.Record, fault);
            }

            if (!hasBatch)
            {
                _readToEnd = true;
                yield break;
            }

            yield return batches.Current;
        }
    }

    /// <summary>
    /// What reads each column of the result, by its type and its ordinal. A UUID is told by its field: <c>Apache.Arrow.Ado</c> has
    /// no consumer for the sixteen bytes it is stored in.
    /// </summary>
    protected virtual Func<IArrowType, int, IAdoConsumer>? GetConsumerFactory() => (type, ordinal)
        => ArrowTypeMap.IsUuid(Schema!.GetFieldByIndex(ordinal)) ? new GuidAsBytesConsumer(ordinal) : AdoConsumerFactory.Create(type, ordinal);

    /// <summary>
    /// Releases <see cref="Reader"/>. A reader that did not reach the end of its result cancels
    /// <see cref="Command"/> first: closing it unread makes the driver read the rest of the result to the end, which
    /// the run, stopped by a bound or a fault, no longer wants. The cancellation of a release is never a fault of the run.
    /// </summary>
    protected async ValueTask ReleaseReaderAsync()
    {
        if (Reader is not { } reader) return;
        Reader = null;

        var cancelled = false;
        if (!_readToEnd)
        {
            try
            {
                Command?.Cancel();
                cancelled = true;
            }
            catch (Exception)
            {
                // The release below still frees the reader, whatever the driver does with a cancel.
            }
        }

        try
        {
            await reader.DisposeAsync();
        }
        catch (Exception) when (cancelled)
        {
            // The driver reports the cancellation this release asked for.
        }
    }

    public virtual async ValueTask DisposeAsync()
    {
        await ReleaseReaderAsync();
        if (Command is not null) { await Command.DisposeAsync(); Command = null; }
        if (Connection is not null) { await Connection.DisposeAsync(); Connection = null; }
    }

    protected static void ValidateQueryIsSafeSelect(string query, params string[] additionalAllowedKeywords)
        => SqlQueryGuard.RequireReadOnlyStatement(query, additionalAllowedKeywords);
}
