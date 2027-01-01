using System.Data;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using Apache.Arrow.Serialization.Reflection;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Npgsql;

namespace DtPipe.Adapters.PostgreSQL;

/// <summary>
/// Columnar stream reader for PostgreSQL. Produces Apache Arrow RecordBatches directly
/// from PostgreSQL binary COPY TO STDOUT stream (no boxing, direct binary copying).
/// </summary>
public sealed partial class PostgreSqlReader : IStreamReader, IBatchSizeConfigurable
{
    public int BatchSize { get; set; } = DtPipe.Core.Models.PipelineOptions.DefaultBatchSize;
    public long MaxBatchBytes { get; set; }

    private readonly string _connectionString;
    // The one the read-only session was opened with.
    private string _sessionConnectionString = "";
    private readonly SourceStatement _statement;
    // The text the server accepted at open, which the COPY runs.
    private string _query;

    internal string AcceptedStatement => _query;
    private readonly int _timeout;
    private NpgsqlConnection? _connection;
    private long _recordsRead;

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }
    public Schema? Schema { get; private set; }

    public PostgreSqlReader(string connectionString, string query, int timeout = 0)
        : this(connectionString, new SourceStatement(query), timeout)
    {
    }

    public PostgreSqlReader(string connectionString, SourceStatement statement, int timeout = 0)
    {
        ValidateQueryIsSafeSelect(statement.Query);
        _connectionString = connectionString;
        _statement = statement;
        _query = statement.Query;
        _timeout = timeout;
    }

    private static void ValidateQueryIsSafeSelect(string query)
        => SqlQueryGuard.RequireReadOnlyStatement(query, "VALUES");

    public async Task OpenAsync(CancellationToken ct = default)
    {
        // Enforce readonly session
        var csb = new NpgsqlConnectionStringBuilder(_connectionString);
        if (!string.IsNullOrEmpty(csb.Options))
            csb.Options += " -c default_transaction_read_only=on";
        else
            csb.Options = "-c default_transaction_read_only=on";

        // The COPY takes its limit from the connection, as the schema command does.
        _sessionConnectionString = StatementTimeLimit.ApplyTo(csb, "Command Timeout", _timeout);
        _connection = new NpgsqlConnection(_sessionConnectionString);
        await _connection.OpenAsync(ct);

        // Introspect the query schema using SchemaOnly first before launching binary copy, which then
        // runs the text the server accepted here.
        var (dbColumns, accepted) = await BoundedStatement.RunAsync(_statement, async sql =>
        {
            using var schemaCommand = new NpgsqlCommand(sql, _connection);
            using var schemaReader = await schemaCommand.ExecuteReaderAsync(CommandBehavior.SchemaOnly, ct);
            return (await schemaReader.GetColumnSchemaAsync(ct)).Cast<Npgsql.Schema.NpgsqlDbColumn>().ToList();
        }, BoundedStatement.IsRefusal, ct);
        _query = accepted;

        // Every column is judged before the schema is built: a type the schema factory cannot
        // map would otherwise fail on its own, without the column, and hide the others.
        var plans = dbColumns.Select(Plan).ToList();
        var refusals = dbColumns.Where((_, i) => plans[i] is null).Select(Refusal).ToList();
        if (refusals.Count > 0)
            throw new ColumnReadRefusedException(PostgreSqlMetadata.ComponentName, refusals);

        Columns = dbColumns.Select((c, i) => new PipeColumnInfo(
            c.ColumnName,
            plans[i]!.Value.ClrType,
            c.AllowDBNull ?? true,
            IsCaseSensitive: c.ColumnName != c.ColumnName.ToLowerInvariant(),
            Precision: (int?)c.NumericPrecision,
            Scale: DeclaredScale(c, plans[i]!.Value)
        )).ToList();

        _plans = plans.Select(p => p!.Value).ToArray();
        _sourceTypes = dbColumns.Select(c => c.DataTypeName).ToArray();

        // Build Arrow schema from PipeColumnInfo via ArrowTypeMapper — guarantees consistency
        Schema = ArrowSchemaFactory.Create(Columns);
    }

    /// <summary>
    /// The scale a numeric column declares. Npgsql reports none for a <c>numeric(p,0)</c> or a
    /// <c>numeric(p)</c>, and a precision only when the type carries one, so a precision with no scale is
    /// scale 0: read as no declaration, the column would take the default width and refuse a value of
    /// more integer digits than the default's that its own width holds.
    /// </summary>
    private static int? DeclaredScale(Npgsql.Schema.NpgsqlDbColumn column, ColumnPlan plan)
        => plan.ClrType == typeof(decimal) && column.NumericPrecision is not null && column.NumericScale is null
            ? 0
            : (int?)column.NumericScale;

    /// <summary>
    /// How a column is read: the CLR type the pipeline sees, the builder that reads it (a scalar's
    /// reported type) and the type the exporter decodes with (null for an untyped read).
    /// </summary>
    private readonly record struct ColumnPlan(Type ClrType, NpgsqlTypes.NpgsqlDbType Builder, NpgsqlTypes.NpgsqlDbType? DecodeAs);

    private ColumnPlan[] _plans = [];
    private string[] _sourceTypes = [];

    /// <summary>
    /// The plan for a column, or null when the reader does not read its type. A domain arrives as its
    /// base type; an array is judged by its element, never by the spelling of its name.
    /// </summary>
    private static ColumnPlan? Plan(Npgsql.Schema.NpgsqlDbColumn column)
    {
        if (column.PostgresType is Npgsql.PostgresTypes.PostgresArrayType array)
        {
            var elementType = column.NpgsqlDbType is { } t ? t & ~NpgsqlTypes.NpgsqlDbType.Array : (NpgsqlTypes.NpgsqlDbType?)null;
            return Scalar(array.Element, elementType) is { } element && PostgreSqlColumns.ReadsInArray(element.ClrType)
                ? new ColumnPlan(element.ClrType.MakeArrayType(), NpgsqlTypes.NpgsqlDbType.Array, column.NpgsqlDbType)
                : null;
        }
        return Scalar(column.PostgresType, column.NpgsqlDbType);
    }

    private static ColumnPlan? Scalar(Npgsql.PostgresTypes.PostgresType? type, NpgsqlTypes.NpgsqlDbType? reported)
    {
        // An enum's binary form is its label.
        if (type is Npgsql.PostgresTypes.PostgresEnumType)
            return new ColumnPlan(typeof(string), NpgsqlTypes.NpgsqlDbType.Text, NpgsqlTypes.NpgsqlDbType.Text);
        if (type is not Npgsql.PostgresTypes.PostgresBaseType || reported is not { } r)
            return null;
        // The table names what the reader reads and how: a type Npgsql decodes to text itself is read as a string under its
        // own type (read as Text, a jsonb keeps the format-version byte of its binary form), any other under its own.
        return PostgreSqlColumns.Reading(r) is { } row
            ? row.AsText ? new ColumnPlan(typeof(string), NpgsqlTypes.NpgsqlDbType.Text, r) : new ColumnPlan(row.Clr, r, r)
            : null;
    }

    /// <summary>
    /// The refusal of a column, with the cast that reads it: its text, or for money the number, whose
    /// scale the binary form does not carry.
    /// </summary>
    private static ColumnReadRefusal Refusal(Npgsql.Schema.NpgsqlDbColumn column)
    {
        var isArray = column.PostgresType is Npgsql.PostgresTypes.PostgresArrayType;
        var element = isArray ? ((Npgsql.PostgresTypes.PostgresArrayType)column.PostgresType).Element : column.PostgresType;
        var target = element.Name == "money" ? "numeric" : "text";
        var name = QuoteIfNeeded(column.ColumnName);
        return new ColumnReadRefusal(column.ColumnName, column.DataTypeName, $"{name}::{target}{(isArray ? "[]" : "")} AS {name}");
    }

    private static readonly PostgreSqlDialect Dialect = new();

    private static string QuoteIfNeeded(string name)
        => Dialect.NeedsQuoting(name) ? "\"" + name.Replace("\"", "\"\"") + "\"" : name;

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        if (Columns == null || Schema == null || _connection == null)
            throw new InvalidOperationException("Call OpenAsync first.");

        var copySql = $"COPY ({_query}) TO STDOUT (FORMAT BINARY)";
        var process = _connection.ProcessID;
        await using var exporter = await AnswerAsync(process, copySql, () => _connection.BeginBinaryExportAsync(copySql, ct), ct);

        // Fixed part of a row's size, from the Arrow schema; variable-width columns add their
        // payload per value through the AddBytes callback below (see the dual bound in the inner loop).
        int fixedBytesPerRow = 0;
        for (int i = 0; i < Columns.Count; i++)
            fixedBytesPerRow += Apache.Arrow.Ado.ArrowByteSize.FixedWidth(Schema.FieldsList[i].DataType);

        Func<Task<(RecordBatch? Batch, bool Ended)>> next = () => ReadBatchAsync(exporter, fixedBytesPerRow, ct);
        while (true)
        {
            var (batch, ended) = await AnswerAsync(process, copySql, next, ct);
            if (batch is not null) yield return batch;
            if (ended) break;
        }
    }

    /// <summary>
    /// What the COPY answers to <paramref name="call"/>. When the run stops waiting for it, cancelled or past its limit,
    /// Npgsql only leaves the connection, and the server sees that when it next writes into it: it is told to stop the query.
    /// A connection whose COPY fails, whatever the cause, is closed with the reader and serves no other.
    /// </summary>
    /// <remarks>
    /// It is told while the call still waits too: the exporter reads a cell synchronously, where the token does not reach it,
    /// and a row whose cells cross two packets holds the run as long as the query needs for the second.
    /// </remarks>
    private async Task<T> AnswerAsync<T>(int process, string copySql, Func<Task<T>> call, CancellationToken ct)
    {
        Action cancel = () => CancelOnTheServer(process, copySql);
        try
        {
            return await InterruptibleCall.RunAsync(cancel, call, ct);
        }
        catch (Exception fault)
        {
            // Npgsql may lose its place in an answer that ends on an error, and gives the connection back to its pool all the same:
            // the next query it served would fail on what is left there.
            NpgsqlConnection.ClearPool(_connection!);
            if (ct.IsCancellationRequested || fault.InnerException is TimeoutException)
            {
                try
                {
                    cancel();
                }
                catch (Exception)
                {
                    // The run reports why it stopped waiting, not why the server could not be told.
                }
            }
            throw;
        }
    }

    // Asks the server, on a connection of its own: during a COPY Npgsql's cancel sends the server nothing and ends only its
    // asynchronous reads. The statement is matched as well as the process, which a pooler between the two may number its own way.
    private void CancelOnTheServer(int process, string statement)
    {
        using var connection = new NpgsqlConnection(_sessionConnectionString);
        connection.Open();
        // A server that answers no more does not hold the run that stops.
        using var cancel = new NpgsqlCommand(
            "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE pid = @process AND query <> '' AND left(@statement, length(query)) = query",
            connection)
        { CommandTimeout = 30 };
        cancel.Parameters.AddWithValue("process", process);
        cancel.Parameters.AddWithValue("statement", statement);
        cancel.ExecuteNonQuery();
    }

    // The next rows of the export, or none when it holds no more.
    private async Task<(RecordBatch? Batch, bool Ended)> ReadBatchAsync(NpgsqlBinaryExporter exporter, int fixedBytesPerRow, CancellationToken ct)
    {
        int targetBatchSize = BatchSize;
        long maxBatchBytes = MaxBatchBytes;
        long batchBytes = 0;
        void AddBytes(long n) => batchBytes += n;

        var readers = new (Action<NpgsqlBinaryExporter> Read, Func<IArrowArray> Build)[Columns!.Count];
        for (int i = 0; i < readers.Length; i++)
            readers[i] = BuildBinaryColumnReader(_plans[i], Schema!.FieldsList[i], AddBytes);

        int rowsInBuffer = 0;
        bool streamEnded = false;
        while (rowsInBuffer < targetBatchSize)
        {
            var startRowVt = exporter.StartRowAsync(ct);
            int startRowResult = startRowVt.IsCompletedSuccessfully ? startRowVt.Result : await startRowVt;
            if (startRowResult == -1)
            {
                streamEnded = true;
                break;
            }

            ReadRow(exporter, readers, ++_recordsRead);
            rowsInBuffer++;
            batchBytes += fixedBytesPerRow;

            // Dual bound: flush on row count or on the soft byte cap, whichever hits first.
            if (maxBatchBytes > 0 && batchBytes >= maxBatchBytes)
                break;
        }

        if (rowsInBuffer == 0) return (null, true);

        var arrays = new IArrowArray[readers.Length];
        for (int i = 0; i < arrays.Length; i++)
            arrays[i] = readers[i].Build();
        return (new RecordBatch(Schema, arrays, rowsInBuffer), streamEnded);
    }

    /// <summary>
    /// One row off the export. A value that cannot be read is refused by its column: a driver's message
    /// names neither the column nor a way out, and can quote the value.
    /// </summary>
    private void ReadRow(NpgsqlBinaryExporter exporter, (Action<NpgsqlBinaryExporter> Read, Func<IArrowArray> Build)[] readers, long record)
    {
        int i = 0;
        try
        {
            for (; i < readers.Length; i++)
                readers[i].Read(exporter);
        }
        catch (PostgresTemporal.UnreadableValue fault)
        {
            throw RefuseValue(i, record, fault.Message);
        }
        catch (Exception fault) when (fault is Apache.Arrow.Serialization.ArrowValueException
                                      || Apache.Arrow.Serialization.ArrowValueException.IsValueFault(fault))
        {
            var type = ArrowTypeMap.Spell(Schema!.FieldsList[i]);
            throw RefuseValue(i, record, $"holds a value that does not fit {type}");
        }
    }

    private ColumnValueRefusedException RefuseValue(int column, long record, string problem)
    {
        var name = Columns![column].Name;
        var quoted = QuoteIfNeeded(name);
        return new ColumnValueRefusedException(
            $"Record {record}", name, _sourceTypes[column], problem, $"Select it as: {quoted}::text AS {quoted}");
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection != null) await _connection.DisposeAsync();
    }

    private static (Action<NpgsqlBinaryExporter> Read, Func<IArrowArray> Build) BuildBinaryColumnReader(ColumnPlan plan, Field field, Action<long> addBytes)
    {
        if (field.DataType is ListType listType)
            return BuildBinaryListReader(field, listType, plan.DecodeAs);

        var textReadType = plan.DecodeAs ?? NpgsqlTypes.NpgsqlDbType.Text;

        return plan.Builder switch
        {
            NpgsqlTypes.NpgsqlDbType.Boolean => Cells(new BooleanArray.Builder(),
                (e, b) => b.Append(e.Read<bool>()), b => b.AppendNull(), b => b.Build()),

            NpgsqlTypes.NpgsqlDbType.Smallint => Cells(new Int16Array.Builder(),
                (e, b) => b.Append(e.Read<short>()), b => b.AppendNull(), b => b.Build()),

            NpgsqlTypes.NpgsqlDbType.Integer => Cells(new Int32Array.Builder(),
                (e, b) => b.Append(e.Read<int>()), b => b.AppendNull(), b => b.Build()),

            NpgsqlTypes.NpgsqlDbType.Bigint => Cells(new Int64Array.Builder(),
                (e, b) => b.Append(e.Read<long>()), b => b.AppendNull(), b => b.Build()),

            NpgsqlTypes.NpgsqlDbType.Real => Cells(new FloatArray.Builder(),
                (e, b) => b.Append(e.Read<float>()), b => b.AppendNull(), b => b.Build()),

            NpgsqlTypes.NpgsqlDbType.Double => Cells(new DoubleArray.Builder(),
                (e, b) => b.Append(e.Read<double>()), b => b.AppendNull(), b => b.Build()),

            NpgsqlTypes.NpgsqlDbType.Numeric => BuildNumeric(field),

            NpgsqlTypes.NpgsqlDbType.Text => Cells(new PayloadTrackingStringBuilder(),
                (e, b) =>
                {
                    // The builder counts a string's UTF-8 bytes to encode it in place; the growth of its payload hands
                    // that count back, where counting again would walk every string a second time.
                    var before = b.PayloadBytes;
                    b.Append(e.Read<string>(textReadType));
                    addBytes(b.PayloadBytes - before);
                },
                b => b.AppendNull(), b => b.Build()),

            NpgsqlTypes.NpgsqlDbType.Bytea => Cells(new BinaryArray.Builder(),
                (e, b) =>
                {
                    var bytes = e.Read<byte[]>();
                    b.Append(bytes.AsSpan());
                    addBytes(bytes.Length);
                },
                b => b.AppendNull(), b => b.Build()),

            NpgsqlTypes.NpgsqlDbType.Uuid => Cells(new FixedSizeBinaryArrayBuilder(16),
                (e, b) => b.Append(ArrowTypeMapper.ToArrowUuidBytes(e.Read<Guid>())), b => b.AppendNull(), b => b.Build()),

            NpgsqlTypes.NpgsqlDbType.Date => Cells(new Date32Array.Builder(),
                (e, b) => b.Append(PostgresTemporal.Date(e.Read<int>(NpgsqlTypes.NpgsqlDbType.Date)).ToDateTime(TimeOnly.MinValue)),
                b => b.AppendNull(), b => b.Build()),

            // A wall clock of no kind, as PostgresTemporal builds it: a raw Append would resolve it against the local zone. The
            // binary form of a timestamptz is the wall clock of UTC, so it is read the same way.
            NpgsqlTypes.NpgsqlDbType.Timestamp or NpgsqlTypes.NpgsqlDbType.TimestampTz => Cells(
                new TimestampArray.Builder((TimestampType)field.DataType),
                (e, b) => b.Append(TemporalNormalization.ToOffset(PostgresTemporal.Timestamp(e.Read<long>(plan.Builder)))),
                b => b.AppendNull(), b => b.Build()),

            NpgsqlTypes.NpgsqlDbType.Time => Cells(new Time64Array.Builder((Time64Type)field.DataType),
                (e, b) => b.Append(e.Read<TimeOnly>()), b => b.AppendNull(), b => b.Build()),

            // OpenAsync refuses every type it has no plan for, so no column reaches here unplanned.
            _ => throw new InvalidOperationException($"No reader for the planned type {plan.Builder}.")
        };
    }

    /// <summary>
    /// Reads a Postgres array column from the binary COPY stream into an Arrow list. Npgsql
    /// materializes the array itself (int[], string[]…), so the element type never has to be known
    /// at compile time here; the column's appender (<see cref="ArrowTypeMapper.CreateAppender"/>) walks it and
    /// refuses an element of another type naming the column.
    /// </summary>
    private static (Action<NpgsqlBinaryExporter> Read, Func<IArrowArray> Build) BuildBinaryListReader(Field field, ListType listType, NpgsqlTypes.NpgsqlDbType? reportedType)
    {
        var appender = ArrowTypeMapper.CreateAppender(field);

        // Npgsql needs the concrete array type to decode the binary payload; Read<object>() yields
        // nothing usable. Nullable element types throughout, because a Postgres array may hold
        // NULLs and reading those into int[] throws. Chosen once per column, not per row.
        Func<NpgsqlBinaryExporter, object?> readArray = listType.ValueDataType switch
        {
            BooleanType => e => e.Read<bool?[]>(),
            Int16Type => e => e.Read<short?[]>(),
            Int32Type => e => e.Read<int?[]>(),
            Int64Type => e => e.Read<long?[]>(),
            FloatType => e => e.Read<float?[]>(),
            DoubleType => e => e.Read<double?[]>(),
            Decimal128Type => e => e.Read<decimal?[]>(),
            // Under the column's own array type, jsonb[] elements drop their version byte; an
            // array type Npgsql does not name (an enum[]) keeps the untyped read.
            StringType => reportedType is { } arrayType
                ? e => e.Read<string?[]>(arrayType)
                : e => e.Read<string?[]>(),
            // Off the binary form, as a scalar is: infinity has no element of its own among dates.
            TimestampType => e => PostgresTemporal.Timestamps(e.Read<long?[]>(reportedType!.Value)),
            Date32Type => e => PostgresTemporal.Dates(e.Read<int?[]>(reportedType!.Value)),
            _ => throw new NotSupportedException(
                $"Postgres array of {ArrowTypeMap.Spell(listType.ValueDataType)} is not supported. " +
                "Cast the column in your query, for example with array_to_json(col)::text.")
        };

        return Cells(appender, (e, a) => a.Append(readArray(e)), a => a.AppendNull(), a => a.Build());
    }

    /// <summary>A string builder that exposes the UTF-8 bytes of the values appended since its last clear.</summary>
    private sealed class PayloadTrackingStringBuilder : StringArray.Builder
    {
        public int PayloadBytes => Offset;
    }

    // The cells of one column: what a null one does is the same for every type.
    private static (Action<NpgsqlBinaryExporter>, Func<IArrowArray>) Cells<TBuilder>(
        TBuilder builder, Action<NpgsqlBinaryExporter, TBuilder> append, Action<TBuilder> appendNull, Func<TBuilder, IArrowArray> build)
        => (e =>
            {
                if (e.IsNull) { e.Skip(); appendNull(builder); }
                else append(e, builder);
            },
            () => build(builder));

    /// <summary>
    /// A numeric column. The builder counts the digits of the value it is handed, not of the value padded
    /// to the column's scale, so the column's width refuses a value past its precision first; the row's
    /// reader names the column.
    /// </summary>
    private static (Action<NpgsqlBinaryExporter>, Func<IArrowArray>) BuildNumeric(Field field)
    {
        var type = (Decimal128Type)field.DataType;
        var width = DecimalWidth.Of(field);
        return Cells(
            new Decimal128Array.Builder(type),
            (e, b) =>
            {
                var value = e.Read<decimal>();
                if (!width.TryRead(value, out _)) throw new OverflowException();
                b.Append(DecimalWidth.ForBuilder(value, type.Scale));
            },
            b => b.AppendNull(), b => b.Build());
    }
}
