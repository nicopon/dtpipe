using System.Data;
using System.Data.Common;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Ado;
using Apache.Arrow.Ado.Consumer;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Oracle.ManagedDataAccess.Client;
using Oracle.ManagedDataAccess.Types;

namespace DtPipe.Adapters.Oracle;

/// <summary>
/// Columnar stream reader for Oracle. Produces Apache Arrow RecordBatches directly
/// from OracleDataReader via typed column consumers (no boxing).
/// </summary>
public sealed class OracleReader : AdoColumnarReader, IRequiresOptions<OracleReaderOptions>
{
    public OracleReader(string connectionString, string query, OracleReaderOptions options, int queryTimeout = 0)
        : this(connectionString, new SourceStatement(query), options, queryTimeout)
    {
    }

    public OracleReader(string connectionString, SourceStatement statement, OracleReaderOptions options, int queryTimeout = 0)
    {
        ValidateQueryIsSafeSelect(statement.Query, "FLASHBACK", "PURGE", "CALL", "LOCK", "EXPLAIN");
        Statement = statement;
        Connection = new OracleConnection(connectionString);
        // ODP.NET prefetches no LONG / LONG RAW byte unless told to: left at its default, the column reads
        // back empty with no error. -1 fetches the whole value, at the memory cost of any large text column.
        Command = new OracleCommand(statement.Query, (OracleConnection)Connection)
        {
            FetchSize = options.FetchSize,
            CommandTimeout = queryTimeout,
            InitialLONGFetchSize = -1
        };
    }

    public override async Task OpenAsync(CancellationToken ct = default)
    {
        await Connection!.OpenAsync(ct);

        Reader = await ExecuteStatementAsync(CommandBehavior.SequentialAccess, ct);
        Columns = ExtractColumns((OracleDataReader)Reader);

        // Build Arrow schema from PipeColumnInfo via ArrowTypeMapper — guarantees consistency
        Schema = ArrowSchemaFactory.Create(Columns);

        Config = new AdoToArrowConfigBuilder()
            .SetTypeResolver(DeclaredTypeResolver)
            .SetTargetBatchSize(BatchSize)
            .SetMaxBatchBytes(MaxBatchBytes)
            .Build();
    }

    // The DateTime the driver gives stops at a tenth of a microsecond, where a TIMESTAMP(9) goes on for two digits.
    protected override Func<IArrowType, int, IAdoConsumer> GetConsumerFactory() => (type, ordinal)
        => type is TimestampType moment && Reader!.GetDataTypeName(ordinal).StartsWith("TimeStamp", StringComparison.OrdinalIgnoreCase)
            ? new NanosecondGuard(AdoConsumerFactory.Create(moment, ordinal), ordinal)
            : AdoConsumerFactory.Create(type, ordinal);

    private static List<PipeColumnInfo> ExtractColumns(OracleDataReader reader)
    {
        var columns = new List<PipeColumnInfo>(reader.FieldCount);
        var schemaTable = reader.GetSchemaTable();

        if (schemaTable is null)
        {
            for (var i = 0; i < reader.FieldCount; i++)
            {
                var name = reader.GetName(i);
                columns.Add(new PipeColumnInfo(name, reader.GetFieldType(i), true,
                    IsCaseSensitive: name != name.ToUpperInvariant()));
            }
            return columns;
        }

        foreach (DataRow row in schemaTable.Rows)
        {
            var name = row["ColumnName"]?.ToString() ?? $"Column{columns.Count}";
            var clrType = row["DataType"] as Type ?? typeof(object);
            var allowNull = row["AllowDBNull"] as bool? ?? true;
            var (precision, scale) = DeclaredDecimalShape(row);

            // ODP.NET surfaces a NUMBER(p,s) with a small p as Double, which cannot hold what the
            // column declares; BINARY_DOUBLE reports no precision and stays a Double.
            if (clrType == typeof(double) && precision is not null)
                clrType = typeof(decimal);

            columns.Add(new PipeColumnInfo(name, clrType, allowNull,
                IsCaseSensitive: name != name.ToUpperInvariant(),
                Precision: clrType == typeof(decimal) ? precision : null,
                Scale: clrType == typeof(decimal) ? scale : null));
        }

        return columns;
    }

    // ODP.NET reports an unconstrained NUMBER (and FLOAT) as precision 38, scale 127: nothing declared.
    private const int UndeclaredScale = 127;

    private static (int? Precision, int? Scale) DeclaredDecimalShape(DataRow row)
    {
        if (row["NumericPrecision"] is not (short or int) || row["NumericScale"] is not (short or int))
            return (null, null);

        var precision = Convert.ToInt32(row["NumericPrecision"]);
        var scale = Convert.ToInt32(row["NumericScale"]);
        return scale == UndeclaredScale || precision < 1 ? (null, null) : (precision, scale);
    }

    /// <summary>Refuses a moment whose last digits the driver's DateTime does not show, then lets the ordinary consumer read it.</summary>
    private sealed class NanosecondGuard(IAdoConsumer inner, int ordinal) : IAdoConsumer
    {
        public IArrowType ArrowType => inner.ArrowType;
        public long EstimatedByteSize => inner.EstimatedByteSize;

        public void Consume(DbDataReader reader)
        {
            if (!reader.IsDBNull(ordinal) && reader.GetProviderSpecificValue(ordinal) switch
            {
                OracleTimeStamp t => t.Nanosecond % 1000 != 0,
                OracleTimeStampTZ t => t.Nanosecond % 1000 != 0,
                OracleTimeStampLTZ t => t.Nanosecond % 1000 != 0,
                _ => false
            })
                throw new FinerThanUnitException();
            inner.Consume(reader);
        }

        public IArrowArray BuildArray() => inner.BuildArray();
        public void Reset() => inner.Reset();
        public void Dispose() => inner.Dispose();
    }

    public override async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();
    }
}
