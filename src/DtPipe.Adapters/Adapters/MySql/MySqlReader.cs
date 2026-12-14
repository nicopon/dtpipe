using System.Data;
using Apache.Arrow.Ado;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Adapters.Common;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using MySqlConnector;

namespace DtPipe.Adapters.MySql;

/// <summary>
/// Columnar stream reader for MySQL. Produces Apache Arrow RecordBatches from MySqlDataReader
/// through typed column consumers.
/// </summary>
public sealed class MySqlReader : AdoColumnarReader
{
    private Func<IArrowType, int, IAdoConsumer>? _consumerFactory;

    public MySqlReader(string connectionString, string query, int queryTimeout = 0)
        : this(connectionString, new SourceStatement(query), queryTimeout)
    {
    }

    public MySqlReader(string connectionString, SourceStatement statement, int queryTimeout = 0)
    {
        ValidateQueryIsSafeSelect(statement.Query, "SHOW", "DESCRIBE", "EXPLAIN");
        Statement = statement;
        Connection = new MySqlConnection(connectionString);
        Command = new MySqlCommand(statement.Query, (MySqlConnection)Connection) { CommandTimeout = queryTimeout };
    }

    public override async Task OpenAsync(CancellationToken ct = default)
    {
        await Connection!.OpenAsync(ct);

        // No explicit transaction here, unlike the SQL Server reader. MySQL's default InnoDB
        // isolation is REPEATABLE READ, which already gives a consistent snapshot for the life of
        // a transaction — but opening one would hold it across the whole stream, pinning undo log
        // on the server for a read that may last minutes. Streaming outside a transaction matches
        // what mysqldump --single-transaction avoids paying when consistency is not requested.
        Reader = await ExecuteStatementAsync(CommandBehavior.SequentialAccess, ct);

        var dbColumns = ((MySqlDataReader)Reader).GetColumnSchema();

        // Build PipeColumnInfo from DB schema (CLR types) — authoritative for DtPipe pipeline
        var columns = new List<PipeColumnInfo>(dbColumns.Count);
        foreach (var col in dbColumns)
        {
            columns.Add(new PipeColumnInfo(
                col.ColumnName,
                AnnouncedClrType(col.DataType, col is MySqlDbColumn mysqlColumn ? mysqlColumn.ProviderType : default),
                col.AllowDBNull ?? true,
                // MySQL compares column identifiers case-insensitively regardless of the server's
                // lower_case_table_names, so no column ever needs case-preserving quoting.
                IsCaseSensitive: false,
                Precision: (int?)col.NumericPrecision,
                Scale: (int?)col.NumericScale
            ));
        }
        Columns = columns;

        // Build Arrow schema from PipeColumnInfo via ArrowTypeMapper — guarantees consistency
        Schema = ArrowSchemaFactory.Create(Columns);

        // MySQL has no UUID type; MySqlConnector surfaces CHAR(36) columns as Guid under its
        // default GuidFormat. Route those through the same consumer SQL Server uses so the value
        // lands as canonical arrow.uuid bytes rather than a 36-character string.
        var guidColumnIndexes = new HashSet<int>(
            dbColumns.Select((c, i) => (c, i))
                     .Where(x => x.c.DataType == typeof(Guid))
                     .Select(x => x.i));

        Config = new AdoToArrowConfigBuilder()
            .SetTypeResolver(DeclaredTypeResolver)
            .SetTargetBatchSize(BatchSize)
            .SetMaxBatchBytes(MaxBatchBytes)
            .Build();

        _consumerFactory = (arrowType, colIdx) =>
            guidColumnIndexes.Contains(colIdx)
                ? new GuidAsBytesConsumer(colIdx)
                : AdoConsumerFactory.Create(arrowType, colIdx);
    }

    protected override Func<IArrowType, int, IAdoConsumer>? GetConsumerFactory() => _consumerFactory;

    /// <summary>
    /// MySqlConnector reports a DATE column as <see cref="DateTime"/>; the column holds a date, and
    /// is announced as one so a DATE copied to a DATE column matches its type. Its batch
    /// reads it through the Date32 consumer. A TIME column is announced as a <see cref="TimeOnly"/>
    /// likewise. Any other driver type is announced as the driver reports it.
    /// </summary>
    internal static Type AnnouncedClrType(Type? driverType, MySqlDbType providerType)
        => driverType == typeof(DateTime) && providerType is MySqlDbType.Date or MySqlDbType.Newdate
            ? typeof(DateOnly)
            : driverType == typeof(TimeSpan) && providerType == MySqlDbType.Time
                ? typeof(TimeOnly)
                : driverType ?? typeof(object);
}
