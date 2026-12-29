using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Adapters.SqlServer;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Tests.Unit.Conformance;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.Tests.Integration.Conformance;

/// <summary>
/// The server half of the conformance table, whose gates are in the unit half: a server's cells need
/// the server. <c>tests/scripts/validate_type_conformance.sh</c> plays it with the endpoints of the test
/// infrastructure; without them each cell is skipped.
/// </summary>
[Collection("console-serial")]
public sealed class ServerConformanceTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dtpipe-server-face-" + Guid.NewGuid().ToString("N"));

    public ServerConformanceTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private const string Uuid = "6f9619ff-8b86-d011-b42d-00c04fc964ff";

    /// <summary>What a server's reader hands over on both paths, as its JSONL value; <c>named</c> is a refusal naming the column.</summary>
    private static readonly (string Server, string Expression, string Expected, string? KnownFalse)[] Reads =
    [
        ("pg", "true", "true", null),
        ("pg", "(-300)::smallint", "-300", null),
        ("pg", "(-5000000000)::bigint", "-5000000000", null),
        ("pg", "1.5::double precision", "1.5", null),
        ("pg", "4.2::numeric(10,2)", "4.20", null),
        ("pg", "4.29::numeric", "4.29", null),
        ("pg", "4.50::numeric", "4.5", null),
        ("pg", "1.5000000000000000000000::numeric", "1.5", null),
        ("pg", "0.0000000000000000000001::numeric", "named", null),
        ("pg", "'x'::text", "x", null),
        ("pg", "DATE '2024-01-02'", "2024-01-02", null),
        ("pg", "TIME '10:11:12.123456'", "10:11:12.123456", null),
        ("pg", "TIMESTAMP '2024-01-02 03:04:05'", "2024-01-02T03:04:05.0000000", null),
        ("pg", "TIMESTAMPTZ '2024-01-02 03:04:05+00'", "2024-01-02T03:04:05.0000000+00:00", null),
        ("pg", $"'{Uuid}'::uuid", Uuid, null),
        ("pg", "INTERVAL '1 hour'", "named", null),
        ("pg", "'infinity'::timestamp", "named", null),
        ("pg", "'-infinity'::timestamp", "named", null),
        ("pg", "'infinity'::timestamptz", "named", null),
        ("pg", "'-infinity'::timestamptz", "named", null),
        ("pg", "'infinity'::date", "named", null),
        ("pg", "'-infinity'::date", "named", null),
        ("pg", "ARRAY['infinity'::timestamp]", "named", null),
        ("pg", "ARRAY['-infinity'::date]", "named", null),
        ("pg", "DATE '0001-01-01'", "0001-01-01", null),
        ("pg", "TIMESTAMP '0001-01-01 00:00:00'", "0001-01-01T00:00:00.0000000", null),
        ("pg", "ARRAY[TIMESTAMP '2024-01-02 03:04:05', NULL]", """["2024-01-02T03:04:05.0000000",null]""", null),
        ("pg", "ARRAY[DATE '2024-01-02', NULL]", """["2024-01-02",null]""", null),
        ("pg", "DATE '0044-03-15 BC'", "named", null),
        ("pg", "'NaN'::numeric", "named", null),
        ("pg", "12345678901234567890123456789.5::numeric", "named", null),
        ("pg", "'1234567890123456789012345'::numeric(25,0)", "1234567890123456789012345", null),
        ("pg", "'100000000000000000000.5'::numeric", "named", null),
        ("pg", "'99999999999999999999.5'::numeric", "99999999999999999999.5", null),
        ("pg", "ARRAY[ARRAY['a','b'],ARRAY['c','d']]", "named", null),
        ("mysql", "CAST(-5000000000 AS SIGNED)", "-5000000000", null),
        ("mysql", "CAST(4.2 AS DECIMAL(10,2))", "4.20", null),
        ("mysql", "'x'", "x", null),
        ("mysql", "DATE '2024-01-02'", "2024-01-02", null),
        ("mysql", "CAST('10:11:12.123456' AS TIME(6))", "10:11:12.123456", null),
        ("mysql", "CAST('2024-01-02 03:04:05' AS DATETIME)", "2024-01-02T03:04:05.0000000", null),
        ("mssql", "CAST(1 AS BIT)", "true", null),
        ("mssql", "CAST(-70000 AS INT)", "-70000", null),
        ("mssql", "CAST(4.2 AS DECIMAL(10,2))", "4.20", null),
        ("mssql", "CAST(12.5 AS MONEY)", "12.5000", null),
        ("mssql", "'x'", "x", null),
        ("mssql", "CAST('2024-01-02' AS DATE)", "2024-01-02", null),
        ("mssql", "CAST('10:11:12.123456' AS TIME(6))", "10:11:12.123456", null),
        ("mssql", "CAST('10:11:12.1234567' AS TIME(7))", "named", null),
        ("mssql", "CAST('2024-01-02T03:04:05' AS DATETIME2)", "2024-01-02T03:04:05.0000000", null),
        ("mssql", "CAST('2024-01-02T03:04:05+00:00' AS DATETIMEOFFSET)", "2024-01-02T03:04:05.0000000+00:00", null),
        ("mssql", "CAST('2024-01-02T03:04:05+02:00' AS DATETIMEOFFSET)", "2024-01-02T01:04:05.0000000+00:00", null),
        ("mssql", "CAST('2024-01-02T03:04:05.1234567' AS DATETIME2(7))", "named", null),
        ("mssql", "CAST('2024-01-02T03:04:05.1234567+02:00' AS DATETIMEOFFSET(7))", "named", null),
        ("mssql", $"CAST('{Uuid}' AS UNIQUEIDENTIFIER)", Uuid, null),
        ("ora", "CAST(42 AS NUMBER(10))", "42", null),
        ("ora", "CAST(4.2 AS NUMBER(10,2))", "4.20", null),
        ("ora", "CAST(4.29 AS NUMBER(38,5))", "4.29000", null),
        ("ora", "'x'", "x", null),
        ("ora", "TIMESTAMP '2024-01-02 03:04:05'", "2024-01-02T03:04:05.0000000", null),
        ("ora", "CAST(TIMESTAMP '2024-01-02 03:04:05.123456' AS TIMESTAMP(9))", "2024-01-02T03:04:05.1234560", null),
        ("ora", "TIMESTAMP '2024-01-02 03:04:05.123456089'", "named", null),
        ("ora", "TIMESTAMP '2024-01-02 03:04:05.123456089 +02:00'", "named", null),
        ("ora", "INTERVAL '1 02:03:04.123456' DAY TO SECOND", "1.02:03:04.1234560", null),
        ("ora", "INTERVAL '0 10:11:12.1234567' DAY TO SECOND(7)", "named", null),
    ];

    /// <summary>What a server gives back of a column it was handed, as a JSONL value.</summary>
    private static readonly (string Server, string Case, string Expected, string? KnownFalse)[] Writes =
    [
        ("pg", "int64", "-5000000000", null),
        ("pg", "double", "1.5", null),
        ("pg", "decimal128(10,2)", "4.29", null),
        ("pg", "decimal-undeclared-fraction", "1.23456", null),
        ("pg", "decimal128(38,18)", "4.290000000000000000", null),
        ("pg", "decimal128-wide", "12345678901234567.891000000000", null),
        ("pg", "date32", "2024-01-02", null),
        ("pg", "time64(us)", "10:11:12.123456", null),
        ("pg", "timestamp(us)", "2024-01-02T03:04:05.1234560", null),
        ("pg", "timestamp(us,UTC)", "2024-01-02T03:04:05.1234560+00:00", null),
        ("pg", "uuid", Uuid, null),
        ("pg", "struct", """{"a":1,"b":"x"}""", null),
        ("pg", "double-nan", "named", null),
        ("mysql", "int64", "-5000000000", null),
        ("mysql", "double", "1.5", null),
        ("mysql", "decimal128(10,2)", "4.29", null),
        ("mysql", "decimal-undeclared-fraction", "1.234560000000000000", null),
        ("mysql", "date32", "2024-01-02", null),
        ("mysql", "timestamp(us)", "2024-01-02T03:04:05.1234560", null),
        ("mssql", "int64", "-5000000000", null),
        ("mssql", "double", "1.5", null),
        ("mssql", "decimal128(10,2)", "4.29", null),
        ("mssql", "decimal-undeclared-fraction", "1.234560000000000000", null),
        ("mssql", "date32", "2024-01-02", null),
        ("mssql", "time64(us)", "10:11:12.123456", null),
        ("mssql", "timestamp(us)", "2024-01-02T03:04:05.1234560", null),
        ("mssql", "timestamp(us,UTC)", "2024-01-02T03:04:05.1234560+00:00", null),
        ("mssql", "uuid", Uuid, null),
        ("ora", "int64", "-5000000000", null),
        ("ora", "double", "1.5", null),
        ("ora", "decimal128(10,2)", "4.29", null),
        ("ora", "decimal-undeclared-fraction", "1.23456", null),
        ("ora", "date32", "2024-01-02T00:00:00.0000000", null),
        ("ora", "timestamp(us)", "2024-01-02T03:04:05.1234560", null),
        ("ora", "timestamp(us,UTC)", "2024-01-02T03:04:05.1234560+00:00", null),
    ];

    /// <summary>
    /// What SQL Server gives back of a MAX column written from a batch, into a table the writer creates or
    /// one already there; the cell drives the writer itself. What each road hands the bulk copy is the unit
    /// half, in <c>WriteConformanceTests</c>.
    /// </summary>
    private static readonly (string Case, bool Created, string Column, string Expected, string? KnownFalse)[] SqlServerMaxColumns =
    [
        ("binary", true, "VARBINARY(MAX)", "YWJj", null),
        ("binary", false, "VARBINARY(MAX)", "YWJj", null),
        ("string", true, "NVARCHAR(MAX)", "h\u00e9llo", null),
        ("int32", false, "NVARCHAR(MAX)", "-70000", null),
    ];

    private const string Moment = "TIMESTAMP '2024-03-01 10:11:12.123456'";
    private const string Bytes = @"'\x01\x02'::BLOB";

    // A point as MySQL stores and reads one: its SRID, 0, then its WKB.
    private const string Point = @"'\x00\x00\x00\x00\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xF0\x3F\x00\x00\x00\x00\x00\x00\x00\x40'::BLOB";

    private static readonly string[] Roads = ["row", "columnar"];

    /// <summary>
    /// What a server's column already there gives back of a value of another type, written with no step and behind
    /// <c>--filter "true"</c>: the same on both, the value the column keeps whole or <c>named</c>, a refusal naming the
    /// column. A text reads as the column's type and is refused where the column would round or cut it; a double is read
    /// at its 15 digits; a pair with no conversion is refused. The source is a CSV of a <c>text</c> or a <c>double</c>,
    /// or <c>duck</c>, whose value is the expression DuckDB reads. <c>mysqlstd</c> is MySQL under
    /// <c>--insert-mode Standard</c>, what a server with <c>local_infile=OFF</c> gets, and <c>orabulk</c> Oracle under
    /// <c>--insert-mode Bulk</c>, whose load cuts what its column is too short for.
    /// </summary>
    private static readonly (string Server, string Column, string Source, string Value, string Expected)[] TypedColumns =
    [
        ("pg", "INTEGER", "text", "42", "42"),
        ("pg", "INTEGER", "text", "2.5", "named"),
        ("pg", "NUMERIC(10,2)", "text", "4.29", "4.29"),
        ("pg", "NUMERIC(10,2)", "text", "12.345", "named"),
        ("pg", "DOUBLE PRECISION", "text", "1,5", "named"),
        ("pg", "DOUBLE PRECISION", "text", "0.12345678901234567890", "named"),
        ("pg", "BOOLEAN", "text", "true", "true"),
        ("pg", "DATE", "text", "2024-01-02", "2024-01-02"),
        ("pg", "DATE", "text", "2024-01-02 03:04:05", "named"),
        ("pg", "TIMESTAMP", "text", "2024-01-02 03:04:05.123456", "2024-01-02T03:04:05.1234560"),
        ("pg", "TIMESTAMP", "text", "2024-01-02 03:04:05.1234567", "named"),
        ("pg", "UUID", "text", Uuid, Uuid),
        ("pg", "NUMERIC(18,3)", "double", "1.23456", "named"),
        ("pg", "NUMERIC(18,2)", "double", "0.30000000000000004", "0.30"),
        ("pg", "INTEGER", "double", "2.5", "named"),
        ("pg", "INTEGER", "double", "1998.9999999999998", "1999"),
        ("mssql", "DECIMAL(10,2)", "text", "12.345", "named"),
        ("mssql", "DECIMAL(10,2)", "text", "1,5", "named"),
        ("mssql", "FLOAT", "text", "1,5", "named"),
        ("mssql", "DATE", "text", "2024-01-02", "2024-01-02"),
        ("mssql", "DATE", "text", "2024-01-02 03:04:05", "named"),
        ("mssql", "DATETIME2(6)", "text", "2024-01-02 03:04:05.1234567", "named"),
        ("mssql", "TIME(6)", "text", "10:11:12.123456", "10:11:12.123456"),
        ("mssql", "UNIQUEIDENTIFIER", "text", Uuid, Uuid),
        ("mssql", "DECIMAL(18,3)", "double", "1.23456", "named"),
        ("mssql", "INT", "double", "1998.9999999999998", "1999"),
        ("mysql", "DECIMAL(10,2)", "text", "12.345", "named"),
        ("mysql", "DATE", "text", "2024-01-02 03:04:05", "named"),
        ("mysql", "DATETIME(6)", "text", "2024-01-02 03:04:05.1234567", "named"),
        ("mysql", "INT", "text", "42", "42"),
        ("mysql", "DECIMAL(18,2)", "double", "0.30000000000000004", "0.30"),
        ("mysql", "INT", "double", "2.5", "named"),
        ("ora", "NUMBER(10,2)", "text", "12.345", "named"),
        ("ora", "NUMBER(10)", "text", "2.5", "named"),
        ("ora", "NUMBER(10,2)", "text", "4.29", "4.29"),
        ("ora", "DATE", "text", "2024-01-02 03:04:05", "2024-01-02T03:04:05.0000000"),
        ("ora", "NUMBER(18,3)", "double", "1.23456", "named"),
        ("ora", "NUMBER(10)", "double", "1998.9999999999998", "1999"),
        ("pg", "BIGINT", "duck", "5::INTEGER", "5"),
        ("pg", "SMALLINT", "duck", "70000::INTEGER", "named"),
        ("pg", "NUMERIC(10,2)", "duck", "5::INTEGER", "5.00"),
        ("pg", "TEXT", "duck", Moment, "2024-03-01 10:11:12.123456"),
        ("pg", "UUID", "duck", "1.5::DECIMAL(10,2)", "named"),
        ("pg", "TIME", "duck", "5::BIGINT", "named"),
        ("pg", "INTEGER", "duck", "[1, 2]", "named"),
        ("pg", "BYTEA", "duck", "[1, 2]", "named"),
        ("pg", "TIMESTAMP(0)", "duck", "TIMESTAMP '2024-03-01 10:11:12.5'", "named"),
        ("pg", "MONEY", "duck", "12345.67::DECIMAL(10,2)", "named"),
        ("pg", "OID", "text", "1234", "named"),
        ("pg", "JSON", "duck", "1234::INTEGER", "1234"),
        ("pg", "JSONB", "duck", """'{"b":2,"a":1}'""", """{"a": 1, "b": 2}"""),
        ("pg", "JSONB", "duck", "{'a': 1}", """{"a": 1}"""),
        ("pg", "JSONPATH", "duck", "'$.a'", "$.\"a\""),
        ("pg", "VARBIT", "duck", "'1011'", "1011"),
        ("pg", "NUMERIC(5,-2)", "duck", "1200::INTEGER", "1200"),
        ("pg", "NUMERIC(5,-2)", "duck", "1250::INTEGER", "named"),
        ("pg", "NUMERIC(2,5)", "duck", "0.000123::DECIMAL(10,6)", "named"),
        ("mssql", "NVARCHAR(60)", "duck", Moment, "2024-03-01 10:11:12.123456"),
        ("mssql", "DATETIMEOFFSET", "duck", Moment, "2024-03-01T10:11:12.1234560+00:00"),
        ("mssql", "BIT", "duck", "5::INTEGER", "named"),
        ("mssql", "FLOAT", "duck", "9007199254740993::BIGINT", "named"),
        ("mssql", "DATETIME2(6)", "duck", "DATE '2024-03-01'", "2024-03-01T00:00:00.0000000"),
        ("mssql", "DATETIME", "duck", "TIMESTAMP '2024-03-01 10:11:12.123'", "2024-03-01T10:11:12.1230000"),
        ("mssql", "DATETIME", "duck", "TIMESTAMP '2024-03-01 10:11:12.124'", "named"),
        ("mssql", "SMALLDATETIME", "duck", "TIMESTAMP '2024-03-01 10:11:31'", "named"),
        ("mssql", "SMALLMONEY", "duck", "1.23456::DECIMAL(10,5)", "named"),
        ("mssql", "DATETIME2(0)", "duck", "TIMESTAMP '2024-03-01 10:11:12.5'", "named"),
        ("mysql", "VARCHAR(60)", "duck", Moment, "2024-03-01 10:11:12.123456"),
        ("mysql", "VARCHAR(60)", "duck", Bytes, "named"),
        ("mysql", "DATETIME", "duck", "TIMESTAMP '2024-03-01 10:11:12.5'", "named"),
        ("mysql", "YEAR", "duck", "70::INTEGER", "named"),
        ("mysql", "DOUBLE(10,2)", "duck", "1.239::DOUBLE", "named"),
        ("mysql", "GEOMETRY", "duck", Point, "POINT(1 2)"),
        ("mysqlstd", "GEOMETRY", "duck", Point, "POINT(1 2)"),
        ("mysqlstd", "TINYINT(1)", "duck", "5::INTEGER", "5"),
        ("mysqlstd", "TIME(6)", "duck", "TIME '10:11:12.5'", "10:11:12.500000"),
        ("mysqlstd", "DATE", "duck", "TIME '10:11:12'", "named"),
        ("mysqlstd", "TIME(6)", "text", "10:11:12.5", "10:11:12.500000"),
        ("ora", "VARCHAR2(60)", "duck", Moment, "2024-03-01 10:11:12.123456"),
        ("ora", "VARCHAR2(60)", "duck", Bytes, "named"),
        ("ora", "TIMESTAMP(6) WITH TIME ZONE", "duck", "DATE '2024-03-01'", "2024-03-01T00:00:00.0000000+00:00"),
        ("ora", "BINARY_FLOAT", "duck", "1e300::DOUBLE", "named"),
        ("ora", "INTEGER", "double", "2.5", "named"),
        ("ora", "NUMBER(5,-2)", "duck", "1200::INTEGER", "1200"),
        ("ora", "NUMBER(5,-2)", "duck", "1250::INTEGER", "named"),
        ("orabulk", "VARCHAR2(3)", "duck", "'ééé'", "named"),
        ("orabulk", "NVARCHAR2(3)", "duck", "'ééé'", "ééé"),
        ("orabulk", "NVARCHAR2(3)", "duck", "'abcd'", "named"),
        ("orabulk", "RAW(2)", "duck", "'abc'::BLOB", "named"),
        ("ora", "DATE", "duck", "TIMESTAMP '2024-03-01 10:11:12.5'", "named"),
    ];

    public static TheoryData<string, string, string, string, string> TypedColumnCells()
    {
        var cells = new TheoryData<string, string, string, string, string>();
        foreach (var (server, column, source, value, _) in TypedColumns)
            foreach (var road in Roads)
                cells.Add(server, column, source, value, road);
        return cells;
    }

    public static TheoryData<string, bool, string> SqlServerMaxColumnCells()
    {
        var cells = new TheoryData<string, bool, string>();
        foreach (var (name, created, _, _, _) in SqlServerMaxColumns)
            cells.Add(name, created, "columnar");
        return cells;
    }

    public static TheoryData<string, string> ReadCells()
    {
        var cells = new TheoryData<string, string>();
        foreach (var (server, expression, _, _) in Reads) cells.Add(server, expression);
        return cells;
    }

    public static TheoryData<string, string> WriteCells()
    {
        var cells = new TheoryData<string, string>();
        foreach (var (server, name, _, _) in Writes) cells.Add(server, name);
        return cells;
    }

    [Theory]
    [MemberData(nameof(ReadCells))]
    public async Task A_Server_Reader_Reads_A_Cell_Alike_On_Both_Paths(string server, string expression)
    {
        var endpoint = Endpoint(server);
        var (_, _, expected, knownFalse) = Reads.Single(r => r.Server == server && r.Expression == expression);
        var query = server == "ora" ? $"SELECT {expression} AS \"v\" FROM dual" : $"SELECT {expression} AS v";

        var columnar = await ReadAsync(endpoint, query, row: false);
        var rows = await ReadAsync(endpoint, query, row: true);

        Judge(expected, knownFalse, columnar, rows);
    }

    private static readonly SemaphoreSlim TableLock = new(1, 1);

    [Theory]
    [MemberData(nameof(WriteCells))]
    public async Task A_Server_Writer_Gives_Back_What_It_Was_Handed(string server, string name)
    {
        await TableLock.WaitAsync();
        try
        {
            var endpoint = Endpoint(server);
            var (_, _, expected, knownFalse) = Writes.Single(w => w.Server == server && w.Case == name);
            var source = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
            ArrowTypeCases.Named(name).WriteIpc(source);
            var table = "tcc_" + name.Replace('(', '_').Replace(')', '_').Replace(',', '_').Replace('-', '_');
            string[] preExec = server == "pg" ? ["--pre-exec", $"DROP TABLE IF EXISTS {table} CASCADE"] : [];

            var written = await RunAsync(["-i", $"arrow:{source}", "-o", endpoint, "-t", table, "--strategy", "Recreate", .. preExec, "--no-stats"]);
            var actual = written.Exit == 0
                ? await ReadAsync(endpoint, server == "ora" ? $"SELECT v AS \"v\" FROM {table} WHERE v IS NOT NULL" : $"SELECT v FROM {table} WHERE v IS NOT NULL", row: false)
                : written.Named ? "named" : $"raw: exit {written.Exit}";

            Judge(expected, knownFalse, actual, actual);
            if (written.Exit != 0) return;

            // The next run finds the table this one created, and its inspection gives no incompatibility.
            var again = await RunAsync(["-i", $"arrow:{source}", "-o", endpoint, "-t", table, "--strategy", "Append", "--no-stats"]);
            Assert.Equal(0, again.Exit);
            Assert.DoesNotContain("Error: Column", again.Captured);
        }
        finally
        {
            TableLock.Release();
        }
    }

    /// <summary>A decimal finer than the column already there is refused, where each engine would round it.</summary>
    [Theory]
    [InlineData("pg")]
    [InlineData("mysql")]
    [InlineData("mssql")]
    [InlineData("ora")]
    public async Task A_Server_Column_Does_Not_Round_A_Finer_Decimal(string server)
    {
        await TableLock.WaitAsync();
        try
        {
            var endpoint = Endpoint(server);
            const string table = "type_conformance_finer";
            var narrow = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
            var fine = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
            ArrowTypeCases.Named("decimal128(10,2)").WriteIpc(narrow);
            ArrowTypeCases.Named("decimal-undeclared-fraction").WriteIpc(fine);

            Assert.Equal(0, (await RunAsync(["-i", $"arrow:{narrow}", "-o", endpoint, "-t", table, "--strategy", "Recreate", "--no-stats"])).Exit);
            var appended = await RunAsync(["-i", $"arrow:{fine}", "-o", endpoint, "-t", table, "--strategy", "Append", "--no-stats"]);

            Assert.Equal(1, appended.Exit);
            Assert.True(appended.Named);
        }
        finally
        {
            TableLock.Release();
        }
    }

    /// <summary>
    /// A decimal cell no <c>decimal</c> holds without loss is refused naming the column, where the array's own reading
    /// would round it to the 28 digits a decimal keeps and the server would store the rounded value: the table the run
    /// recreated holds no row.
    /// </summary>
    [Fact]
    public async Task A_Pg_Writer_Refuses_A_Decimal_No_Decimal_Holds_Naming_The_Column()
    {
        await TableLock.WaitAsync();
        try
        {
            var endpoint = Endpoint("pg");
            const string table = "tcc_unheld_decimal";
            var source = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
            ArrowTypeCases.Unheld.Single(c => c.Name == "30 digits in decimal(38,18)").WriteIpc(source);

            var (exit, captured) = await ConsoleSerialLock.CaptureAsync(() => Program.Main(
                ["-i", $"arrow:{source}", "-o", endpoint, "-t", table, "--strategy", "Recreate",
                    "--pre-exec", $"DROP TABLE IF EXISTS {table} CASCADE", "--no-stats"]));

            var text = System.Text.RegularExpressions.Regex.Replace(captured, @"\s+", " ");
            Assert.Equal(1, exit);
            Assert.Contains("column 'v'", text);
            Assert.Contains("holds a value that does not fit", text);
            Assert.DoesNotContain("123456789012", text);
            Assert.Equal("0", await ReadAsync(endpoint, $"SELECT count(*) AS v FROM {table}", row: false));
        }
        finally
        {
            TableLock.Release();
        }
    }

    [Theory]
    [MemberData(nameof(TypedColumnCells))]
    public async Task A_Server_Column_Takes_A_Value_Of_Another_Type_Alike_On_Both_Paths(string server, string column, string source, string value, string road)
    {
        await TableLock.WaitAsync();
        try
        {
            var engine = server switch { "mysqlstd" => "mysql", "orabulk" => "ora", _ => server };
            var endpoint = Endpoint(engine);
            var cell = System.Array.FindIndex(TypedColumns, c => c.Server == server && c.Column == column && c.Source == source && c.Value == value);
            var expected = TypedColumns[cell].Expected;
            // A table of its own per cell: a driver that caches a statement's description reads a table recreated under
            // the same name and statement with the column type of the cell before.
            var table = $"tcc_typed_{cell}_{road}";
            await RecreateAsync(engine, ComponentSelector.Select(endpoint, engine).Cleaned, table, column);

            // MySQL reads a TINYINT(1) as a boolean: what it holds is the integer. The reader refuses a money and an oid
            // naming the column, which would pass for the writer's refusal.
            var read = column switch
            {
                "TINYINT(1)" => "CAST(v AS SIGNED) AS v",
                "MONEY" or "OID" => "v::text AS v",
                "GEOMETRY" => "ST_AsText(v) AS v",
                _ => "v",
            };

            string[] mode = server switch { "mysqlstd" => ["--insert-mode", "Standard"], "orabulk" => ["--insert-mode", "Bulk"], _ => [] };
            string[] step = road == "columnar" ? ["--filter", "true"] : [];
            var written = await RunAsync([.. await SourceAsync(source, value), .. step, "-o", endpoint, "-t", table, .. mode, "--no-stats"]);

            var actual = written.Exit == 0
                ? await ReadAsync(endpoint, engine == "ora" ? $"SELECT v AS \"v\" FROM {table}" : $"SELECT {read} FROM {table}", row: false)
                : written.Named ? "named" : $"raw: exit {written.Exit}";
            Assert.Equal(expected, actual);
        }
        finally
        {
            TableLock.Release();
        }
    }

    private async Task<string[]> SourceAsync(string source, string value)
    {
        if (source == "duck") return ["-i", "duck::memory:", "-q", $"SELECT {value} AS v"];

        var csv = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".csv");
        await File.WriteAllTextAsync(csv, $"v\n\"{value}\"\n");
        string[] typed = source == "double" ? ["--column-types", "v:double"] : [];
        return ["-i", $"csv:{csv}", .. typed];
    }

    /// <summary>
    /// A column that takes no null and that the server fills when a row comes without it is no incompatibility: the writer names the
    /// columns it sends, so the row is written and the column holds the server's value.
    /// </summary>
    [Theory]
    [InlineData("pg", "timestamptz NOT NULL DEFAULT now()")]
    [InlineData("pg", "bigint GENERATED ALWAYS AS IDENTITY")]
    [InlineData("pg", "text NOT NULL GENERATED ALWAYS AS (upper(v)) STORED")]
    [InlineData("mysql", "datetime NOT NULL DEFAULT CURRENT_TIMESTAMP")]
    [InlineData("mysql", "bigint NOT NULL AUTO_INCREMENT UNIQUE")]
    [InlineData("mysql", "int GENERATED ALWAYS AS (char_length(v)) STORED NOT NULL")]
    [InlineData("mssql", "datetime2 NOT NULL DEFAULT sysdatetime()")]
    [InlineData("mssql", "bigint IDENTITY(1,1) NOT NULL")]
    [InlineData("mssql", "rowversion NOT NULL")]
    [InlineData("ora", "TIMESTAMP DEFAULT systimestamp NOT NULL")]
    [InlineData("ora", "NUMBER GENERATED ALWAYS AS IDENTITY")]
    public async Task A_Column_The_Server_Fills_Is_No_Incompatibility(string server, string filled)
    {
        await TableLock.WaitAsync();
        try
        {
            var endpoint = Endpoint(server);
            var text = server switch { "ora" => "VARCHAR2(20)", "mssql" => "nvarchar(20)", _ => "varchar(20)" };
            await RecreateAsync(server, ComponentSelector.Select(endpoint, server).Cleaned, "tcc_filled", $"{text}, filled {filled}");

            var run = await RunAsync([.. await SourceAsync("text", "x"), "-o", endpoint, "-t", "tcc_filled", "--strategy", "Append", "--no-stats"]);

            Assert.Equal(0, run.Exit);
            Assert.DoesNotContain("Error: Column", run.Captured);
            Assert.NotEqual("null", await ReadAsync(endpoint, server == "ora" ? "SELECT TO_CHAR(filled) AS \"v\" FROM tcc_filled" : "SELECT filled AS v FROM tcc_filled", row: false));
        }
        finally
        {
            TableLock.Release();
        }
    }

    // An empty table with one column of the type, through the server's own driver: the writer finds it there.
    private static async Task RecreateAsync(string server, string connection, string table, string column)
    {
        await using System.Data.Common.DbConnection sql = server switch
        {
            "pg" => new Npgsql.NpgsqlConnection(connection),
            "mysql" => new MySqlConnector.MySqlConnection(connection),
            "mssql" => new SqlConnection(connection),
            _ => new Oracle.ManagedDataAccess.Client.OracleConnection(connection),
        };
        await sql.OpenAsync();
        string[] statements = server == "ora"
            ? [$"BEGIN EXECUTE IMMEDIATE 'DROP TABLE {table}'; EXCEPTION WHEN OTHERS THEN NULL; END;", $"CREATE TABLE {table} (v {column})"]
            : [$"DROP TABLE IF EXISTS {table}", $"CREATE TABLE {table} (v {column})"];
        foreach (var statement in statements)
        {
            await using var command = sql.CreateCommand();
            command.CommandText = statement;
            await command.ExecuteNonQueryAsync();
        }
    }

    [Theory]
    [MemberData(nameof(SqlServerMaxColumnCells))]
    public async Task A_Sql_Server_Max_Column_Gives_Back_What_Either_Road_Wrote(string name, bool created, string road)
    {
        await TableLock.WaitAsync();
        try
        {
            var endpoint = Endpoint("mssql");
            var (_, _, column, expected, knownFalse) = SqlServerMaxColumns.Single(c => c.Case == name && c.Created == created);
            var connection = ComponentSelector.Select(endpoint, "mssql").Cleaned;
            var table = $"tcc_max_{name}_{(created ? "created" : "existing")}_{road}";
            await using (var sql = new SqlConnection(connection))
            {
                await sql.OpenAsync();
                await using var command = sql.CreateCommand();
                command.CommandText = created ? $"DROP TABLE IF EXISTS {table}" : $"DROP TABLE IF EXISTS {table}; CREATE TABLE {table} (v {column})";
                await command.ExecuteNonQueryAsync();
            }

            var failure = await WriteSqlServerAsync(connection, table, ArrowTypeCases.Named(name), created);
            var actual = failure ?? await ReadAsync(endpoint, $"SELECT v FROM {table} WHERE v IS NOT NULL", row: false);

            Judge(expected, knownFalse, actual, actual);
        }
        finally
        {
            TableLock.Release();
        }
    }

    // The writer as the engine drives it: initialised with the case's column, handed its values in one
    // batch, completed. A failure reads `named` when it names the column, and `raw` with its type otherwise.
    private static async Task<string?> WriteSqlServerAsync(string connection, string table, ArrowTypeCase @case, bool created)
    {
        var options = new SqlServerWriterOptions { Table = table, Strategy = created ? SqlServerWriteStrategy.Recreate : SqlServerWriteStrategy.Append };
        await using var writer = new SqlServerDataWriter(connection, options, NullLogger<SqlServerDataWriter>.Instance, SqlServerTypeConverter.Instance);
        var field = @case.Field;
        var array = @case.Build();
        try
        {
            await writer.InitializeAsync([new PipeColumnInfo(field.Name, ArrowTypeMap.GetClrTypeFromField(field), field.IsNullable)]);
            await writer.WriteRecordBatchAsync(new RecordBatch(new Schema([field], null), [array], array.Length));
            await writer.CompleteAsync();
            return null;
        }
        catch (Exception ex)
        {
            return ex is ColumnValueRefusedException || ex.Message.Contains("'v'") ? "named" : $"raw: {ex.GetType().Name}";
        }
    }

    private static string Endpoint(string server)
    {
        var endpoint = Environment.GetEnvironmentVariable("DTPIPE_CONFORMANCE_" + server.ToUpperInvariant());
        if (string.IsNullOrEmpty(endpoint)) Assert.Skip("Played by validate_type_conformance.sh.");
        return endpoint;
    }

    private async Task<string> ReadAsync(string endpoint, string query, bool row)
    {
        var target = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".jsonl");
        string[] path = row ? ["--compute", "zz:1"] : [];
        var run = await RunAsync(["-i", endpoint, "-q", query, .. path, "-o", $"jsonl:{target}", "--no-stats"]);
        if (run.Exit != 0) return run.Named ? "named" : $"raw: exit {run.Exit}";

        using var line = JsonDocument.Parse(File.ReadLines(target).First());
        var value = line.RootElement.GetProperty("v");
        return value.ValueKind == JsonValueKind.String ? value.GetString()! : value.GetRawText();
    }

    private static async Task<(int Exit, bool Named, string Captured)> RunAsync(string[] args)
    {
        var (exit, captured) = await ConsoleSerialLock.CaptureAsync(() => Program.Main(args));
        // The report of the target's schema names a column of another type too, before the run writes a row.
        var fault = captured.IndexOf("Error: ->", StringComparison.Ordinal);
        return (exit, fault >= 0 && captured.IndexOf("'v'", fault, StringComparison.Ordinal) >= 0, captured);
    }

    private static void Judge(string expected, string? knownFalse, string columnar, string rows)
    {
        if (knownFalse is { } lot)
        {
            Assert.False(columnar == expected && rows == expected, $"This cell now reads '{rows}': the correction of {lot} is in, drop its mark.");
            return;
        }

        Assert.Equal(expected, columnar);
        Assert.Equal(expected, rows);
    }
}
