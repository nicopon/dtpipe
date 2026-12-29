using System.Text;
using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Types;
using AwesomeAssertions;
using DtPipe.Adapters.DuckDB;
using DtPipe.Adapters.Shared.Infrastructure.DuckDb;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Tests.Unit.Conformance;
using DuckDB.NET.Data;
using DuckDB.NET.Native;
using Microsoft.Extensions.Logging;
using Xunit;
using Appenders = DuckDB.NET.Native.NativeMethods.Appender;
using DuckTypes = DuckDB.NET.Native.NativeMethods.LogicalType;

namespace DtPipe.Tests.Unit.Adapters.DuckDB;

/// <summary>
/// How a source's column reaches a column of a DuckDB table: its cells go as they are into the type DuckDB
/// reads them as, are rebuilt in another, and a cell the column does not hold is refused naming the column,
/// with none of the batch written. The columns here are laid out by hand, so that they hold what no builder
/// would: counts outside their type's range, and anything at all under a null.
/// </summary>
public sealed class DuckDbWriterColumnTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-duck-column-").FullName;
    private readonly string _connectionString;
    private readonly RoadLog _log = new();

    public DuckDbWriterColumnTests() => _connectionString = $"Data Source={Path.Combine(_dir, "target.duckdb")}";

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    #region Roads

    /// <summary>Every Arrow type the writer takes among those a reader hands over, read off the conformance catalogue.</summary>
    public static TheoryData<string> TypesTaken()
    {
        var gate = new DuckDbDataWriter("Data Source=:memory:", new DuckDbWriterOptions(), new RoadLog(), DuckDbTypeConverter.Instance);
        return [.. ArrowTypeCases.All.Where(c => ReferenceEquals(CanonicalForm.Of(c.Field), c.Field) && gate.RefuseColumns(new Schema([c.Field], null)).Count == 0).Select(c => c.Name)];
    }

    /// <summary>A type that leaves this road is still written right, one value at a time: only its speed says so.</summary>
    [Theory]
    [MemberData(nameof(TypesTaken))]
    public async Task The_Table_The_Writer_Creates_Takes_The_Cells_Without_Rebuilding_Them(string type)
    {
        var column = ArrowTypeCases.Named(type);

        await WriteAsync(DuckDbWriteStrategy.Recreate, column.Field, column.Build());

        _log.Roads.Should().ContainSingle().Which.Should().NotEndWith("Rebuilt");
    }

    /// <summary>DuckDB casts a rebuilt column of any other type to the table's, and rounds without saying so.</summary>
    [Theory]
    [InlineData("BOOLEAN")]
    [InlineData("TINYINT")]
    [InlineData("SMALLINT")]
    [InlineData("INTEGER")]
    [InlineData("BIGINT")]
    [InlineData("HUGEINT")]
    [InlineData("UTINYINT")]
    [InlineData("USMALLINT")]
    [InlineData("UINTEGER")]
    [InlineData("UBIGINT")]
    [InlineData("UHUGEINT")]
    [InlineData("FLOAT")]
    [InlineData("DOUBLE")]
    [InlineData("DECIMAL(4,1)")]
    [InlineData("DECIMAL(9,2)")]
    [InlineData("DECIMAL(18,3)")]
    [InlineData("DECIMAL(38,18)")]
    [InlineData("VARCHAR")]
    [InlineData("BLOB")]
    [InlineData("UUID")]
    [InlineData("DATE")]
    [InlineData("TIME")]
    [InlineData("TIMESTAMP")]
    [InlineData("TIMESTAMPTZ")]
    [InlineData("TIMESTAMP_NS", "TIMESTAMP")]
    [InlineData("INTEGER[]")]
    [InlineData("HUGEINT[]")]
    [InlineData("DECIMAL(10,2)[]")]
    [InlineData("UUID[]")]
    [InlineData("TIMESTAMPTZ[]")]
    [InlineData("ENUM('a', 'b')", "VARCHAR")]
    [InlineData("DOUBLE[3]", "DOUBLE[]")]
    public void A_Cell_Is_Rebuilt_In_The_Type_Of_Its_Column(string column, string? reads = null)
    {
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var type = TypeOf(connection, column);
        using var expected = TypeOf(connection, reads ?? column);

        using var rebuilt = new DuckDbArrowColumn(connection.NativeConnection, DuckDbCellForm.Of(type, "v")!.Field);

        Spell(rebuilt.LogicalType).Should().Be(Spell(expected));
    }

    [Theory]
    [InlineData("INTERVAL")]
    [InlineData("TIMETZ")]
    [InlineData("STRUCT(a INTEGER)")]
    [InlineData("INTEGER[][]")]
    [InlineData("BLOB[]")]
    public void A_Type_With_No_Form_Rebuilds_No_Cell(string column)
    {
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var type = TypeOf(connection, column);

        DuckDbCellForm.Of(type, "v").Should().BeNull();
    }

    #endregion

    #region Batches

    /// <summary>
    /// Every row of every batch lands once and whole, whatever the batches' lengths and offsets and whichever
    /// the road of their columns: 10,000 rows in a batch of several of DuckDB's vectors, one of none, one cut
    /// out of a longer one past a bitmap's first byte, and one of a single row.
    /// </summary>
    [Theory]
    [InlineData(DuckDbWriteStrategy.Append, "id INTEGER, name VARCHAR, even BOOLEAN, tags INTEGER[], moment TIMESTAMP")]
    [InlineData(DuckDbWriteStrategy.Append, "moment TIMESTAMPTZ, tags BIGINT[], even VARCHAR, id BIGINT, name VARCHAR")]
    [InlineData(DuckDbWriteStrategy.Upsert, "id INTEGER PRIMARY KEY, name VARCHAR, even BOOLEAN, tags INTEGER[], moment TIMESTAMP")]
    [InlineData(DuckDbWriteStrategy.Upsert, "moment TIMESTAMPTZ, tags BIGINT[], even VARCHAR, id BIGINT PRIMARY KEY, name VARCHAR")]
    public async Task Batches_Of_Any_Length_And_Offset_Are_Written_Whole(DuckDbWriteStrategy strategy, string columns)
    {
        Execute($"CREATE TABLE t ({columns})");
        using var longer = Rows(first: 4_990, count: 4_020);
        var cut = longer.SliceShared(11, 4_009);

        await using (var writer = Writer(strategy))
        {
            await writer.InitializeAsync(ArrowSchemaFactory.ToPipeColumns(longer.Schema));
            await writer.WriteRecordBatchAsync(Rows(first: 0, count: 5_001));
            await writer.WriteRecordBatchAsync(Rows(first: 0, count: 0));
            await writer.WriteRecordBatchAsync(cut);
            await writer.WriteRecordBatchAsync(Rows(first: 9_010, count: 990));
            await writer.CompleteAsync();
        }

        Query("SELECT count(*), count(DISTINCT id), min(id), max(id) FROM t").Should().Equal("10000|10000|0|9999");
        Query("""
            SELECT count(*) FROM t WHERE
                name IS DISTINCT FROM CASE WHEN id % 7 = 0 THEN NULL ELSE 'né' || id END
             OR even::BOOLEAN IS DISTINCT FROM CASE WHEN id % 5 = 0 THEN NULL ELSE id % 2 = 0 END
             OR tags IS DISTINCT FROM CASE WHEN id % 11 = 0 THEN NULL WHEN id % 3 = 0 THEN [] ELSE [id, NULL] END
             OR epoch_ms(moment) IS DISTINCT FROM CASE WHEN id % 13 = 0 THEN NULL ELSE 1700000000000 + id END
            """).Should().Equal("0");
    }

    private static RecordBatch Rows(int first, int count)
    {
        var ids = new Int32Array.Builder();
        var names = new StringArray.Builder();
        var evens = new BooleanArray.Builder();
        var tags = new ListArray.Builder(Int32Type.Default);
        var elements = (Int32Array.Builder)tags.ValueBuilder;
        var moments = new Int64Array.Builder();
        for (var id = first; id < first + count; id++)
        {
            ids.Append(id);
            if (id % 7 == 0) names.AppendNull(); else names.Append("né" + id);
            if (id % 5 == 0) evens.AppendNull(); else evens.Append(id % 2 == 0);
            if (id % 11 == 0) tags.AppendNull();
            else
            {
                tags.Append();
                if (id % 3 != 0) elements.Append(id).AppendNull();
            }
            if (id % 13 == 0) moments.AppendNull(); else moments.Append(1_700_000_000_000 + id);
        }

        var milliseconds = new TimestampType(TimeUnit.Millisecond, (string?)null);
        var counts = moments.Build().Data;
        var schema = new Schema(
            [new("id", Int32Type.Default, true), new("name", StringType.Default, true), new("even", BooleanType.Default, true),
                new("tags", new ListType(Int32Type.Default), true), new("moment", milliseconds, true)], null);
        return new RecordBatch(schema,
            [ids.Build(), names.Build(), evens.Build(), tags.Build(), new TimestampArray(new ArrayData(milliseconds, count, counts.NullCount, 0, counts.Buffers))], count);
    }

    [Theory]
    [InlineData(DuckDbWriteStrategy.Append)]
    [InlineData(DuckDbWriteStrategy.Truncate)]
    [InlineData(DuckDbWriteStrategy.DeleteThenInsert)]
    public async Task A_Column_The_Source_Lacks_Takes_Its_Default_Or_Null_Whatever_Its_Type(DuckDbWriteStrategy strategy)
    {
        Execute("""
            CREATE SEQUENCE s START 40;
            CREATE TABLE t (a STRUCT(x INTEGER), b MAP(VARCHAR, INTEGER), c UNION(i INTEGER, s VARCHAR), d INTERVAL,
                            e ENUM('a'), f BLOB[], g BIT, v INTEGER, h INTEGER NOT NULL DEFAULT 5, n INTEGER DEFAULT nextval('s'))
            """);

        await WriteAsync(strategy, new Field("v", Int32Type.Default, true), Stored(Int32Type.Default, [7, 8]));

        Query("SELECT v, h, n, a IS NULL AND b IS NULL AND c IS NULL AND d IS NULL AND e IS NULL AND f IS NULL AND g IS NULL FROM t ORDER BY v")
            .Should().Equal("7|5|40|true", "8|5|41|true");
    }

    [Fact]
    public async Task A_Table_With_A_Generated_Column_Is_Refused_Before_A_Row_Is_Read()
    {
        Execute("CREATE TABLE t (v INTEGER, twice INTEGER AS (v * 2))");

        await using var writer = Writer(DuckDbWriteStrategy.Append);
        var init = async () => await writer.InitializeAsync(ArrowSchemaFactory.ToPipeColumns(new Schema([new("v", Int32Type.Default, true)], null)));

        (await init.Should().ThrowAsync<InvalidOperationException>()).WithMessage("*'t'*generated column*");
    }

    #endregion

    #region Values

    private static readonly TimestampType Seconds = new(TimeUnit.Second, (string?)null);
    private static readonly TimestampType Milliseconds = new(TimeUnit.Millisecond, (string?)null);
    private static readonly TimestampType Microseconds = new(TimeUnit.Microsecond, (string?)null);

    // What DuckDB would store as it is given, to read as another value or to fail a later query.
    private static readonly Dictionary<string, (string Column, IArrowType Type, Func<bool, IArrowArray> Cells)> Unheld = new()
    {
        ["the day below DuckDB's least"] = ("DATE", Date32Type.Default, nulls => Stored(Date32Type.Default, [int.MinValue], nulls)),
        ["a microsecond before DuckDB's first day"] = ("TIMESTAMP", Microseconds, nulls => Stored(Microseconds, [-9_223_372_022_400_000_001], nulls)),
        ["a time of day of 24 hours"] = ("TIME", new Time64Type(TimeUnit.Microsecond), nulls => Stored(new Time64Type(TimeUnit.Microsecond), [86_400_000_000], nulls)),
        ["a time of day under zero"] = ("TIME", new Time32Type(TimeUnit.Millisecond), nulls => Stored(new Time32Type(TimeUnit.Millisecond), [-1], nulls)),
        ["a decimal of more digits than its type"] = ("DECIMAL(5,2)", new Decimal128Type(5, 2), nulls => Stored(new Decimal128Type(5, 2), [(Int128)100_000], nulls)),
        ["a narrow decimal of more digits than its type"] = ("DECIMAL(9,2)", new Decimal32Type(9, 2), nulls => Stored(new Decimal32Type(9, 2), [-1_000_000_000], nulls)),
        ["a text that is not UTF-8"] = ("VARCHAR", StringType.Default, nulls => Text([0x61, 0xff], nulls)),
        ["a day of a list"] = ("DATE[]", new ListType(Date32Type.Default), nulls => ListOf(Stored(Date32Type.Default, [0, int.MinValue]), nulls)),
        ["a day of a list in an ARRAY"] = ("DATE[2]", new ListType(Date32Type.Default), nulls => ListOf(Stored(Date32Type.Default, [0, int.MinValue]), nulls)),
        ["a list longer than the ARRAY"] = ("INTEGER[2]", new ListType(Int32Type.Default), nulls => ListOf(Stored(Int32Type.Default, [1, 2, 3]), nulls)),
    };

    public static TheoryData<string> UnheldValues() => [.. Unheld.Keys];

    [Theory]
    [MemberData(nameof(UnheldValues))]
    public async Task A_Value_DuckDb_Does_Not_Hold_Is_Refused_Naming_The_Column(string value)
    {
        var (column, type, cells) = Unheld[value];
        Execute($"CREATE TABLE t (v {column})");

        var write = () => WriteAsync(DuckDbWriteStrategy.Append, new Field("v", type, true), cells(false));

        (await write.Should().ThrowAsync<Exception>()).Which.Message.Should().Contain("olumn 'v'");
        Query("SELECT count(*) FROM t").Should().Equal("0");
    }

    /// <summary>A null cell holds nothing, whatever the source left under it.</summary>
    [Theory]
    [MemberData(nameof(UnheldValues))]
    public async Task What_Lies_Under_A_Null_Is_No_Value(string value)
    {
        var (column, type, cells) = Unheld[value];
        Execute($"CREATE TABLE t (v {column})");

        await WriteAsync(DuckDbWriteStrategy.Append, new Field("v", type, true), cells(true));

        Query("SELECT v FROM t").Should().Equal("NULL");
    }

    /// <summary>DuckDB reads the greatest count of a type, and its opposite, as its infinities: between two columns of one type, the count is kept.</summary>
    [Theory]
    [InlineData("DATE", "DATE")]
    [InlineData("TIMESTAMP", "TIMESTAMP")]
    [InlineData("TIMESTAMP", "TIMESTAMPTZ")]
    public async Task The_Infinities_Are_Kept_From_A_Column_To_One_Of_Its_Type(string stored, string type)
    {
        Execute($"CREATE TABLE t (v {type})");
        (IArrowType Type, IArrowArray Cells) source = stored switch
        {
            "DATE" => (Date32Type.Default, Stored(Date32Type.Default, [int.MaxValue, -int.MaxValue])),
            _ when type == "TIMESTAMPTZ" => (new TimestampType(TimeUnit.Microsecond, "UTC"), Infinities(new TimestampType(TimeUnit.Microsecond, "UTC"))),
            _ => (Microseconds, Infinities(Microseconds))
        };

        await WriteAsync(DuckDbWriteStrategy.Append, new Field("v", source.Type, true), source.Cells);

        Query("SELECT v::VARCHAR FROM t").Should().Equal("infinity", "-infinity");

        static IArrowArray Infinities(TimestampType type) => Stored(type, [long.MaxValue, -long.MaxValue]);
    }

    /// <summary>
    /// A column that counts seconds, milliseconds or nanoseconds takes the microseconds a timestamp travels at when it
    /// keeps them all, and refuses the others naming the column.
    /// </summary>
    [Theory]
    [InlineData("TIMESTAMP_S", 1_700_000_000_000_000, "2023-11-14 22:13:20")]
    [InlineData("TIMESTAMP_S", 1_700_000_000_120_000, null)]
    [InlineData("TIMESTAMP_MS", 1_700_000_000_120_000, "2023-11-14 22:13:20.12")]
    [InlineData("TIMESTAMP_MS", 1_700_000_000_123_456, null)]
    [InlineData("TIMESTAMP_NS", 1_700_000_000_123_456, "2023-11-14 22:13:20.123456")]
    [InlineData("TIMESTAMP_NS", 253_402_300_799_000_000, null)]
    public async Task A_Column_Of_Another_Unit_Takes_The_Moments_It_Keeps(string type, long count, string? expected)
    {
        Execute($"CREATE TABLE t (v {type})");

        var write = () => WriteAsync(DuckDbWriteStrategy.Append, new Field("v", Microseconds, true), Stored(Microseconds, [count]));

        if (expected is null) await write.Should().ThrowAsync<InvalidOperationException>();
        else await write();
        Query("SELECT v::VARCHAR FROM t").Should().Equal(expected is null ? [] : [expected]);
    }

    /// <summary>A step may announce a column as another type than the array it passes on, whose buffers DuckDB would read by it.</summary>
    [Theory]
    [InlineData(TimeUnit.Second, 1_700_000_000)]
    [InlineData(TimeUnit.Millisecond, 1_700_000_000_000)]
    [InlineData(TimeUnit.Nanosecond, 1_700_000_000_000_000_000)]
    public async Task A_Cell_Is_What_Its_Array_Says_And_Not_What_The_Schema_Announces(TimeUnit unit, long count)
    {
        var sent = new TimestampType(unit, (string?)null);

        await WriteAsync(DuckDbWriteStrategy.Recreate, new Field("v", Microseconds, true), Stored(sent, [count]));

        Query("SELECT v::VARCHAR FROM t").Should().Equal("2023-11-14 22:13:20");
    }

    [Fact]
    public async Task A_Text_Announced_As_A_Number_Is_Read_As_The_Text_It_Is()
    {
        var announced = new Field("v", Int32Type.Default, true);

        await WriteAsync(DuckDbWriteStrategy.Recreate, announced, Text("42"u8.ToArray()));
        await WriteAsync(DuckDbWriteStrategy.Append, announced, new NullArray(1));
        var write = () => WriteAsync(DuckDbWriteStrategy.Append, announced, Text("forty"u8.ToArray()));

        await write.Should().ThrowAsync<InvalidOperationException>().WithMessage("Record 1: Column 'v' is INTEGER*");
        Query("SELECT v FROM t ORDER BY v").Should().Equal("42", "NULL");
    }

    /// <summary>A record would be written of nulls alone.</summary>
    [Fact]
    public async Task A_Table_With_None_Of_The_Source_Columns_Is_Refused()
    {
        await WriteAsync(DuckDbWriteStrategy.Recreate, new Field("other", Int32Type.Default, true), new NullArray(1));
        var write = () => WriteAsync(DuckDbWriteStrategy.Append, new Field("v", Int32Type.Default, true), new NullArray(1));

        await write.Should().ThrowAsync<InvalidOperationException>().WithMessage("*none of the source's columns (v)*");
        Query("SELECT count(*) FROM t").Should().Equal("1");
    }

    /// <summary>The road changes with the array, the schema staying the same.</summary>
    [Fact]
    public async Task Batches_Of_One_Schema_Are_Each_Read_By_Their_Own_Array()
    {
        var schema = new Schema([new("v", Microseconds, true)], null);
        await using (var writer = Writer(DuckDbWriteStrategy.Recreate))
        {
            await writer.InitializeAsync(ArrowSchemaFactory.ToPipeColumns(schema));
            foreach (var (type, count) in new (TimestampType, long)[] { (Seconds, 1), (Microseconds, 2_000_000), (Seconds, 3), (new(TimeUnit.Second, (string?)null), 4), (Milliseconds, 5_000) })
                await writer.WriteRecordBatchAsync(new RecordBatch(schema, [Stored(type, [count])], 1));
            await writer.CompleteAsync();
        }

        Query("SELECT epoch(v)::INTEGER FROM t ORDER BY v").Should().Equal("1", "2", "3", "4", "5");
    }

    /// <summary>A decimal of any width its type declares goes through no .NET decimal, which holds 28 digits.</summary>
    [Fact]
    public async Task A_Decimal_Of_38_Digits_Is_Written()
    {
        var digits = new string('9', 38);

        await WriteAsync(DuckDbWriteStrategy.Recreate, new Field("v", new Decimal128Type(38, 0), true), Stored(new Decimal128Type(38, 0), [Int128.Parse(digits), -Int128.Parse(digits)]));

        Query("SELECT v::VARCHAR FROM t").Should().Equal(digits, "-" + digits);
    }

    [Fact]
    public async Task A_Text_Is_Written_Past_A_Nul_Character()
    {
        await WriteAsync(DuckDbWriteStrategy.Recreate, new Field("v", StringType.Default, true), Text("a\0é"u8.ToArray()));

        Query("SELECT length(v), v = 'a' || chr(0) || 'é' FROM t").Should().Equal("3|true");
    }

    [Theory]
    [InlineData("DOUBLE[2]", "[1.0, 2.0]")]
    [InlineData("DOUBLE[]", "[1.0, 2.0]")]
    [InlineData("VARCHAR[2]", "[a, b]")]
    public async Task A_List_Fills_A_List_Or_An_Array_Of_Its_Length(string column, string expected)
    {
        Execute($"CREATE TABLE t (v {column})");
        IArrowType element = column.StartsWith("DOUBLE") ? DoubleType.Default : StringType.Default;
        var elements = element is DoubleType ? Stored(element, [1d, 2d]) : new StringArray.Builder().Append("a").Append("b").Build();

        await WriteAsync(DuckDbWriteStrategy.Append, new Field("v", new ListType(element), true), ListOf(elements));

        Query("SELECT v::VARCHAR FROM t").Should().Equal(expected);
    }

    /// <summary>The refusal names the column and quotes nothing: a text can hold anything the source holds.</summary>
    [Fact]
    public async Task A_Text_That_Is_No_Member_Of_An_Enum_Is_Refused_Without_Being_Quoted()
    {
        Execute("CREATE TABLE t (v ENUM('a', 'b'))");

        var write = () => WriteAsync(DuckDbWriteStrategy.Append, new Field("v", StringType.Default, true),
            new StringArray.Builder().Append("a").Append("secret").Build());

        (await write.Should().ThrowAsync<InvalidOperationException>()).Which.ToString().Should().Contain("Column 'v'").And.NotContain("secret");
    }

    /// <summary>A reading that fails names the column too, where .NET's own message quotes the count.</summary>
    [Fact]
    public async Task A_Date_Dotnet_Has_None_For_Is_Refused_By_A_Text_Column_Naming_It()
    {
        Execute("CREATE TABLE t (v VARCHAR)");

        var write = () => WriteAsync(DuckDbWriteStrategy.Append, new Field("v", Date32Type.Default, true), Stored(Date32Type.Default, [2_932_897]));

        (await write.Should().ThrowAsync<ArrowValueException>()).Which.ToString().Should().Contain("column 'v'").And.NotContain("2932897").And.NotContain("3652059");
    }

    #endregion

    // A column as the bytes it stores, under no builder's judgement. Asked for nulls, every cell is one and keeps its bytes.
    private static IArrowArray Stored<T>(IArrowType type, T[] cells, bool nulls = false) where T : struct
        => ArrowArrayFactory.BuildArray(new ArrayData(type, cells.Length, nulls ? cells.Length : 0, 0,
            [Validity(cells.Length, nulls), new ArrowBuffer.Builder<T>().AppendRange(cells).Build()]));

    private static IArrowArray Text(byte[] bytes, bool nulls = false)
        => new StringArray(1, new ArrowBuffer.Builder<int>().Append(0).Append(bytes.Length).Build(),
            new ArrowBuffer.Builder<byte>().Append(bytes).Build(), Validity(1, nulls), nulls ? 1 : 0);

    // One list of all the elements.
    private static IArrowArray ListOf(IArrowArray elements, bool nulls = false)
        => new ListArray(new ListType(elements.Data.DataType), 1, new ArrowBuffer.Builder<int>().Append(0).Append(elements.Length).Build(),
            elements, Validity(1, nulls), nulls ? 1 : 0);

    private static ArrowBuffer Validity(int length, bool nulls)
        => nulls ? new ArrowBuffer.BitmapBuilder().AppendRange(false, length).Build() : ArrowBuffer.Empty;

    private DuckDbDataWriter Writer(DuckDbWriteStrategy strategy) =>
        new(_connectionString, new DuckDbWriterOptions { Table = "t", Strategy = strategy }, _log, DuckDbTypeConverter.Instance);

    private async Task WriteAsync(DuckDbWriteStrategy strategy, Field field, IArrowArray cells)
    {
        var schema = new Schema([field], null);
        await using var writer = Writer(strategy);
        await writer.InitializeAsync(ArrowSchemaFactory.ToPipeColumns(schema));
        await writer.WriteRecordBatchAsync(new RecordBatch(schema, [cells], cells.Length));
        await writer.CompleteAsync();
    }

    private void Execute(string sql)
    {
        using var connection = new DuckDBConnection(_connectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private List<string> Query(string sql)
    {
        using var connection = new DuckDBConnection(_connectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        var rows = new List<string>();
        while (reader.Read())
            rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? "NULL" : reader.GetValue(i) switch
            {
                bool b => b ? "true" : "false",
                var value => value.ToString()
            })));
        return rows;
    }

    private static DuckDBLogicalType TypeOf(DuckDBConnection connection, string column)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $"CREATE OR REPLACE TABLE shape (v {column})";
        command.ExecuteNonQuery();
        Appenders.DuckDBAppenderCreateExt(connection.NativeConnection, null!, null!, "shape", out var appender).Should().Be(DuckDBState.Success);
        using (appender) return Appenders.DuckDBAppenderColumnType(appender, 0);
    }

    private static string Spell(DuckDBLogicalType type)
    {
        var id = DuckTypes.DuckDBGetTypeId(type);
        if (id == DuckDBType.Decimal) return $"DECIMAL({DuckTypes.DuckDBDecimalWidth(type)},{DuckTypes.DuckDBDecimalScale(type)})";
        if (id is not (DuckDBType.List or DuckDBType.Array)) return id.ToString();
        using var element = DuckDbCellForm.ElementOf(type);
        return Spell(element) + (id == DuckDBType.Array ? $"[{DuckTypes.DuckDBArrayVectorGetSize(type)}]" : "[]");
    }

    private sealed class RoadLog : ILogger<DuckDbDataWriter>
    {
        public List<string> Roads { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var message = formatter(state, exception);
            if (message.StartsWith("DuckDB column ")) Roads.Add(message);
        }
    }
}
