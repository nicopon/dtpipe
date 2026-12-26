using System.Text.RegularExpressions;
using DuckDB.NET.Data;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters;

/// <summary>
/// The duck writer appending to an existing table refuses a value its column cannot hold, a decimal
/// with more digits or an integer or floating-point number out of range, one the column would round or
/// cut, and a value the writer does not bring to its column's type: exit 1, the column named, and none of
/// the rows it still buffers written. A source wider than the target column is written while its values
/// fit, a value the column holds after a conversion (midnight into a date, a text into a BLOB) is written
/// too, and so is a double into a DECIMAL or an integer column, as much of it as the column keeps.
/// </summary>
[Collection("console-serial")]
public sealed class DuckDbWriterValueOverflowTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-duck-overflow-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Fact]
    public async Task A_Decimal_With_More_Digits_Than_The_Target_Column_Is_Refused_Naming_The_Column()
    {
        var target = CreateTarget("amount", "DECIMAL(5,2)", "5.5");

        var (code, output) = await AppendAsync(target,
            "select * from (values (2, 1.5::decimal(10,2)), (3, 123456.78::decimal(10,2))) v(id, amount)");

        // Neither row of the failed run is written: not the one that fits, nor the one that does not.
        Assert.Equal(["1 | 5.50"], ReadBack(target, "amount"));
        Assert.Equal(1, code);
        Assert.Contains("Column 'amount'", output);
    }

    [Fact]
    public async Task A_Wider_Decimal_Whose_Values_Fit_The_Target_Column_Is_Written()
    {
        var target = CreateTarget("amount", "DECIMAL(5,2)", "5.5");

        var (code, _) = await AppendAsync(target, "select 2 as id, 999.99::decimal(10,2) as amount");

        Assert.Equal(0, code);
        Assert.Equal(["1 | 5.50", "2 | 999.99"], ReadBack(target, "amount"));
    }

    [Theory]
    [InlineData("BIGINT", "INTEGER", "5", "3000000000")]
    [InlineData("INTEGER", "SMALLINT", "5", "40000")]
    [InlineData("INTEGER", "UTINYINT", "5", "-1")]
    [InlineData("DOUBLE", "INTEGER", "5", "3e9")]
    public async Task A_Number_Out_Of_Range_For_The_Target_Column_Is_Refused_Naming_The_Column(
        string sourceType, string targetType, string fits, string overflows)
    {
        var target = CreateTarget("n", targetType, "10");

        var (code, output) = await AppendAsync(target,
            $"select * from (values (2, {fits}::{sourceType}), (3, {overflows}::{sourceType})) v(id, n)");

        // Neither row of the failed run is written: not the one that fits, nor the one that does not.
        Assert.Equal(["1 | 10"], ReadBack(target, "n"));
        Assert.Equal(1, code);
        Assert.Contains($"Column 'n' is {targetType} and cannot hold a value of the source.", output);
    }

    [Fact]
    public async Task A_Double_Past_The_Range_Of_A_Float_Column_Is_Refused_Naming_The_Column()
    {
        var target = CreateTarget("n", "FLOAT", "NULL");

        var (code, output) = await AppendAsync(target, "select 2 as id, 1e300::DOUBLE as n");

        Assert.Equal(1, code);
        Assert.Contains("Column 'n' is FLOAT and cannot hold a value of the source.", output);
        Assert.Equal(["1 | NULL"], ReadBack(target, "n"));
    }

    [Theory]
    [InlineData("DECIMAL(10,1)", "2.5", "INTEGER")]
    [InlineData("DECIMAL(10,1)", "-0.4", "UBIGINT")]
    [InlineData("DECIMAL(10,2)", "999.99", "SMALLINT")]
    [InlineData("VARCHAR", "2.5", "DECIMAL(5,0)")]
    [InlineData("BIGINT", "9007199254740993", "DOUBLE")]
    [InlineData("INTEGER", "5", "BOOLEAN")]
    [InlineData("TIMESTAMP", "2024-01-02 22:30:00", "DATE")]
    [InlineData("DECIMAL(10,1)[]", "[1.0, 2.5]", "INTEGER[]")]
    [InlineData("DOUBLE", "2.999", "DECIMAL(5,2)")]
    [InlineData("DOUBLE", "1.23456", "DECIMAL(18,3)")]
    [InlineData("DOUBLE", "2.5", "INTEGER")]
    [InlineData("VARCHAR", "12.345", "DECIMAL(10,2)")]
    [InlineData("VARCHAR", "0.12345678901234567890", "DOUBLE")]
    [InlineData("VARCHAR", "2024-01-02 03:04:05.1234567", "TIMESTAMP")]
    [InlineData("VARCHAR", "2024-01-02 03:04:05", "DATE")]
    public async Task A_Value_The_Column_Would_Round_Or_Cut_Is_Refused_With_The_Way_Out(string sourceType, string value, string targetType)
    {
        var target = CreateTarget("n", targetType, "NULL");

        var (code, output) = await AppendAsync(target,
            $"select * from (values (2, NULL::{sourceType}), (3, '{value}'::{sourceType})) v(id, n)");

        Assert.Equal(1, code);
        var message = Regex.Replace(output, @"\s+", " ");
        Assert.Contains($"Column 'n' is {targetType} and would keep only a part of a value of the source: round or cast it in the query, CAST(n AS {targetType}).", message);
        Assert.Equal(["1 | NULL"], ReadBack(target, "n"));
    }

    [Theory]
    [InlineData("DOUBLE", "2.0", "INTEGER", "2")]
    [InlineData("DECIMAL(10,4)", "1.2300", "DECIMAL(5,2)", "1.23")]
    [InlineData("DOUBLE", "1234567890.123456", "DECIMAL(38,18)", "1234567890.123456000000000000")]
    [InlineData("DOUBLE", "0.30000000000000004", "DECIMAL(18,2)", "0.30")]
    [InlineData("DOUBLE", "434.99999999999994", "DECIMAL(10,2)", "435.00")]
    [InlineData("DOUBLE", "1998.9999999999998", "INTEGER", "1999")]
    [InlineData("DOUBLE[]", "[1.0, 2.0]", "INTEGER[]", "[1, 2]")]
    [InlineData("BIGINT", "9007199254740992", "DOUBLE", "9007199254740992.0")]
    [InlineData("DOUBLE", "0.1", "FLOAT", "0.1")]
    [InlineData("DOUBLE", "-Infinity", "FLOAT", "-inf")]
    [InlineData("DECIMAL(10,2)", "4.29", "DOUBLE", "4.29")]
    [InlineData("INTEGER", "1", "BOOLEAN", "true")]
    [InlineData("BOOLEAN", "true", "INTEGER", "1")]
    [InlineData("VARCHAR", "4.290", "DECIMAL(10,2)", "4.29")]
    [InlineData("VARCHAR", "0.30000000000000004", "DOUBLE", "0.30000000000000004")]
    [InlineData("VARCHAR", "2024-01-02", "DATE", "2024-01-02")]
    [InlineData("TIMESTAMP", "2024-01-02 00:00:00", "VARCHAR", "2024-01-02 00:00:00")]
    [InlineData("DATE", "2024-01-02", "TIMESTAMP", "2024-01-02 00:00:00")]
    [InlineData("HUGEINT", "1200", "BIGINT", "1200")]
    [InlineData("INTEGER", "5", "HUGEINT", "5")]
    [InlineData("VARCHAR", "10:11:12.123456", "TIME", "10:11:12.123456")]
    [InlineData("VARCHAR", "170141183460469231731687303715884105727", "HUGEINT", "170141183460469231731687303715884105727")]
    public async Task A_Value_The_Column_Keeps_Is_Written(string sourceType, string value, string targetType, string expected)
    {
        var target = CreateTarget("n", targetType, "NULL");

        var (code, _) = await AppendAsync(target, $"select 2 as id, '{value}'::{sourceType} as n");

        Assert.Equal(0, code);
        Assert.Equal(["1 | NULL", $"2 | {expected}"], ReadBack(target, "n"));
    }

    [Fact]
    public async Task A_Wider_Integer_Whose_Values_Fit_The_Target_Column_Is_Written()
    {
        var target = CreateTarget("n", "INTEGER", "10");

        var (code, _) = await AppendAsync(target, "select 2 as id, 5::BIGINT as n");

        Assert.Equal(0, code);
        Assert.Equal(["1 | 10", "2 | 5"], ReadBack(target, "n"));
    }

    [Fact]
    public async Task A_Midnight_Is_Written_To_A_Date_Column()
    {
        var target = CreateTarget("n", "DATE", "DATE '2024-01-01'");

        var (code, _) = await AppendAsync(target, "select 2 as id, TIMESTAMP '2024-01-02 00:00:00' as n");

        Assert.Equal(0, code);
        Assert.Equal(["1 | 2024-01-01", "2 | 2024-01-02"], ReadBack(target, "n"));
    }

    // Values that fit their column, of a type the writer does not convert to the column's: the
    // appender would store their bytes at the width of their own type.
    [Theory]
    [InlineData("TIMESTAMP", "TIME", "TIME '01:00:00'", "01:00:00", "'2024-01-02 13:45:00'", "'2024-01-03 13:45:00'", "'2024-01-04 13:45:00'")]
    [InlineData("VARCHAR", "DOUBLE", "1.5", "1.5", "'1,5'", "'2,5'", "'3,5'")]
    [InlineData("VARCHAR", "DECIMAL(10,2)", "1.5", "1.50", "'1,5'", "'2,5'", "'3,5'")]
    public async Task A_Value_Of_Another_Type_Than_Its_Column_Is_Refused_Naming_The_Column(
        string sourceType, string targetType, string first, string firstRead, string a, string b, string c)
    {
        var target = CreateTarget("n", targetType, first);

        var (code, output) = await AppendAsync(target,
            $"select * from (values (2, CAST({a} AS {sourceType})), (3, CAST({b} AS {sourceType})), (4, CAST({c} AS {sourceType}))) v(id, n)");

        // None of the three rows is written.
        Assert.Equal([$"1 | {firstRead}"], ReadBack(target, "n"));
        Assert.Equal(1, code);
        var message = Regex.Replace(output, @"\s+", " ");
        Assert.Contains($"Column 'n' is {targetType} and the source sends {sourceType}", message);
        Assert.Contains($"CAST(n AS {targetType})", message);
    }

    [Fact]
    public async Task A_Text_Is_Written_To_A_Blob_Column()
    {
        var target = CreateTarget("n", "BLOB", "'z'::BLOB");

        var (code, _) = await AppendAsync(target, "select 2 as id, 'ab' as n");

        Assert.Equal(0, code);
        Assert.Equal(["1 | z", "2 | ab"], ReadBack(target, "n"));
    }

    [Fact]
    public async Task A_Narrower_Integer_Is_Written_To_A_Wider_Column()
    {
        var target = CreateTarget("n", "BIGINT", "10");

        var (code, _) = await AppendAsync(target, "select 2 as id, 5::INTEGER as n");

        Assert.Equal(0, code);
        Assert.Equal(["1 | 10", "2 | 5"], ReadBack(target, "n"));
    }

    // The writer reads a column of a type it does not know as text, and leaves it unchecked.
    [Fact]
    public async Task A_Text_Is_Written_To_An_Enum_Column()
    {
        var target = CreateTarget("n", "ENUM('a', 'b', 'c')", "'c'");

        var (code, _) = await AppendAsync(target, "select * from (values (2, 'a'), (3, 'b')) v(id, n)");

        Assert.Equal(0, code);
        Assert.Equal(["1 | c", "2 | a", "3 | b"], ReadBack(target, "n"));
    }

    private string CreateTarget(string column, string columnType, string firstValue)
    {
        var target = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".duckdb");
        using var connection = new DuckDBConnection($"Data Source={target}");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"CREATE TABLE t (id INTEGER, {column} {columnType}); INSERT INTO t VALUES (1, {firstValue})";
        command.ExecuteNonQuery();
        return target;
    }

    private static async Task<(int Code, string Output)> AppendAsync(string target, string query)
        => await ConsoleSerialLock.CaptureAsync(() =>
            Program.Main(["-i", "duck::memory:", "-q", query, "-o", $"duck:{target}", "-t", "t", "-s", "Append", "--no-stats"]));

    private static List<string> ReadBack(string target, string column)
    {
        using var connection = new DuckDBConnection($"Data Source={target}");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT id::VARCHAR || ' | ' || coalesce({column}::VARCHAR, 'NULL') FROM t ORDER BY id";
        using var reader = command.ExecuteReader();
        var rows = new List<string>();
        while (reader.Read()) rows.Add(reader.GetString(0));
        return rows;
    }
}
