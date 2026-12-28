using System.Data.Common;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Ado;
using Apache.Arrow.Ipc;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DeltaLake;
using DtPipe.Adapters.Delta;
using DtPipe.Adapters.Iceberg;
using DtPipe.Adapters.MySql;
using DtPipe.Adapters.Oracle;
using DtPipe.Adapters.Parquet;
using DtPipe.Adapters.PostgreSQL;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Adapters.SqlServer;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Infrastructure.Arrow;
using DuckDB.NET.Data;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using DtPipe.Tests;
using DtPipe.Tests.Unit.Adapters.Iceberg;

namespace DtPipe.Tests.Unit.Conformance;

/// <summary>
/// The write face of the conformance table: writer x Arrow type. A cell writes the column so that a
/// third party reads back the value under the type the format has for it, or the gate refuses it
/// before the target exists; it never turns a column into something else and exits 0.
/// A cell marked with a lot is known false and is corrected by that lot: it must still be false, so a
/// correction cannot land without entering the gate.
/// </summary>
[Collection("console-serial")]
public sealed class WriteConformanceTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dtpipe-write-face-" + Guid.NewGuid().ToString("N"));

    public WriteConformanceTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private static readonly string[] Writers = ["csv", "jsonl", "parquet", "arrow", "duck", "sqlite", "checksum", "delta", "iceberg"];
    private static readonly string[] ServerWriters = ["pg", "mysql", "mssql", "ora"];

    private readonly record struct Cell(string Expected, string? KnownFalse = null)
    {
        public static implicit operator Cell(string expected) => new(expected);
    }

    private sealed record Row(string Case, Cell Csv, Cell Jsonl, Cell Parquet, Cell Arrow, Cell Duck, Cell Sqlite, Cell Checksum, Cell Delta, Cell Iceberg)
    {
        public Cell For(string writer) => writer switch
        {
            "csv" => Csv,
            "jsonl" => Jsonl,
            "parquet" => Parquet,
            "arrow" => Arrow,
            "duck" => Duck,
            "sqlite" => Sqlite,
            "delta" => Delta,
            "iceberg" => Iceberg,
            _ => Checksum
        };
    }

    // case, then csv, jsonl, parquet, arrow, duck, sqlite, checksum, delta, iceberg. A delta or an iceberg cell reads the
    // column's type in the table's schema, then its first row as DuckDB reads the table's data files; delta is written with
    // no option, so a timestamp without a zone is refused by the table it would create.
    private static readonly Row[] Table =
    [
        new("null", "", "null", "refused", "null | null", "VARCHAR | null", "null | null", "ok", "refused: utf8", "refused: utf8"),
        new("bool", "true", "true", "BOOLEAN | true", "bool | Boolean:true", "BOOLEAN | true", "integer | 1", "ok", "boolean | BOOLEAN | true", "boolean | BOOLEAN | true"),
        new("bool8", "true", "true", "BOOLEAN | true", "bool | Boolean:true", "BOOLEAN | true", "integer | 1", "ok", "boolean | BOOLEAN | true", "boolean | BOOLEAN | true"),
        new("int8", "-5", "-5", "TINYINT | -5", "int8 | SByte:-5", "TINYINT | -5", "integer | -5", "ok", "byte | TINYINT | -5", "int | INTEGER | -5"),
        new("int16", "-300", "-300", "SMALLINT | -300", "int16 | Int16:-300", "SMALLINT | -300", "integer | -300", "ok", "short | SMALLINT | -300", "int | INTEGER | -300"),
        new("int32", "-70000", "-70000", "INTEGER | -70000", "int32 | Int32:-70000", "INTEGER | -70000", "integer | -70000", "ok", "integer | INTEGER | -70000", "int | INTEGER | -70000"),
        new("int64", "-5000000000", "-5000000000", "BIGINT | -5000000000", "int64 | Int64:-5000000000", "BIGINT | -5000000000", "integer | -5000000000", "ok", "long | BIGINT | -5000000000", "long | BIGINT | -5000000000"),
        new("uint8", "200", "200", "UTINYINT | 200", "uint8 | Byte:200", "UTINYINT | 200", "integer | 200", "ok", "refused: int16", "int | INTEGER | 200"),
        new("uint16", "60000", "60000", "USMALLINT | 60000", "uint16 | UInt16:60000", "USMALLINT | 60000", "integer | 60000", "ok", "refused: int32", "int | INTEGER | 60000"),
        new("uint32", "4000000000", "4000000000", "UINTEGER | 4000000000", "uint32 | UInt32:4000000000", "UINTEGER | 4000000000", "integer | 4000000000", "ok", "refused: int64", "long | BIGINT | 4000000000"),
        new("uint64", "18000000000000000000", "18000000000000000000", "UBIGINT | 18000000000000000000", "uint64 | UInt64:18000000000000000000", "UBIGINT | 18000000000000000000", "refused: utf8", "ok", "refused: decimal(20, 0)", "refused: decimal(20, 0)"),
        new("int128", "1234567890123456789012345678", "1234567890123456789012345678", "DECIMAL(38,0) | 1234567890123456789012345678", "decimal128 | Decimal:1234567890123456789012345678", "DECIMAL(38,0) | 1234567890123456789012345678", "named", "ok", "decimal(38,0) | DECIMAL(38,0) | 1234567890123456789012345678", "decimal(38, 0) | DECIMAL(38,0) | 1234567890123456789012345678"),
        new("int128-min", "named", "named", "named", "named", "named", "named", "named", "named", "named"),
        new("uint128", "named", "named", "named", "named", "named", "named", "named", "named", "named"),
        new("halffloat", "1.5", "1.5", "FLOAT | 1.5", "float | Single:1.5", "FLOAT | 1.5", "real | 1.5", "ok", "float | FLOAT | 1.5", "float | FLOAT | 1.5"),
        new("float", "1.5", "1.5", "FLOAT | 1.5", "float | Single:1.5", "FLOAT | 1.5", "real | 1.5", "ok", "float | FLOAT | 1.5", "float | FLOAT | 1.5"),
        new("double", "1.5", "1.5", "DOUBLE | 1.5", "double | Double:1.5", "DOUBLE | 1.5", "real | 1.5", "ok", "double | DOUBLE | 1.5", "double | DOUBLE | 1.5"),
        new("double-nan", "NaN", "named", "DOUBLE | nan", "double | Double:NaN", "DOUBLE | nan", "named", "ok", "double | DOUBLE | nan", "double | DOUBLE | nan"),
        new("double-inf", "Infinity", "named", "DOUBLE | inf", "double | Double:Infinity", "DOUBLE | inf", "real | Inf", "ok", "double | DOUBLE | inf", "double | DOUBLE | inf"),
        new("double-shortest", "0.1", "0.1", "DOUBLE | 0.1", "double | Double:0.1", "DOUBLE | 0.1", "real | 0.1", "ok", "double | DOUBLE | 0.1", "double | DOUBLE | 0.1"),
        new("float-shortest", "0.1", "0.1", "FLOAT | 0.1", "float | Single:0.1", "FLOAT | 0.1", "real | 0.10000000149011612", "ok", "float | FLOAT | 0.1", "float | FLOAT | 0.1"),
        new("decimal32", "4.29", "4.29", "DECIMAL(9,2) | 4.29", "decimal128 | Decimal:4.29", "DECIMAL(9,2) | 4.29", "real | 4.29", "ok", "decimal(9,2) | DECIMAL(9,2) | 4.29", "decimal(9, 2) | DECIMAL(9,2) | 4.29"),
        new("decimal64", "4.29", "4.29", "DECIMAL(18,2) | 4.29", "decimal128 | Decimal:4.29", "DECIMAL(18,2) | 4.29", "real | 4.29", "ok", "decimal(18,2) | DECIMAL(18,2) | 4.29", "decimal(18, 2) | DECIMAL(18,2) | 4.29"),
        new("decimal128(10,2)", "4.29", "4.29", "DECIMAL(10,2) | 4.29", "decimal128 | Decimal:4.29", "DECIMAL(10,2) | 4.29", "real | 4.29", "ok", "decimal(10,2) | DECIMAL(10,2) | 4.29", "decimal(10, 2) | DECIMAL(10,2) | 4.29"),
        new("decimal128(38,18)", "4.290000000000000000", "4.290000000000000000", "DECIMAL(38,18) | 4.290000000000000000", "decimal128 | Decimal:4.290000000000000000", "DECIMAL(38,18) | 4.290000000000000000", "real | 4.29", "ok", "decimal(38,18) | DECIMAL(38,18) | 4.290000000000000000", "decimal(38, 18) | DECIMAL(38,18) | 4.290000000000000000"),
        new("decimal-undeclared", "4.29", "4.29", "DECIMAL(38,18) | 4.290000000000000000", "decimal128 | Decimal:4.29", "DECIMAL(38,18) | 4.290000000000000000", "real | 4.29", "ok", "decimal(38,18) | DECIMAL(38,18) | 4.290000000000000000", "decimal(38, 18) | DECIMAL(38,18) | 4.290000000000000000"),
        new("decimal128-wide", "12345678901234567.891000000000", "12345678901234567.891000000000", "DECIMAL(38,18) | 12345678901234567.891000000000000000", "decimal128 | Decimal:12345678901234567.891000000000", "DECIMAL(38,18) | 12345678901234567.891000000000000000", "named", "ok", "decimal(38,18) | DECIMAL(38,18) | 12345678901234567.891000000000000000", "decimal(38, 18) | DECIMAL(38,18) | 12345678901234567.891000000000000000"),
        new("decimal-undeclared-wide", "12345678901234567.891", "12345678901234567.891", "DECIMAL(38,18) | 12345678901234567.891000000000000000", "decimal128 | Decimal:12345678901234567.891", "DECIMAL(38,18) | 12345678901234567.891000000000000000", "named", "ok", "decimal(38,18) | DECIMAL(38,18) | 12345678901234567.891000000000000000", "decimal(38, 18) | DECIMAL(38,18) | 12345678901234567.891000000000000000"),
        new("decimal-undeclared-fraction", "1.23456", "1.23456", "DECIMAL(38,18) | 1.234560000000000000", "decimal128 | Decimal:1.23456", "DECIMAL(38,18) | 1.234560000000000000", "real | 1.23456", "ok", "decimal(38,18) | DECIMAL(38,18) | 1.234560000000000000", "decimal(38, 18) | DECIMAL(38,18) | 1.234560000000000000"),
        new("decimal256", "4.29", "4.29", "DECIMAL(38,18) | 4.290000000000000000", "decimal128 | Decimal:4.29", "DECIMAL(38,18) | 4.290000000000000000", "real | 4.29", "ok", "decimal(38,18) | DECIMAL(38,18) | 4.290000000000000000", "decimal(38, 18) | DECIMAL(38,18) | 4.290000000000000000"),
        new("string", "héllo", @"""h\u00E9llo""", "VARCHAR | héllo", "utf8 | String:héllo", "VARCHAR | héllo", "text | héllo", "ok", "string | VARCHAR | héllo", "string | VARCHAR | héllo"),
        new("largestring", "héllo", @"""h\u00E9llo""", "VARCHAR | héllo", "utf8 | String:héllo", "VARCHAR | héllo", "text | héllo", "ok", "string | VARCHAR | héllo", "string | VARCHAR | héllo"),
        new("stringview", "héllo", @"""h\u00E9llo""", "VARCHAR | héllo", "utf8 | String:héllo", "VARCHAR | héllo", "text | héllo", "ok", "string | VARCHAR | héllo", "string | VARCHAR | héllo"),
        new("binary", "YWJj", @"""YWJj""", "BLOB | abc", "binary | Bytes:616263", "BLOB | abc", "blob | 616263", "ok", "binary | BLOB | abc", "binary | BLOB | abc"),
        new("largebinary", "YWJj", @"""YWJj""", "BLOB | abc", "binary | Bytes:616263", "BLOB | abc", "blob | 616263", "ok", "binary | BLOB | abc", "binary | BLOB | abc"),
        new("binaryview", "YWJj", @"""YWJj""", "BLOB | abc", "binary | Bytes:616263", "BLOB | abc", "blob | 616263", "ok", "binary | BLOB | abc", "binary | BLOB | abc"),
        new("fixedbinary(8)", "YWJjZGVmZ2g=", @"""YWJjZGVmZ2g=""", "BLOB | abcdefgh", "fixed_size_binary | Bytes:6162636465666768", "BLOB | abcdefgh", "blob | 6162636465666768", "ok", "binary | BLOB | abcdefgh", "fixed[8] | BLOB | abcdefgh"),
        new("uuid", "6f9619ff-8b86-d011-b42d-00c04fc964ff", @"""6f9619ff-8b86-d011-b42d-00c04fc964ff""", "UUID | 6f9619ff-8b86-d011-b42d-00c04fc964ff", "fixed_size_binary | Guid:6f9619ff-8b86-d011-b42d-00c04fc964ff", "UUID | 6f9619ff-8b86-d011-b42d-00c04fc964ff", "text | 6F9619FF-8B86-D011-B42D-00C04FC964FF", "ok", "refused: utf8", @"uuid | BLOB | o\x96\x19\xFF\x8B\x86\xD0\x11\xB4-\x00\xC0O\xC9d\xFF"),
        new("date32", "2024-01-02", @"""2024-01-02""", "DATE | 2024-01-02", "date32 | DateOnly:2024-01-02", "DATE | 2024-01-02", "text | 2024-01-02", "ok", "date | DATE | 2024-01-02", "date | DATE | 2024-01-02"),
        new("date64", "2024-01-02", @"""2024-01-02""", "DATE | 2024-01-02", "date32 | DateOnly:2024-01-02", "DATE | 2024-01-02", "text | 2024-01-02", "ok", "date | DATE | 2024-01-02", "date | DATE | 2024-01-02"),
        new("time32(ms)", "10:11:12.123000", @"""10:11:12.123000""", "TIME | 10:11:12.123", "time64 | TimeOnly:10:11:12.1230000", "TIME | 10:11:12.123", "text | 10:11:12.123000", "ok", "refused: utf8", "time | TIME | 10:11:12.123"),
        new("time64(us)", "10:11:12.123456", @"""10:11:12.123456""", "TIME | 10:11:12.123456", "time64 | TimeOnly:10:11:12.1234560", "TIME | 10:11:12.123456", "text | 10:11:12.123456", "ok", "refused: utf8", "time | TIME | 10:11:12.123456"),
        new("timestamp(s)", "2024-01-02 03:04:05.000000", @"""2024-01-02T03:04:05.0000000""", "TIMESTAMP | 2024-01-02 03:04:05", "timestamp | DateTime:2024-01-02T03:04:05.0000000", "TIMESTAMP | 2024-01-02 03:04:05", "text | 2024-01-02 03:04:05", "ok", "refused", "timestamp | TIMESTAMP | 2024-01-02 03:04:05"),
        new("timestamp(us)", "2024-01-02 03:04:05.123456", @"""2024-01-02T03:04:05.1234560""", "TIMESTAMP | 2024-01-02 03:04:05.123456", "timestamp | DateTime:2024-01-02T03:04:05.1234560", "TIMESTAMP | 2024-01-02 03:04:05.123456", "text | 2024-01-02 03:04:05.123456", "ok", "refused", "timestamp | TIMESTAMP | 2024-01-02 03:04:05.123456"),
        new("timestamp(ns)", "2024-01-02 03:04:05.123456", @"""2024-01-02T03:04:05.1234560""", "TIMESTAMP | 2024-01-02 03:04:05.123456", "timestamp | DateTime:2024-01-02T03:04:05.1234560", "TIMESTAMP | 2024-01-02 03:04:05.123456", "text | 2024-01-02 03:04:05.123456", "ok", "refused", "timestamp | TIMESTAMP | 2024-01-02 03:04:05.123456"),
        new("timestamp(us,UTC)", "2024-01-02 03:04:05.123456+00:00", @"""2024-01-02T03:04:05.1234560\u002B00:00""", "TIMESTAMP WITH TIME ZONE | 2024-01-02 03:04:05.123456+00", "timestamp | DateTimeOffset:2024-01-02T03:04:05.1234560+00:00", "TIMESTAMP WITH TIME ZONE | 2024-01-02 03:04:05.123456+00", "text | 2024-01-02 03:04:05.123456+00:00", "ok", "timestamp | TIMESTAMP WITH TIME ZONE | 2024-01-02 03:04:05.123456+00", "timestamptz | TIMESTAMP WITH TIME ZONE | 2024-01-02 03:04:05.123456+00"),
        new("timestamp(us,Asia/Tokyo)", "2024-01-02 03:04:05.123456+00:00", @"""2024-01-02T03:04:05.1234560\u002B00:00""", "TIMESTAMP WITH TIME ZONE | 2024-01-02 03:04:05.123456+00", "timestamp | DateTimeOffset:2024-01-02T03:04:05.1234560+00:00", "TIMESTAMP WITH TIME ZONE | 2024-01-02 03:04:05.123456+00", "text | 2024-01-02 03:04:05.123456+00:00", "ok", "timestamp | TIMESTAMP WITH TIME ZONE | 2024-01-02 03:04:05.123456+00", "timestamptz | TIMESTAMP WITH TIME ZONE | 2024-01-02 03:04:05.123456+00"),
        new("duration(us)", "00:01:30", @"""00:01:30""", "refused: int64, utf8", "duration | TimeSpan:00:01:30", "refused", "text | 00:01:30", "ok", "refused: utf8", "refused: utf8"),
        new("interval(ym)", "refused", "refused", "refused", "interval | 2 rows", "refused", "refused", "refused", "refused: utf8", "refused: utf8"),
        new("interval(dt)", "refused", "refused", "refused", "interval | 2 rows", "refused", "refused", "refused", "refused: utf8", "refused: utf8"),
        new("interval(mdn)", "refused", "refused", "refused", "interval | 2 rows", "refused", "refused", "refused", "refused: utf8", "refused: utf8"),
        new("list<int32>", @"""[1,2]""", "[1,2]", "INTEGER[] | [1, 2]", "list | [Int32:1,Int32:2]", "INTEGER[] | [1, 2]", "text | [1,2]", "ok", "array<integer> | INTEGER[] | [1, 2]", "list<int> | INTEGER[] | [1, 2]"),
        new("list<decimal(10,2)>", "[4.29]", "[4.29]", "DECIMAL(10,2)[] | [4.29]", "list | [Decimal:4.29]", "DECIMAL(10,2)[] | [4.29]", "text | [4.29]", "ok", "array<decimal(10,2)> | DECIMAL(10,2)[] | [4.29]", "list<decimal(10, 2)> | DECIMAL(10,2)[] | [4.29]"),
        new("list<string>", @"""[""""h\u00E9llo"""",""""b""""]""", """["h\u00E9llo","b"]""", "VARCHAR[] | [héllo, b]", "list | [String:héllo,String:b]", "VARCHAR[] | [héllo, b]", """text | ["h\u00E9llo","b"]""", "ok", "array<string> | VARCHAR[] | [héllo, b]", "list<string> | VARCHAR[] | [héllo, b]"),
        new("list<binary>", @"""[""""YWJj"""",""""ZGVm""""]""", """["YWJj","ZGVm"]""", "BLOB[] | [abc, def]", "list | [Bytes:616263,Bytes:646566]", "refused: utf8", """text | ["YWJj","ZGVm"]""", "ok", "array<binary> | BLOB[] | [abc, def]", "list<binary> | BLOB[] | [abc, def]"),
        new("list<timestamp>", @"""[""""2024-01-02T03:04:05.123456""""]""", """["2024-01-02T03:04:05.1234560"]""", "TIMESTAMP[] | ['2024-01-02 03:04:05.123456']", "list | [DateTime:2024-01-02T03:04:05.1234560]", "TIMESTAMP[] | ['2024-01-02 03:04:05.123456']", """text | ["2024-01-02T03:04:05.123456"]""", "ok", "refused: utf8", "list<timestamp> | TIMESTAMP[] | ['2024-01-02 03:04:05.123456']"),
        new("list<uuid>", @"""[""""6f9619ff-8b86-d011-b42d-00c04fc964ff""""]""", """["6f9619ff-8b86-d011-b42d-00c04fc964ff"]""", "UUID[] | [6f9619ff-8b86-d011-b42d-00c04fc964ff]", "list | [Guid:6f9619ff-8b86-d011-b42d-00c04fc964ff]", "UUID[] | [6f9619ff-8b86-d011-b42d-00c04fc964ff]", """text | ["6f9619ff-8b86-d011-b42d-00c04fc964ff"]""", "ok", "refused: utf8", @"list<uuid> | BLOB[] | [o\x96\x19\xFF\x8B\x86\xD0\x11\xB4-\x00\xC0O\xC9d\xFF]"),
        new("list<struct>", @"""[{""""a"""":1}]""", """[{"a":1}]""", "STRUCT(a INTEGER)[] | [{'a': 1}]", "list | [{a=Int32:1}]", "refused", """text | [{"a":1}]""", "ok", "refused: utf8", "list<struct<a: int>> | STRUCT(a INTEGER)[] | [{'a': 1}]"),
        new("largelist", @"""[1,2]""", "[1,2]", "INTEGER[] | [1, 2]", "list | [Int32:1,Int32:2]", "INTEGER[] | [1, 2]", "text | [1,2]", "ok", "array<integer> | INTEGER[] | [1, 2]", "list<int> | INTEGER[] | [1, 2]"),
        new("fixedlist", @"""[1,2]""", "[1,2]", "INTEGER[] | [1, 2]", "list | [Int32:1,Int32:2]", "INTEGER[] | [1, 2]", "text | [1,2]", "ok", "array<integer> | INTEGER[] | [1, 2]", "list<int> | INTEGER[] | [1, 2]"),
        new("listview", @"""[1,2]""", "[1,2]", "INTEGER[] | [1, 2]", "list | [Int32:1,Int32:2]", "INTEGER[] | [1, 2]", "text | [1,2]", "ok", "array<integer> | INTEGER[] | [1, 2]", "list<int> | INTEGER[] | [1, 2]"),
        new("largelistview", @"""[1,2]""", "[1,2]", "INTEGER[] | [1, 2]", "list | [Int32:1,Int32:2]", "INTEGER[] | [1, 2]", "text | [1,2]", "ok", "array<integer> | INTEGER[] | [1, 2]", "list<int> | INTEGER[] | [1, 2]"),
        new("struct", @"""{""""a"""":1,""""b"""":""""x""""}""", """{"a":1,"b":"x"}""", "STRUCT(a INTEGER, b VARCHAR) | {'a': 1, 'b': x}", "struct | {a=Int32:1,b=String:x}", "refused", """text | {"a":1,"b":"x"}""", "ok", "refused: utf8", "struct<a: int, b: string> | STRUCT(a INTEGER, b VARCHAR) | {'a': 1, 'b': x}"),
        new("map", @"""{""""a"""":1}""", """{"a":1}""", "MAP(VARCHAR, INTEGER) | {a=1}", "map | {a=Int32:1}", "refused", """text | {"a":1}""", "ok", "refused: utf8", "map<string, int> | MAP(VARCHAR, INTEGER) | {a=1}"),
        new("union(sparse)", "refused", "refused", "refused", "union | 2 rows", "refused", "refused", "refused", "refused: utf8", "refused: utf8"),
        new("union(dense)", "refused", "refused", "refused", "union | 2 rows", "refused", "refused", "refused", "refused: utf8", "refused: utf8"),
        new("dictionary", "a", @"""a""", "VARCHAR | a", "utf8 | String:a", "VARCHAR | a", "text | a", "ok", "string | VARCHAR | a", "string | VARCHAR | a"),
        new("runend", "7", "7", "INTEGER | 7", "int32 | Int32:7", "INTEGER | 7", "integer | 7", "ok", "integer | INTEGER | 7", "int | INTEGER | 7"),
    ];

    private sealed record GateRow(string Case, Cell Pg, Cell MySql, Cell SqlServer, Cell Oracle)
    {
        public Cell For(string writer) => writer switch
        {
            "pg" => Pg,
            "mysql" => MySql,
            "mssql" => SqlServer,
            _ => Oracle
        };
    }

    // The server writers' gates, which need no server. A case not listed is accepted by all four.
    private static readonly GateRow[] Gates =
    [
        new("int8", "refused: int16", "accepted", "refused: int16", "accepted"),
        new("uint8", "refused: int16", "accepted", "accepted", "accepted"),
        new("uint16", "refused: int32", "accepted", "refused: int32", "accepted"),
        new("uint32", "refused: int64", "accepted", "refused: int64", "accepted"),
        new("uint64", "refused: decimal128", "accepted", "refused: decimal128", "accepted"),
        new("int128", "refused: utf8", "refused: utf8", "refused: utf8", "refused: utf8"),
        new("int128-min", "refused: utf8", "refused: utf8", "refused: utf8", "refused: utf8"),
        new("uint128", "refused: utf8", "refused: utf8", "refused: utf8", "refused: utf8"),
        new("halffloat", "refused", "refused", "refused", "refused"),
        new("largestring", "refused", "refused", "refused", "refused"),
        new("stringview", "refused", "refused", "refused", "refused"),
        new("largebinary", "refused", "refused", "refused", "refused"),
        new("binaryview", "refused", "refused", "refused", "refused"),
        new("time32(ms)", "accepted", "accepted", "accepted", "refused: utf8"),
        new("time64(us)", "accepted", "accepted", "accepted", "refused: utf8"),
        new("timestamp(us,UTC)", "accepted", "refused: timestamp", "accepted", "accepted"),
        new("timestamp(us,Asia/Tokyo)", "accepted", "refused: timestamp", "accepted", "accepted"),
        new("interval(ym)", "refused", "refused", "refused", "refused"),
        new("interval(dt)", "refused", "refused", "refused", "refused"),
        new("interval(mdn)", "refused", "refused", "refused", "refused"),
        new("largelist", "refused", "refused", "refused", "refused"),
        new("listview", "refused", "refused", "refused", "refused"),
        new("largelistview", "refused", "refused", "refused", "refused"),
        new("union(sparse)", "refused", "refused", "refused", "refused"),
        new("union(dense)", "refused", "refused", "refused", "refused"),
        new("runend", "refused", "refused", "refused", "refused"),
    ];

    public static TheoryData<string, string> Cells()
    {
        var cells = new TheoryData<string, string>();
        foreach (var row in Table)
            foreach (var writer in Writers)
                cells.Add(row.Case, writer);
        return cells;
    }

    public static TheoryData<string, string> GateCells()
    {
        var cells = new TheoryData<string, string>();
        foreach (var @case in ArrowTypeCases.All)
            foreach (var writer in ServerWriters)
                cells.Add(@case.Name, writer);
        return cells;
    }

    [Theory]
    [MemberData(nameof(Cells))]
    public async Task A_Writer_Writes_The_Column_Or_Refuses_It(string name, string writer)
    {
        var source = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
        ArrowTypeCases.Named(name).WriteIpc(source);

        var actual = await WriteOutcome.PlayAsync(writer, source, _dir);

        Judge(Table.Single(r => r.Case == name).For(writer), actual);
    }

    /// <summary>Every column a writer that inspects its target writes, the refused ones left out.</summary>
    public static TheoryData<string, string> CreatedCells()
    {
        var cells = new TheoryData<string, string>();
        foreach (var row in Table)
            foreach (var writer in new[] { "duck", "sqlite", "delta", "iceberg" })
                if (row.For(writer).Expected is var written && written != "named" && !written.StartsWith("refused", StringComparison.Ordinal))
                    cells.Add(row.Case, writer);
        return cells;
    }

    /// <summary>
    /// The table a run created takes the same column from the next one: read back by the writer's own inspection, it gives no
    /// incompatibility, which would refuse a launch what the first run wrote.
    /// </summary>
    [Theory]
    [MemberData(nameof(CreatedCells))]
    public async Task A_Table_A_Writer_Created_Takes_The_Same_Column_Again(string name, string writer)
    {
        var source = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
        ArrowTypeCases.Named(name).WriteIpc(source);
        string[] run = ["-i", $"arrow:{source}", .. WriteOutcome.Output(writer, Path.Combine(_dir, Guid.NewGuid().ToString("N") + "." + writer)), "--no-stats"];

        var first = await ConsoleSerialLock.CaptureAsync(() => Program.Main(run));
        var second = await ConsoleSerialLock.CaptureAsync(() => Program.Main(run));

        Assert.Equal((0, 0), (first.Item1, second.Item1));
        Assert.DoesNotContain("Error: Column", second.Item2);
    }

    /// <summary>
    /// A timestamp without a zone into a Delta table the run creates, under --delta-wall-clock: ntz keeps the wall
    /// clock, utc stores its digits as a UTC instant, and an instant is an instant whatever the option.
    /// </summary>
    [Theory]
    [InlineData("timestamp(s)", "ntz", "timestamp_ntz | TIMESTAMP | 2024-01-02 03:04:05")]
    [InlineData("timestamp(us)", "ntz", "timestamp_ntz | TIMESTAMP | 2024-01-02 03:04:05.123456")]
    [InlineData("timestamp(us)", "utc", "timestamp | TIMESTAMP WITH TIME ZONE | 2024-01-02 03:04:05.123456+00")]
    [InlineData("timestamp(us,UTC)", "ntz", "timestamp | TIMESTAMP WITH TIME ZONE | 2024-01-02 03:04:05.123456+00")]
    public async Task A_Delta_Wall_Clock_Is_Stored_As_The_Option_Says(string name, string option, string expected)
    {
        var source = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
        ArrowTypeCases.Named(name).WriteIpc(source);

        Judge(expected, await WriteOutcome.PlayAsync("delta", source, _dir, "--delta-wall-clock", option));
    }

    /// <summary>
    /// Every case a Delta table takes, with the wall-clock option it needs. A dictionary arrives decoded, as the string
    /// case.
    /// </summary>
    public static TheoryData<string, string> DeltaUpsertCells()
    {
        var cells = new TheoryData<string, string>();
        foreach (var row in Table.Where(r => !r.Delta.Expected.StartsWith("refused", StringComparison.Ordinal) && r.Delta.Expected != "named" && r.Case != "dictionary"))
            cells.Add(row.Case, "");
        cells.Add("timestamp(us)", "ntz");
        cells.Add("timestamp(us)", "utc");
        return cells;
    }

    /// <summary>
    /// A row an Upsert rewrites keeps its value, for every type a Delta table takes: keys 1 to 4 hold the case's value,
    /// its null, the value and the null again, in one file; an Upsert of keys 3 and 5 rewrites that file without key 3,
    /// and DuckDB reads keys 1, 2 and 4 as it read them before. The statistics of the rewrite are computed again, and
    /// bound and count its rows as they did the file's.
    /// </summary>
    [Theory]
    [MemberData(nameof(DeltaUpsertCells))]
    public async Task A_Delta_Upsert_Keeps_Every_Value_Of_A_Row_It_Rewrites(string name, string option)
    {
        var @case = ArrowTypeCases.Named(name);
        var table = Path.Combine(_dir, Guid.NewGuid().ToString("N"));
        string[] options = option == "" ? [] : ["--delta-wall-clock", option];
        var first = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
        var second = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
        WriteKeyedIpc(first, @case, [1, 2, 3, 4]);
        WriteKeyedIpc(second, @case, [3, 5]);

        var created = await ConsoleSerialLock.CaptureAsync(() =>
            Program.Main(["-i", $"arrow:{first}", "-o", $"delta:{table}", .. options, "--no-stats"]));
        Assert.True(created.Item1 == 0, created.Item2);
        var file = (await DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(table), TestContext.Current.CancellationToken))!.Files.Values.Single();
        var before = ReadKeyed(table);

        var upserted = await ConsoleSerialLock.CaptureAsync(() =>
            Program.Main(["-i", $"arrow:{second}", "-o", $"delta:{table}", "--strategy", "Upsert", "--key", "k", .. options, "--no-stats"]));
        Assert.True(upserted.Item1 == 0, upserted.Item2);

        // Key 3 is the source's row now, which holds the value the table's held; key 5 is the source's second row.
        var after = ReadKeyed(table);
        Assert.Equal(before, after.Take(4));
        Assert.Equal("5" + (IsBinary(@case) ? before[0] : before[1])[1..], after[4]);

        var snapshot = (await DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(table), TestContext.Current.CancellationToken))!;
        var rewrite = snapshot.Files.Values.Single(f => Bounds(f, "k") == "1..4");
        Assert.Equal((Bounds(file, "v"), NullCount(file, "v")), (Bounds(rewrite, "v"), NullCount(rewrite, "v")));
    }

    private static bool IsBinary(ArrowTypeCase @case) => @case.Field.DataType.TypeId is ArrowTypeId.Binary or ArrowTypeId.FixedSizedBinary;

    /// <summary>
    /// A file of a key column <c>k</c> and the case's column <c>v</c>, whose rows alternate its value and its null, or
    /// hold its value alone for a binary.
    /// </summary>
    private static void WriteKeyedIpc(string path, ArrowTypeCase @case, int[] keys)
    {
        var pairs = Enumerable.Range(0, (keys.Length + 1) / 2).Select(_ => @case.Build()).ToList();
        IArrowArray values;
        if (IsBinary(@case))
        {
            var value = ArrowTypeMapper.GetValueForField(pairs[0], @case.Field, 0);
            var appender = ArrowTypeMapper.CreateAppender(@case.Field);
            foreach (var _ in keys) appender.Append(value);
            values = appender.Build();
        }
        else
        {
            values = pairs.Count == 1 ? pairs[0] : ArrowArrayConcatenator.Concatenate(pairs);
        }

        var k = new Int32Array.Builder().AppendRange(keys).Build();
        using var batch = new RecordBatch(new Schema([new Field("k", Int32Type.Default, false), @case.Field], null), [k, values], keys.Length);
        using var stream = File.Create(path);
        using var writer = new ArrowFileWriter(stream, batch.Schema);
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    /// <summary>Each row of the table as DuckDB reads its data files, by key: <c>k | type | value</c>.</summary>
    private static List<string> ReadKeyed(string table)
    {
        var snapshot = DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(table), CancellationToken.None).GetAwaiter().GetResult()!;
        var files = string.Join(", ", snapshot.Files.Keys.Select(f => $"'{Path.Combine(table, f)}'"));
        using var duck = new DuckDBConnection("DataSource=:memory:");
        duck.Open();
        using var query = duck.CreateCommand();
        query.CommandText = $"SET TimeZone = 'UTC'; SELECT k || ' | ' || typeof(v) || ' | ' || COALESCE(v::VARCHAR, 'null') FROM read_parquet([{files}]) ORDER BY k";
        using var reader = query.ExecuteReader();
        var rows = new List<string>();
        while (reader.Read()) rows.Add(reader.GetString(0).Replace("-nan", "nan"));
        return rows;
    }

    /// <summary>
    /// A column's bounds in a file's statistics, <c>min..max</c>, or an empty text. A decimal bound is compared by its
    /// value: a file the source wrote spells it at the scale the value came with, a rewrite at the column's.
    /// </summary>
    private static string Bounds(DeltaAddFile file, string column)
    {
        using var stats = System.Text.Json.JsonDocument.Parse(file.Stats!);
        var root = stats.RootElement;
        return root.GetProperty("minValues").TryGetProperty(column, out var min) && root.GetProperty("maxValues").TryGetProperty(column, out var max)
            ? $"{Bound(min)}..{Bound(max)}"
            : "";

        static string Bound(System.Text.Json.JsonElement bound)
            => bound.ValueKind == System.Text.Json.JsonValueKind.Number && bound.TryGetDecimal(out var value)
                ? value.ToString("G29", System.Globalization.CultureInfo.InvariantCulture)
                : bound.GetRawText();
    }

    /// <summary>A column's count of nulls in a file's statistics, or an empty text for a list, which has none.</summary>
    private static string NullCount(DeltaAddFile file, string column)
    {
        using var stats = System.Text.Json.JsonDocument.Parse(file.Stats!);
        return stats.RootElement.GetProperty("nullCount").TryGetProperty(column, out var count) ? count.GetRawText() : "";
    }

    [Theory]
    [MemberData(nameof(GateCells))]
    public void A_Server_Writer_Answers_For_Every_Type(string name, string writer)
    {
        var row = Gates.SingleOrDefault(r => r.Case == name);
        var cell = row?.For(writer) ?? "accepted";

        Judge(cell, WriteOutcome.GateVerdict(writer, ArrowTypeCases.Named(name).Field));
    }

    /// <summary>
    /// What each road of the SQL Server writer hands its bulk copy for a MAX column, read through
    /// <c>GetValue</c> and through the bounded copy (<c>GetBytes</c>, <c>GetChars</c>) a driver may take
    /// instead. A column the writer creates is the one its dialect spells for the type. What the server
    /// gives back is the server half, in <c>Integration/Conformance</c>.
    /// </summary>
    private static readonly (string Case, bool Created, string Column, string Row, string Columnar)[] SqlServerMaxColumns =
    [
        ("binary", true, "VARBINARY(MAX)", "Bytes:616263", "Bytes:616263"),
        ("binary", false, "VARBINARY(MAX)", "Bytes:616263", "Bytes:616263"),
        ("string", true, "NVARCHAR(MAX)", "String:héllo", "String:héllo"),
        ("int32", false, "NVARCHAR(MAX)", "String:-70000", "Int32:-70000"),
    ];

    public static TheoryData<string, bool, string> SqlServerMaxColumnCells()
    {
        var cells = new TheoryData<string, bool, string>();
        foreach (var (name, created, _, _, _) in SqlServerMaxColumns)
            foreach (var road in new[] { "row", "columnar" })
                cells.Add(name, created, road);
        return cells;
    }

    [Theory]
    [MemberData(nameof(SqlServerMaxColumnCells))]
    public void A_Sql_Server_Road_Hands_Its_Bulk_Copy_A_Max_Column_Value(string name, bool created, string road)
    {
        var (_, _, column, row, columnar) = SqlServerMaxColumns.Single(c => c.Case == name && c.Created == created);
        var @case = ArrowTypeCases.Named(name);
        var source = ArrowTypeMap.GetClrTypeFromField(@case.Field);
        if (created) Assert.Equal(column, SqlServerTypeConverter.Instance.NativeTypeOf(@case.Field));

        var array = @case.Build();
        using var batch = new RecordBatch(new Schema([@case.Field], null), [array], array.Length);
        using DbDataReader reader = road == "row" ? SqlServerRowRoad(batch, column) : new RecordBatchDataReader(batch);

        Assert.Equal(road == "row" ? row : columnar, BulkCopyReads(reader));
    }

    // What the SQL Server writer hands its bulk copy for a column it inspects, whose DATA_TYPE is the bare name of the type.
    private static ObjectListDataReader SqlServerRowRoad(RecordBatch batch, string column)
    {
        var dataType = column.Split('(')[0].ToLowerInvariant();
        var field = SqlServerTypeConverter.Instance.FieldOf("v", dataType, null, null, true)!;
        var target = new TargetColumnInfo("v", dataType, field, true, false, false);
        return new ObjectListDataReader(new TargetConversion([new TargetConversion.Column(0, "v", target)]), batch);
    }

    // The first row's value, and the bounded copy of bytes or text: asked for its length, then read in
    // chunks narrower than the value, so an offset inside it and one past its end are both read.
    private static string BulkCopyReads(DbDataReader reader)
    {
        Assert.True(reader.Read());
        var value = reader.GetValue(0);
        object copied = value switch
        {
            byte[] => CopyOut<byte>((offset, buffer, at, length) => reader.GetBytes(0, offset, buffer, at, length)),
            string => new string(CopyOut<char>((offset, buffer, at, length) => reader.GetChars(0, offset, buffer, at, length))),
            _ => value
        };

        var handed = ConformanceValue.Of(value);
        var copy = ConformanceValue.Of(copied);
        return copy == handed ? handed : $"{handed}, copied as {copy}";
    }

    private static T[] CopyOut<T>(Func<long, T[]?, int, int, long> read)
    {
        var whole = new T[read(0, null, 0, 0)];
        var chunk = new T[2];
        long offset = 0;
        for (long n; (n = read(offset, chunk, 0, chunk.Length)) > 0; offset += n)
            System.Array.Copy(chunk, 0, whole, offset, n);
        return whole;
    }

    /// <summary>
    /// A decimal finer than the column it goes to is refused before the target rounds it, on whichever
    /// road reaches the writer, and one with only trailing zeros past the column's scale is not.
    /// </summary>
    [Theory]
    [InlineData("1.23456", "", "named")]
    [InlineData("1.23456", "--compute|zz:1", "named")]
    [InlineData("1.23400", "", "1.234")]
    [InlineData("1.23400", "--compute|zz:1", "1.234")]
    [InlineData("1.234", "", "1.234")]
    public async Task A_Decimal_Finer_Than_An_Existing_Column_Is_Refused(string value, string transformer, string expected)
    {
        var (exit, text, target) = await AppendToDecimalColumnAsync(value, "DECIMAL(18,3)", transformer.Length == 0 ? [] : transformer.Split('|'));

        if (expected == "named")
        {
            Assert.Equal(1, exit);
            Assert.Contains("Record 2: Column 'v' is DECIMAL(18,3)", text);
            Assert.DoesNotContain(value, text);
            Assert.Equal(["0.000"], ReadBackDecimals(target));
            return;
        }

        Assert.Equal(0, exit);
        Assert.Equal(["0.000", "1.000", expected], ReadBackDecimals(target));
    }

    [Fact]
    public async Task A_Decimal_The_Existing_Column_Keeps_Passes_Unread()
    {
        var (exit, _, target) = await AppendToDecimalColumnAsync("1.23456", "DECIMAL(18,5)", []);

        Assert.Equal(0, exit);
        Assert.Equal(["0.00000", "1.00000", "1.23456"], ReadBackDecimals(target));
    }

    /// <summary>A sample runs the real read, so it stops where the run would, and writes nothing.</summary>
    [Fact]
    public async Task A_Sample_Refuses_What_The_Existing_Column_Would_Round()
    {
        var (exit, text, target) = await AppendToDecimalColumnAsync("1.23456", "DECIMAL(18,3)", ["--dry-run", "2"]);

        Assert.Equal(1, exit);
        Assert.Contains("Column 'v'", text);
        Assert.Equal(["0.000"], ReadBackDecimals(target));
    }

    private async Task<(int Exit, string Text, string Target)> AppendToDecimalColumnAsync(string value, string targetType, string[] extra)
    {
        var target = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".duckdb");
        using (var connection = new DuckDBConnection($"DataSource={target}"))
        using (var command = connection.CreateCommand())
        {
            connection.Open();
            command.CommandText = $"CREATE TABLE t(id INTEGER, v {targetType}); INSERT INTO t VALUES (0, 0);";
            command.ExecuteNonQuery();
        }

        var source = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".csv");
        File.WriteAllText(source, $"id,v\n1,1\n2,{value}\n");

        var (exit, captured) = await ConsoleSerialLock.CaptureAsync(() =>
            Program.Main(["-i", source, "--column-types", "id:int32,v:decimal", .. extra,
                "-o", $"duck:{target}", "--table", "t", "--strategy", "Append", "--no-stats"]));

        return (exit, Regex.Replace(captured, @"\s+", " "), target);
    }

    private static string[] ReadBackDecimals(string target)
    {
        using var connection = new DuckDBConnection($"DataSource={target}");
        using var command = connection.CreateCommand();
        connection.Open();
        command.CommandText = "SELECT CAST(v AS VARCHAR) FROM t ORDER BY id";
        using var reader = command.ExecuteReader();
        var values = new List<string>();
        while (reader.Read()) values.Add(reader.GetString(0));
        return values.ToArray();
    }

    /// <summary>
    /// A branch of <c>--merge</c> keeps its own field, so the writer receives a batch of another decimal than the column
    /// the first branch's created: a writer that fixes its columns refuses, naming the column, a value the column would not
    /// keep exactly, and writes exactly one it keeps; a writer whose columns take any decimal writes both as they came.
    /// <c>arrow:</c> fixes its stream from the first batch and refuses any other.
    /// </summary>
    [Theory]
    [InlineData("finer", "csv", "1.25 | 1.125")]
    [InlineData("finer", "jsonl", "1.25 | 1.125")]
    [InlineData("finer", "parquet", "named")]
    [InlineData("finer", "arrow", "named")]
    [InlineData("finer", "duck", "named")]
    [InlineData("finer", "sqlite", "1.25 | 1.125")]
    [InlineData("finer", "checksum", "ok")]
    [InlineData("finer", "delta", "named")]
    [InlineData("finer", "iceberg", "named")]
    [InlineData("kept", "parquet", "1.25 | 1.12")]
    [InlineData("kept", "duck", "1.25 | 1.12")]
    [InlineData("kept", "delta", "1.25 | 1.12")]
    [InlineData("kept", "iceberg", "1.25 | 1.12")]
    [InlineData("kept", "arrow", "named")]
    [InlineData("coarser", "parquet", "1.125 | 1.250")]
    [InlineData("coarser", "duck", "1.125 | 1.250")]
    [InlineData("coarser", "delta", "1.125 | 1.250")]
    [InlineData("coarser", "iceberg", "1.125 | 1.250")]
    [InlineData("coarser", "csv", "1.125 | 1.25")]
    [InlineData("wider", "parquet", "named")]
    [InlineData("wider", "duck", "named")]
    [InlineData("wider", "delta", "named")]
    [InlineData("wider", "iceberg", "named")]
    public async Task A_Merge_Branch_Of_Another_Decimal_Is_Written_Exactly_Or_Refused_Naming_The_Column(string @case, string writer, string expected)
    {
        var (first, second) = @case switch
        {
            "finer" => ("1.25::DECIMAL(10,2)", "1.125::DECIMAL(10,3)"),
            "kept" => ("1.25::DECIMAL(10,2)", "1.120::DECIMAL(10,3)"),
            "coarser" => ("1.125::DECIMAL(10,3)", "1.25::DECIMAL(10,2)"),
            _ => ("123.45::DECIMAL(5,2)", "1234567.89::DECIMAL(12,2)"),
        };

        Assert.Equal(expected, await MergeAsync(writer, first, second));
    }

    /// <summary>
    /// A branch in nanoseconds after one in microseconds: the column the first created counts microseconds, so a value
    /// with digits below them is refused naming the column, and one without passes, written exactly.
    /// </summary>
    [Theory]
    [InlineData("parquet", "123456789", "named")]
    [InlineData("parquet", "123456", "2024-01-02 03:04:05.123456 | 2024-01-02 03:04:05.123456")]
    [InlineData("delta", "123456789", "named")]
    [InlineData("iceberg", "123456789", "named")]
    [InlineData("delta", "123456", "2024-01-02 03:04:05.123456 | 2024-01-02 03:04:05.123456")]
    [InlineData("iceberg", "123456", "2024-01-02 03:04:05.123456 | 2024-01-02 03:04:05.123456")]
    [InlineData("duck", "123456001", "named")]
    [InlineData("duck", "123456", "2024-01-02 03:04:05.123456 | 2024-01-02 03:04:05.123456")]
    public async Task A_Merge_Branch_In_Nanoseconds_Passes_Only_With_Nothing_Below_The_Column_s_Microseconds(string writer, string fraction, string expected)
        => Assert.Equal(expected, await MergeAsync(writer,
            "TIMESTAMP '2024-01-02 03:04:05.123456'", $"TIMESTAMP_NS '2024-01-02 03:04:05.{fraction}'", "--delta-wall-clock", "ntz"));

    // Two branches of one row each, merged into the writer; the values read back in order, or how the run failed.
    private async Task<string> MergeAsync(string writer, string first, string second, params string[] deltaOptions)
    {
        var target = Path.Combine(_dir, Guid.NewGuid().ToString("N") + (writer == "duck" ? ".duckdb" : "." + writer));
        string[] output = writer switch
        {
            "duck" or "sqlite" => ["-o", $"{writer}:{target}", "-t", "t"],
            "delta" => ["-o", $"delta:{target}", .. deltaOptions],
            "iceberg" => ["-o", "iceberg:c.t", "--iceberg-catalog", target],
            _ => ["-o", $"{writer}:{target}"],
        };

        var (exit, captured) = await ConsoleSerialLock.CaptureAsync(() => Program.Main([
            "-i", "duck::memory:", "-q", $"SELECT {first} AS d", "--alias", "a",
            "-i", "duck::memory:", "-q", $"SELECT {second} AS d", "--alias", "b",
            "--from", "a,b", "--merge", .. output, "--no-stats"]));

        if (exit != 0)
        {
            var text = Regex.Replace(captured, @"\s+", " ");
            return text.Contains("'d'") ? "named" : $"raw: exit {exit}";
        }

        return writer switch
        {
            "csv" => string.Join(" | ", File.ReadAllLines(target).Skip(1)),
            "jsonl" => string.Join(" | ", File.ReadAllLines(target).Select(l => l[(l.IndexOf(':') + 1)..^1])),
            "checksum" => "ok",
            "sqlite" => SqliteValues(target),
            _ => DuckValues(writer, target),
        };
    }

    private static string SqliteValues(string target)
    {
        using var connection = new SqliteConnection($"Data Source={target};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT d FROM t ORDER BY rowid";
        using var reader = command.ExecuteReader();
        var values = new List<string>();
        while (reader.Read()) values.Add(Convert.ToString(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture)!);
        return string.Join(" | ", values);
    }

    private static string DuckValues(string writer, string target)
    {
        using var duck = new DuckDBConnection("DataSource=:memory:");
        duck.Open();
        using var query = duck.CreateCommand();
        var from = writer switch
        {
            "delta" or "iceberg" => $"read_parquet('{Path.Combine(target, "**", "*.parquet")}')",
            "duck" => "f.t",
            _ => $"read_parquet('{target}')",
        };
        if (writer == "duck")
        {
            query.CommandText = $"ATTACH '{target}' AS f (READ_ONLY)";
            query.ExecuteNonQuery();
        }
        query.CommandText = $"SET TimeZone = 'UTC'; SELECT d::VARCHAR FROM {from}";
        using var reader = query.ExecuteReader();
        var values = new List<string>();
        while (reader.Read()) values.Add(reader.GetString(0));
        return string.Join(" | ", values);
    }

    /// <summary>
    /// A checksum does not depend on the road the reader took: one run projects the columns behind the reader and
    /// the other leaves them as read.
    /// The added column is what both hash beside the column under test, which no script writes.
    /// </summary>
    [Theory]
    [InlineData("decimal128(10,2)")]
    [InlineData("decimal128(38,18)")]
    [InlineData("decimal-undeclared")]
    [InlineData("decimal-undeclared-fraction")]
    [InlineData("timestamp(us,UTC)")]
    [InlineData("uuid")]
    [InlineData("list<decimal(10,2)>")]
    public async Task A_Checksum_Does_Not_Depend_On_The_Road_The_Reader_Took(string name)
    {
        var source = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
        ArrowTypeCases.Named(name).WriteIpc(source);

        Assert.Equal(
            await ChecksumAsync(source, ["--compute", "zz:1", "--project", "v,zz"]),
            await ChecksumAsync(source, ["--compute", "zz:1"]));
    }

    [Fact]
    public async Task A_Checksum_Over_Parquet_Does_Not_Depend_On_The_Road_The_Reader_Took()
    {
        var source = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".parquet");
        using (var connection = new DuckDBConnection("DataSource=:memory:"))
        using (var command = connection.CreateCommand())
        {
            connection.Open();
            command.CommandText = $"COPY (SELECT 4.29::DECIMAL(38,18) AS a, 7.5::DECIMAL(10,3) AS b, TIMESTAMP_NS '2024-01-02 03:04:05.123456' AS c, [4.2::DECIMAL(10,2)] AS d, TIMESTAMPTZ '2024-01-02 03:04:05+02' AS e) TO '{source}' (FORMAT parquet)";
            command.ExecuteNonQuery();
        }

        Assert.Equal(
            await ChecksumAsync(source, ["--compute", "zz:1", "--project", "a,b,c,d,e,zz"]),
            await ChecksumAsync(source, ["--compute", "zz:1"]));
    }

    /// <summary>A checksum hashes what a composite or a blob holds: the name of its type is the same for any two values.</summary>
    [Theory]
    [InlineData("[1,2,3]", "[9,9,9]")]
    [InlineData("{'x':1}", "{'x':2}")]
    [InlineData("MAP{'a':1}", "MAP{'a':2}")]
    [InlineData("'abc'::BLOB", "'abd'::BLOB")]
    public async Task A_Checksum_Sees_What_A_Column_Holds(string one, string other)
    {
        async Task<string> Of(string expression)
        {
            var source = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".arrow");
            var exit = await ConsoleSerialLock.RunAsync(() => Program.Main(["-i", "duck::memory:", "-q", $"SELECT {expression} AS v", "-o", $"arrow:{source}", "--no-stats"]));
            Assert.Equal(0, exit);
            return await ChecksumAsync(source, []);
        }

        Assert.NotEqual(await Of(one), await Of(other));
    }

    private async Task<string> ChecksumAsync(string source, string[] steps)
    {
        var target = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".sum");
        var exit = await ConsoleSerialLock.RunAsync(() => Program.Main(["-i", source, .. steps, "-o", $"checksum:{target}", "--no-stats"]));
        Assert.Equal(0, exit);
        return File.ReadAllText(target);
    }

    /// <summary>A value that fits a decimal and not the column's width stops at the reader, whatever the writer.</summary>
    [Theory]
    [InlineData("parquet")]
    [InlineData("arrow")]
    [InlineData("csv")]
    public async Task A_Value_Past_The_Column_Width_Is_Named_Whatever_The_Writer(string writer)
    {
        var source = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".csv");
        File.WriteAllText(source, "id,v\n1,4.29\n2,0.0000000000000000000001\n");
        var target = Path.Combine(_dir, Guid.NewGuid().ToString("N") + "." + writer);

        var (exit, captured) = await ConsoleSerialLock.CaptureAsync(() =>
            Program.Main(["-i", source, "--column-types", "id:int32,v:decimal", "-o", $"{writer}:{target}", "--no-stats"]));

        var text = Regex.Replace(captured, @"\s+", " ");
        Assert.Equal(1, exit);
        Assert.Contains("CSV line 3: column 'v'", text);
        Assert.Contains("declare the column 'string'", text);
        Assert.DoesNotContain("0.0000000000000000000001", text);
    }

    /// <summary>
    /// An element of a list is written as the source gave it, whatever its digits: the file keeps the list's own decimal
    /// width, which no <see cref="decimal"/> has to hold.
    /// </summary>
    [Theory]
    [InlineData("'123456789012.123456789012345678'::DECIMAL(38,18)", "DECIMAL(38,18)[] | [123456789012.123456789012345678, NULL]")]
    [InlineData("'0.000000000000000000000000000001'::DECIMAL(38,30)", "DECIMAL(38,30)[] | [0.000000000000000000000000000001, NULL]")]
    [InlineData("'12345678901234567.891'::DECIMAL(38,18)", "DECIMAL(38,18)[] | [12345678901234567.891000000000000000, NULL]")]
    [InlineData("4.29::DECIMAL(10,2)", "DECIMAL(10,2)[] | [4.29, NULL]")]
    public async Task A_Parquet_List_Element_Of_Any_Decimal_Is_Written_Exact(string element, string expected)
    {
        var target = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".parquet");

        var (exit, _) = await ConsoleSerialLock.CaptureAsync(() =>
            Program.Main(["-i", "duck::memory:", "-q", $"select [{element}, NULL] as v", "-o", $"parquet:{target}", "--no-stats"]));

        Assert.Equal(0, exit);
        Assert.Equal(expected, WriteOutcome.ReadBack("parquet", target));
    }

    /// <summary>
    /// The PostgreSQL column writers that read a value name the column they refuse it under: a numeric column takes
    /// only the array of a decimal, and a read with no field, which names no column, is given the source's.
    /// </summary>
    [Fact]
    public void A_Postgres_Column_Writer_Names_The_Column_It_Refuses()
    {
        var writer = new PostgreSqlDataWriter("Host=none;Database=none", new PostgreSqlWriterOptions(), NullLogger<PostgreSqlDataWriter>.Instance, PostgreSqlTypeConverter.Instance);
        var wide = ArrowTypeCases.Unheld.Single(c => c.Name == "30 digits in decimal(38,18)").Build();

        var unfit = Assert.Throws<ArrowValueException>(() => writer.BuildNpgsqlColumnWriter(NpgsqlTypes.NpgsqlDbType.Oid, "v")(wide, 1, null!));
        Assert.Equal("v", unfit.Column);
    }

    [Fact]
    public async Task A_128_Bit_Integer_Is_A_Decimal_Through_A_Step()
    {
        var target = Path.Combine(_dir, "out.duckdb");

        Assert.Equal(0, await ConsoleSerialLock.RunAsync(() => Program.Main(["-i", "duck::memory:", "-q", "select 1234567890123456789012345678::HUGEINT as v, 1 as id",
            "--compute", "id2:row.id", "-o", $"duck:{target}", "-t", "t", "--no-stats"])));

        Assert.Equal("DECIMAL(38,0) | 1234567890123456789012345678", WriteOutcome.ReadBack("duck", target));
    }

    /// <summary>A server cell is played only where a server stands; the column a dialect creates needs none.</summary>
    [Theory]
    [InlineData("duck", "DECIMAL(38,18)")]
    [InlineData("mysql", "DECIMAL(38,18)")]
    [InlineData("mssql", "DECIMAL(38,18)")]
    [InlineData("ora", "NUMBER")]
    [InlineData("pg", "NUMERIC")]
    public void An_Undeclared_Decimal_Creates_A_Column_That_Holds_What_It_Carries(string dialect, string expected)
    {
        ITypeMapper mapper = dialect switch
        {
            "duck" => DtPipe.Adapters.DuckDB.DuckDbTypeConverter.Instance,
            "mysql" => MySqlTypeConverter.Instance,
            "mssql" => SqlServerTypeConverter.Instance,
            "ora" => OracleTypeConverter.Instance,
            _ => PostgreSqlTypeConverter.Instance
        };

        Assert.Equal(expected, mapper.NativeTypeOf(new DtPipe.Core.Models.PipeColumnInfo("v", typeof(decimal), true).Field));
    }

    /// <summary>The list a gate answers from is the switch that reads a value: two lists, one truth.</summary>
    [Fact]
    public void The_Reading_List_Says_What_A_Value_Reads_As()
    {
        foreach (var @case in ArrowTypeCases.All)
        {
            var column = @case.Build();
            var reads = true;
            try { ArrowTypeMapper.GetValueForField(column, @case.Field, 0); }
            catch (NotSupportedException) { reads = false; }

            Assert.True(reads == ArrowTypeMap.HasValueReading(@case.Field.DataType), $"{@case.Name}: reads {reads}");
        }
    }

    /// <summary>A dictionary is decoded by the reader, so a step that rebuilds a batch and a writer with no form for one never meet it.</summary>
    [Theory]
    [InlineData("--sampling-rate", "0.99", "arrow")]
    [InlineData("--sampling-rate", "0.99", "parquet")]
    [InlineData("--limit", "1", "parquet")]
    public async Task An_Enum_Column_Is_Text_From_The_Reader_On(string flag, string value, string writer)
    {
        var target = Path.Combine(_dir, Guid.NewGuid().ToString("N") + "." + writer);

        Assert.Equal(0, await ConsoleSerialLock.RunAsync(() => Program.Main(["-i", "duck::memory:", "-q", "select (case when i % 2 = 0 then 'a' else 'b' end)::ENUM('a','b') as e, i from range(5000) t(i)",
            flag, value, "-o", $"{writer}:{target}", "--no-stats"])));

        Assert.True(new FileInfo(target).Length > 0);
    }

    /// <summary>A value too fine for a REAL column is refused; a column of the target that keeps the text takes it whole.</summary>
    [Fact]
    public async Task A_Sqlite_Column_That_Keeps_A_Text_Takes_A_Decimal_A_Double_Would_Round()
    {
        const string number = "12345678901234567.891";
        var source = Path.Combine(_dir, "wide.csv");
        File.WriteAllText(source, $"v\n{number}\n");
        var target = Path.Combine(_dir, "wide.sqlite");
        using (var connection = new SqliteConnection($"Data Source={target};Pooling=False"))
        {
            connection.Open();
            using var create = connection.CreateCommand();
            create.CommandText = "CREATE TABLE t (v TEXT)";
            create.ExecuteNonQuery();
        }

        Assert.Equal(0, await ConsoleSerialLock.RunAsync(() => Program.Main(["-i", source, "--column-types", "v:decimal", "-o", $"sqlite:{target}", "-t", "t", "--strategy", "Append", "--no-stats"])));

        Assert.StartsWith($"text | {number}", WriteOutcome.ReadBack("sqlite", target));
    }

    /// <summary>A column the appender writes takes a list, element by element; one it has no form for is named before a row is written.</summary>
    [Theory]
    [InlineData("BIGINT[]", "[1, 2]::INTEGER[]", "BIGINT[] | [1, 2]")]
    [InlineData("VARCHAR[]", "['a', 'b']::VARCHAR[]", "VARCHAR[] | [a, b]")]
    [InlineData("DECIMAL(18,2)[]", "[4.29]::DECIMAL(10,2)[]", "DECIMAL(18,2)[] | [4.29]")]
    [InlineData("INTEGER[2]", "[1, 2]::INTEGER[2]", "INTEGER[2] | [1, 2]")]
    [InlineData("INTEGER[]", "'[1, 2]'", "named")]
    [InlineData("STRUCT(a INTEGER)", "'{\"a\":1}'", "named")]
    [InlineData("INTEGER[][]", "[[1]]::INTEGER[][]", "refused")]
    public async Task An_Existing_Duck_Column_Takes_What_The_Appender_Can_Write(string column, string value, string expected)
    {
        var target = Path.Combine(_dir, "existing.duckdb");
        using (var duck = new DuckDBConnection($"DataSource={target}"))
        {
            duck.Open();
            using var create = duck.CreateCommand();
            create.CommandText = $"CREATE TABLE t (v {column})";
            create.ExecuteNonQuery();
        }

        var (exit, captured) = await ConsoleSerialLock.CaptureAsync(() =>
            Program.Main(["-i", "duck::memory:", "-q", $"select {value} as v", "-o", $"duck:{target}", "-t", "t", "--strategy", "Append", "--no-stats"]));

        var text = Regex.Replace(captured, @"\s+", " ");
        var actual = exit == 0 ? WriteOutcome.ReadBack("duck", target)
            : text.Contains("ColumnTypeRefusedException") ? "refused"
            : text.Contains("'v'") ? "named"
            : $"raw: exit {exit}";
        Assert.Equal(expected, actual);
    }

    /// <summary>
    /// A temporal column: the Arrow type, its values in the type's own unit (slot 1 is the null), the physical type and
    /// unit the file stores it in, and how many of the file's units one of the type's makes.
    /// </summary>
    private sealed record Footer(string Name, IArrowType Type, long[] Counts, string Stored, long Factor);

    private const long Day = 86_400_000;

    private static readonly Footer[] Footers =
    [
        new("date32", Date32Type.Default, [19_908, 0, -25_567, 19_000], "INT32 DATE", 1),
        new("date64", Date64Type.Default, [19_908 * Day, 0, -25_567 * Day, 19_000 * Day], "INT64 TIMESTAMP ms", 1),
        new("time32(s)", new Time32Type(TimeUnit.Second), [36_672, 0, 1, 86_399], "INT32 TIME ms", 1_000),
        new("time32(ms)", new Time32Type(TimeUnit.Millisecond), [36_672_123, 0, 1, 86_399_999], "INT32 TIME ms", 1),
        new("time64(us)", new Time64Type(TimeUnit.Microsecond), [36_672_123_456, 0, 1, 86_399_999_999], "INT64 TIME us", 1),
        new("time64(ns)", new Time64Type(TimeUnit.Nanosecond), [36_672_123_456_789, 0, 1, 86_399_999_999_999], "INT64 TIME ns", 1),
        new("timestamp(s)", new TimestampType(TimeUnit.Second, (string?)null), [1_720_054_800, 0, -86_400, 1_000_000_000], "INT64 TIMESTAMP ms", 1_000),
        new("timestamp(ms)", new TimestampType(TimeUnit.Millisecond, (string?)null), [1_720_054_800_123, 0, -86_399_999, 1_000_000_000_001], "INT64 TIMESTAMP ms", 1),
        new("timestamp(us)", new TimestampType(TimeUnit.Microsecond, (string?)null), [1_720_054_800_123_456, 0, -86_399_999_999, 1_000_000_000_000_001], "INT64 TIMESTAMP us", 1),
        new("timestamp(ns)", new TimestampType(TimeUnit.Nanosecond, (string?)null), [1_720_054_800_123_456_789, 0, -86_399_999_999_999, 1_000_000_000_000_000_001], "INT64 TIMESTAMP ns", 1),
        new("timestamp(s,UTC)", new TimestampType(TimeUnit.Second, "UTC"), [1_720_054_800, 0, -86_400, 1_000_000_000], "INT64 TIMESTAMP ms", 1_000),
        new("timestamp(ms,UTC)", new TimestampType(TimeUnit.Millisecond, "UTC"), [1_720_054_800_123, 0, -86_399_999, 1_000_000_000_001], "INT64 TIMESTAMP ms", 1),
        new("timestamp(us,UTC)", new TimestampType(TimeUnit.Microsecond, "UTC"), [1_720_054_800_123_456, 0, -86_399_999_999, 1_000_000_000_000_001], "INT64 TIMESTAMP us", 1),
        new("timestamp(ns,UTC)", new TimestampType(TimeUnit.Nanosecond, "UTC"), [1_720_054_800_123_456_789, 0, -86_399_999_999_999, 1_000_000_000_000_000_001], "INT64 TIMESTAMP ns", 1),
    ];

    public static TheoryData<string> FooterCases()
    {
        var cases = new TheoryData<string>();
        foreach (var footer in Footers) cases.Add(footer.Name);
        return cases;
    }

    /// <summary>
    /// The footer of a written file bounds a temporal column by its smallest and largest value, in the unit the column
    /// is stored in: a reader that skips a row group by those bounds loses its rows when they are off by a unit. The
    /// bounds are read raw off the footer, never through a reader that would convert them.
    /// </summary>
    [Theory]
    [MemberData(nameof(FooterCases))]
    public async Task A_Parquet_Footer_Bounds_A_Temporal_Column_By_Its_Values_In_The_Columns_Unit(string name)
    {
        var footer = Footers.Single(f => f.Name == name);
        var valid = footer.Counts.Where((_, i) => i != 1).ToArray();
        var narrow = footer.Type.TypeId is ArrowTypeId.Date32 or ArrowTypeId.Time32;
        // The null's slot holds a value past every bound: a writer that counts it widens the bound.
        var slots = footer.Counts.Select((count, i) => i == 1 ? valid.Max() + 1 : count).ToArray();
        var values = new ArrowBuffer.Builder<byte>();
        foreach (var slot in slots) values.Append(narrow ? BitConverter.GetBytes((int)slot) : BitConverter.GetBytes(slot));
        var validity = new ArrowBuffer.Builder<byte>().Append(0b1101);
        var column = ArrowArrayFactory.BuildArray(new ArrayData(footer.Type, slots.Length, 1, 0, [validity.Build(), values.Build()]));
        var field = new Field("v", footer.Type, true);

        var path = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".parquet");
        await using (var writer = new ParquetDataWriter(path))
        {
            await writer.InitializeAsync([new PipeColumnInfo(field)]);
            await writer.WriteRecordBatchAsync(new RecordBatch(new Schema([field], null), [column], slots.Length));
            await writer.CompleteAsync();
        }

        await using var stream = File.OpenRead(path);
        await using var reader = await Parquet.ParquetReader.CreateAsync(stream);
        var element = reader.Metadata!.Schema.Single(e => e.Name == "v");
        var statistics = reader.Metadata.RowGroups.Single().Columns.Single().MetaData!.Statistics!;

        Assert.Equal(footer.Stored, Stored(element));
        var expected = (Min: valid.Min() * footer.Factor, Max: valid.Max() * footer.Factor);
        Assert.Equal(expected, (Raw(statistics.MinValue!), Raw(statistics.MaxValue!)));
        // The deprecated pair is what an older reader skips by.
        if (statistics.Min is not null) Assert.Equal(expected.Min, Raw(statistics.Min));
        if (statistics.Max is not null) Assert.Equal(expected.Max, Raw(statistics.Max));
    }

    private static string Stored(Parquet.Meta.SchemaElement element)
    {
        static string Unit(Parquet.Meta.TimeUnit unit) => unit.NANOS is not null ? "ns" : unit.MICROS is not null ? "us" : "ms";
        var logical = element.LogicalType;
        if (logical?.DATE is not null) return $"{element.Type} DATE";
        if (logical?.TIME is { } time) return $"{element.Type} TIME {Unit(time.Unit)}";
        if (logical?.TIMESTAMP is { } timestamp) return $"{element.Type} TIMESTAMP {Unit(timestamp.Unit)}";
        return $"{element.Type} {logical}";
    }

    private static long Raw(byte[] bound) => bound.Length switch
    {
        4 => BitConverter.ToInt32(bound),
        8 => BitConverter.ToInt64(bound),
        _ => throw new InvalidOperationException($"a bound of {bound.Length} bytes")
    };

    [Fact]
    public void Every_Arrow_Type_Has_A_Case()
    {
        var covered = ArrowTypeCases.All.Select(c => c.TypeId).ToHashSet();

        var missing = Enum.GetValues<ArrowTypeId>()
            .Where(id => !covered.Contains(id) && !ArrowTypeCases.NoCase.ContainsKey(id));

        Assert.Empty(missing);
    }

    [Fact]
    public void Every_Case_Has_A_Row() => Assert.Equal(
        ArrowTypeCases.All.Select(c => c.Name).Order(StringComparer.Ordinal),
        Table.Select(r => r.Case).Order(StringComparer.Ordinal));

    private static void Judge(Cell cell, string actual)
    {
        var right = cell.Expected == "refused" ? actual.StartsWith("refused", StringComparison.Ordinal) : actual == cell.Expected;

        if (cell.KnownFalse is { } lot)
            Assert.False(right, $"This cell now reads '{actual}': the correction of {lot} is in, drop its mark.");
        else if (cell.Expected == "refused")
            Assert.StartsWith("refused", actual);
        else
            Assert.Equal(cell.Expected, actual);
    }
}

internal static class WriteOutcome
{
    /// <summary>
    /// What a server writer's gate answers for a field: it reads the schema alone, so the cell needs no
    /// server. Whether the server then holds the value is the validator's half.
    /// </summary>
    public static string GateVerdict(string writer, Field field)
    {
        const string connection = "Host=none;Database=none;Server=none";
        IColumnTypeGate gate = writer switch
        {
            "pg" => new PostgreSqlDataWriter(connection, new PostgreSqlWriterOptions(), NullLogger<PostgreSqlDataWriter>.Instance, PostgreSqlTypeConverter.Instance),
            "mysql" => new MySqlDataWriter(connection, new MySqlWriterOptions(), NullLogger<MySqlDataWriter>.Instance, MySqlTypeConverter.Instance),
            "mssql" => new SqlServerDataWriter(connection, new SqlServerWriterOptions(), NullLogger<SqlServerDataWriter>.Instance, SqlServerTypeConverter.Instance),
            "ora" => new OracleDataWriter("Data Source=none", new OracleWriterOptions(), NullLogger<OracleDataWriter>.Instance, OracleTypeConverter.Instance),
            _ => throw new ArgumentOutOfRangeException(nameof(writer), writer, null)
        };

        var refusals = gate.RefuseColumns(new Schema([field], null));
        return refusals.Count == 0 ? "accepted" : "refused: " + string.Join(", ", refusals[0].Accepted.Select(a => a.Name));
    }

    /// <summary>The arguments that name <paramref name="target"/> to <paramref name="writer"/>.</summary>
    public static string[] Output(string writer, string target) => writer switch
    {
        "duck" or "sqlite" => ["-o", $"{writer}:{target}", "-t", "t"],
        "iceberg" => ["-o", "iceberg:c.t", "--iceberg-catalog", target],
        _ => ["-o", $"{writer}:{target}"]
    };

    /// <summary>
    /// One cell played through the real engine: the case's IPC file into the writer, then the target read
    /// back by a third party. A failure reads <c>refused</c> when the gate answered before the target
    /// existed, <c>named</c> when the error names the column, and <c>raw</c> otherwise.
    /// </summary>
    public static async Task<string> PlayAsync(string writer, string source, string dir, params string[] options)
    {
        var name = Guid.NewGuid().ToString("N");
        var target = Path.Combine(dir, name + (writer == "duck" ? ".duckdb" : "." + writer));

        var (exit, captured) = await ConsoleSerialLock.CaptureAsync(() =>
            Program.Main(["-i", $"arrow:{source}", .. Output(writer, target), .. options, "--no-stats"]));

        if (exit == 0) return ReadBack(writer, target);

        var text = Regex.Replace(captured, @"\s+", " ");
        var gate = text.Contains("ColumnTypeRefusedException") || text.Contains("TargetRefusedException");
        if (gate && text.Contains("'v'") && !File.Exists(target) && !Directory.Exists(target))
        {
            var accepted = Regex.Match(text, @"accepted instead: (.+?)\.");
            return accepted.Success ? $"refused: {accepted.Groups[1].Value}" : "refused";
        }
        if (text.Contains("'v'")) return "named";
        var exception = Regex.Match(text, @"-> (\w+Exception)");
        return $"raw: {(exception.Success ? exception.Groups[1].Value : "exit " + exit)}";
    }

    internal static string ReadBack(string writer, string target)
    {
        switch (writer)
        {
            case "csv":
                return File.ReadAllLines(target)[1];
            case "jsonl":
                var line = File.ReadAllLines(target)[0];
                return line[(line.IndexOf(':') + 1)..^1];
            case "checksum":
                return "ok";
            case "arrow":
                return ReadBackArrow(target);
            case "sqlite":
                return ReadBackSqlite(target);
            case "delta":
                return ReadBackDelta(target);
            case "iceberg":
                return ReadBackIceberg(target);
            default:
                return ReadBackDuck(writer, target);
        }
    }

    private static string ReadBackArrow(string target)
    {
        using var stream = File.OpenRead(target);
        using var reader = new ArrowFileReader(stream);
        using var batch = reader.ReadNextRecordBatch();
        var field = batch.Schema.GetFieldByIndex(0);
        try
        {
            return $"{field.DataType.Name} | {ConformanceValue.Of(ArrowTypeMapper.GetValueForField(batch.Column(0), field, 0))}";
        }
        catch (NotSupportedException)
        {
            // dtpipe has no reading of this type; the file carries it under its own name.
            return $"{field.DataType.Name} | {batch.Column(0).Length} rows";
        }
    }

    private static string ReadBackSqlite(string target)
    {
        using var connection = new SqliteConnection($"Data Source={target};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT typeof(v) || ' | ' || COALESCE(CASE typeof(v) WHEN 'blob' THEN hex(v) ELSE v END, 'null') FROM t ORDER BY rowid LIMIT 1";
        return (string)command.ExecuteScalar()!;
    }

    /// <summary>The column's type in the table's schema, then its first row as DuckDB reads the table's data files.</summary>
    private static string ReadBackDelta(string target)
    {
        var snapshot = DeltaLogReplay.ReadLatestAsync(new LocalDeltaStore(target), CancellationToken.None).GetAwaiter().GetResult()!;
        var type = snapshot.Schema.Fields.Single(f => f.Name == "v").Type.Spell();
        return $"{type} | {FirstRow(snapshot.Files.Keys.Select(k => Path.Combine(target, k)))}";
    }

    /// <summary>The column's type in the table's metadata, then its first row as DuckDB reads the table's data files.</summary>
    private static string ReadBackIceberg(string target)
    {
        var column = IcebergTestTables.Load(target, "c.t").CurrentSchema.Fields.Single(f => f.Name == "v");
        return $"{IcebergColumns.Spell(column.Type)} | {FirstRow(Directory.EnumerateFiles(target, "*.parquet", SearchOption.AllDirectories))}";
    }

    private static string FirstRow(IEnumerable<string> files)
    {
        using var duck = new DuckDBConnection("DataSource=:memory:");
        duck.Open();
        using var query = duck.CreateCommand();
        query.CommandText = "SET TimeZone = 'UTC'; SELECT typeof(v) || ' | ' || COALESCE(v::VARCHAR, 'null') " +
                            $"FROM read_parquet([{string.Join(", ", files.Select(f => $"'{f}'"))}]) LIMIT 1";
        return ((string)query.ExecuteScalar()!).Replace("-nan", "nan");
    }

    private static string ReadBackDuck(string writer, string target)
    {
        using var duck = new DuckDBConnection("DataSource=:memory:");
        duck.Open();
        using var query = duck.CreateCommand();
        var from = $"read_parquet('{target}')";
        if (writer == "duck")
        {
            query.CommandText = $"ATTACH '{target}' AS f (READ_ONLY)";
            query.ExecuteNonQuery();
            from = "f.t";
        }
        query.CommandText = $"SET TimeZone = 'UTC'; SELECT typeof(v) || ' | ' || COALESCE(v::VARCHAR, 'null') FROM {from} LIMIT 1";
        // The sign of a NaN is the platform's printf.
        return ((string)query.ExecuteScalar()!).Replace("-nan", "nan");
    }
}
