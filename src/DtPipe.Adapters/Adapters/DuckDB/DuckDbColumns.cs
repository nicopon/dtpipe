using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DuckDB.NET.Native;

namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// The correspondence between DuckDB column types and dtpipe's columns, in both directions, and the one place a DuckDB type
/// is declared. A column's Arrow field reaches a row through the CLR type the engine derives from it
/// (<see cref="ArrowTypeMapper.GetClrTypeFromField"/>). The table answers the type a <c>CREATE TABLE</c> spells, the CLR type
/// of a column the target reports, the form a cell is rebuilt in for a column of a native type
/// (<see cref="ReadAs"/>), the elements of a list the writer takes, and the columns the writer refuses for want of a type.
/// </summary>
/// <remarks>
/// A CLR type with no spelling is created as <c>VARCHAR</c>, the default. A row may have no spelling: an unsigned 128-bit
/// integer is read from a column, never created, and a column that would hold it is refused.
/// </remarks>
internal static class DuckDbColumns
{
    /// <summary>How a declared decimal is spelled, and the widest one the server holds.</summary>
    public static readonly DecimalSpelling Decimal = new("DECIMAL", 38, 38);

    /// <summary>
    /// One DuckDB type. <see cref="Keyword"/> is what a <c>CREATE TABLE</c> spells for the CLR type, null when none is,
    /// <see cref="Names"/> the upper-case names a target's column reports, <see cref="Reads"/> the native types a column is
    /// rebuilt as this row's CLR type for, and <see cref="InList"/> whether a list of it is written.
    /// </summary>
    internal sealed record Row(string? Keyword, Type Clr, params string[] Names)
    {
        public IReadOnlyList<DuckDBType> Reads { get; init; } = [];

        public bool InList { get; init; }
    }

    private static readonly Row[] Rows =
    [
        new("INTEGER", typeof(int), "INTEGER", "INT", "INT4") { Reads = [DuckDBType.Integer], InList = true },
        new("BIGINT", typeof(long), "BIGINT", "INT8") { Reads = [DuckDBType.BigInt], InList = true },
        new("SMALLINT", typeof(short), "SMALLINT", "INT2") { Reads = [DuckDBType.SmallInt], InList = true },
        new("UTINYINT", typeof(byte), "UTINYINT") { Reads = [DuckDBType.UnsignedTinyInt], InList = true },
        new("TINYINT", typeof(sbyte), "TINYINT", "INT1") { Reads = [DuckDBType.TinyInt], InList = true },
        new("USMALLINT", typeof(ushort), "USMALLINT") { Reads = [DuckDBType.UnsignedSmallInt], InList = true },
        new("UINTEGER", typeof(uint), "UINTEGER") { Reads = [DuckDBType.UnsignedInteger], InList = true },
        new("UBIGINT", typeof(ulong), "UBIGINT") { Reads = [DuckDBType.UnsignedBigInt], InList = true },
        new("HUGEINT", typeof(Int128), "HUGEINT") { Reads = [DuckDBType.HugeInt] },
        new(null, typeof(UInt128)) { Reads = [DuckDBType.UnsignedHugeInt] },
        new("BOOLEAN", typeof(bool), "BOOLEAN", "BOOL", "LOGICAL") { Reads = [DuckDBType.Boolean], InList = true },
        new("FLOAT", typeof(float), "FLOAT", "FLOAT4", "REAL") { Reads = [DuckDBType.Float], InList = true },
        new("DOUBLE", typeof(double), "DOUBLE", "FLOAT8") { Reads = [DuckDBType.Double], InList = true },
        // A decimal is read at the width and scale the column declares, never at the CLR type's default.
        new(Decimal.Undeclared, typeof(decimal), "DECIMAL", "NUMERIC") { Reads = [DuckDBType.Decimal], InList = true },
        new("TIMESTAMP", typeof(DateTime), "TIMESTAMP", "DATETIME", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS")
            { Reads = [DuckDBType.Timestamp, DuckDBType.TimestampS, DuckDBType.TimestampMs, DuckDBType.TimestampNs], InList = true },
        new("TIMESTAMPTZ", typeof(DateTimeOffset), "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE")
            { Reads = [DuckDBType.TimestampTz], InList = true },
        new("DATE", typeof(DateOnly), "DATE") { Reads = [DuckDBType.Date], InList = true },
        new("TIME", typeof(TimeOnly), "TIME") { Reads = [DuckDBType.Time], InList = true },
        new("UUID", typeof(Guid), "UUID") { Reads = [DuckDBType.Uuid], InList = true },
        new("BLOB", typeof(byte[]), "BLOB", "BINARY", "VARBINARY") { Reads = [DuckDBType.Blob] },
        // An ENUM is read as its text, which the cell form then holds to the column's members.
        new("VARCHAR", typeof(string)) { Reads = [DuckDBType.Varchar, DuckDBType.Enum], InList = true },
    ];

    // A type declared twice is a fault the table cannot answer, so each index refuses a repeated key as it is built.
    private static readonly Dictionary<Type, Row> ByClr = Rows.ToDictionary(r => r.Clr);
    private static readonly Dictionary<string, Row> ByName = Rows.SelectMany(r => r.Names.Select(n => (n, r))).ToDictionary(p => p.n, p => p.r);
    private static readonly Dictionary<DuckDBType, Row> ByNative = Rows.SelectMany(r => r.Reads.Select(t => (t, r))).ToDictionary(p => p.t, p => p.r);

    private static readonly Row Default = ByClr[typeof(string)];

    /// <summary>
    /// The spelling a <c>CREATE TABLE</c> gives a column of this CLR type: a list of a type a list is written of is spelled
    /// by its element; <c>VARCHAR</c> when the table names none.
    /// </summary>
    public static string KeywordOf(Type clrType)
    {
        var underlying = Nullable.GetUnderlyingType(clrType) ?? clrType;
        if (ByClr.TryGetValue(underlying, out var row) && row.Keyword is { } keyword) return keyword;

        return ListElementOf(underlying) is { } element ? KeywordOf(element) + "[]" : Default.Keyword!;
    }

    /// <summary>
    /// The element of a list the writer's appender writes as a LIST, or null for any other type: a list
    /// of composites or of bytes has no form there, and an untyped list says nothing of its element.
    /// </summary>
    public static Type? ListElementOf(Type clrType)
    {
        var element = clrType.IsArray ? clrType.GetElementType()
            : clrType.IsGenericType && clrType.GetGenericTypeDefinition() == typeof(List<>) ? clrType.GetGenericArguments()[0]
            : null;
        return element is not null
               && ByClr.TryGetValue(Nullable.GetUnderlyingType(element) ?? element, out var row) && row.InList
            ? element
            : null;
    }

    /// <summary>The CLR type of a column a target reports by this name (a width ignored), a string when the table names none.</summary>
    public static Type ClrOf(string providerType)
        => ByName.GetValueOrDefault(providerType.Split('(')[0].Trim().ToUpperInvariant(), Default).Clr;

    /// <summary>The CLR type a cell is rebuilt as for a column of this native type, or null when no value is converted to it.</summary>
    public static Type? ReadAs(DuckDBType native) => ByNative.TryGetValue(native, out var row) ? row.Clr : null;

    /// <summary>
    /// What the table has no column type for is refused before the target is touched, never converted: a STRUCT and a
    /// MAP, a list of anything but a scalar, a duration, an unsigned 128-bit integer. Each would be created as a
    /// <c>VARCHAR</c> column.
    /// </summary>
    public static IReadOnlyList<IArrowType>? Refusal(Field field) => field.DataType switch
    {
        StructType or MapType => [StringType.Default],
        ListType or FixedSizeListType when ListElementOf(ArrowTypeMapper.GetClrTypeFromField(field)) is null => [StringType.Default],
        DurationType => [Int64Type.Default, StringType.Default],
        _ => ByClr.TryGetValue(ArrowTypeMapper.GetClrTypeFromField(field), out var row) && row.Keyword is null
            ? ColumnTypeRefusals.WideInteger(field)
            : null
    };
}
