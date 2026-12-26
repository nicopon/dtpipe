using System.Data.SqlTypes;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Adapters.SqlServer;

/// <summary>
/// The correspondence between SQL Server column types and dtpipe's columns, in both directions, and the one place a
/// SQL Server type is declared. A column's Arrow field reaches a row through the CLR type the engine derives from it
/// (<see cref="ArrowTypeMapper.GetClrTypeFromField"/>). The table answers the type a <c>CREATE TABLE</c> spells, the CLR
/// type of a column the target reports, what the reader announces for a type the driver reports, and the integer
/// columns the writer refuses for want of a type.
/// </summary>
/// <remarks>
/// A CLR type with no row is created as <c>NVARCHAR(MAX)</c>, the default, and written as text: a list or a struct
/// reaches the writer as JSON, and the gate has already refused what no column can hold.
/// </remarks>
internal static class SqlServerColumns
{
    /// <summary>How a declared decimal is spelled, and the widest one the server holds.</summary>
    public static readonly DecimalSpelling Decimal = new("DECIMAL", 38, 38);

    /// <summary>
    /// One SQL Server type. <see cref="Keyword"/> is what a <c>CREATE TABLE</c> spells for the CLR type and
    /// <see cref="Names"/> the lower-case names a target's column reports. <see cref="DriverClr"/> is the CLR type the
    /// driver reports for a column of these names when it is not <see cref="Clr"/> (a date arrives as a
    /// <see cref="DateTime"/>, a time as a <see cref="TimeSpan"/>), which the reader announces as <see cref="Clr"/>.
    /// <see cref="Widths"/> are the names whose precision and scale the type fixes in its name.
    /// </summary>
    internal sealed record Row(string Keyword, Type Clr, params string[] Names)
    {
        public Type? DriverClr { get; init; }

        public IReadOnlyDictionary<string, (int Precision, int Scale)> Widths { get; init; }
            = new Dictionary<string, (int, int)>();
    }

    private static readonly Row[] Rows =
    [
        new("INT", typeof(int), "int"),
        new("BIGINT", typeof(long), "bigint"),
        new("SMALLINT", typeof(short), "smallint"),
        new("TINYINT", typeof(byte), "tinyint"),
        new("NVARCHAR(MAX)", typeof(string), "nvarchar", "varchar", "text", "ntext", "char", "nchar"),
        new("DATETIME2", typeof(DateTime), "datetime", "datetime2", "smalldatetime"),
        new("DATETIMEOFFSET", typeof(DateTimeOffset), "datetimeoffset"),
        new("BIT", typeof(bool), "bit"),
        new("FLOAT", typeof(double), "float"),
        new("REAL", typeof(float), "real"),
        new("DATE", typeof(DateOnly), "date") { DriverClr = typeof(DateTime) },
        // TIME(6): the microseconds an Arrow time64 carries, no more.
        new("TIME(6)", typeof(TimeOnly), "time") { DriverClr = typeof(TimeSpan) },
        // The two money types fix their scale in their name, which is not a width the driver reports.
        new(Decimal.Undeclared, typeof(decimal), "decimal", "numeric", "money", "smallmoney")
        {
            Widths = new Dictionary<string, (int, int)> { ["money"] = (19, 4), ["smallmoney"] = (10, 4) }
        },
        new("UNIQUEIDENTIFIER", typeof(Guid), "uniqueidentifier"),
        new("VARBINARY(MAX)", typeof(byte[]), "binary", "varbinary", "image"),
    ];

    // A type declared twice is a fault the table cannot answer, so each index refuses a repeated key as it is built.
    private static readonly Dictionary<Type, Row> ByClr = Rows.ToDictionary(r => r.Clr);
    private static readonly Dictionary<string, Row> ByName = Rows.SelectMany(r => r.Names.Select(n => (n, r))).ToDictionary(p => p.n, p => p.r);
    private static readonly Dictionary<string, (int Precision, int Scale)> FixedWidths = Rows
        .SelectMany(r => r.Widths.Select(w => (w.Key, w.Value))).ToDictionary(p => p.Key, p => p.Value);
    private static readonly Dictionary<(Type Driver, string Name), Row> ByAnnouncement = Rows
        .Where(r => r.DriverClr is not null)
        .SelectMany(r => r.Names.Select(n => (Key: (r.DriverClr!, n), Row: r)))
        .ToDictionary(p => p.Key, p => p.Row);

    private static readonly Row Default = ByClr[typeof(string)];

    /// <summary>The spelling a <c>CREATE TABLE</c> gives a column of this CLR type; text when the table names none.</summary>
    public static string KeywordOf(Type clrType) => RowOf(clrType).Keyword;

    /// <summary>The CLR type of a column a target reports by this name (a length or precision ignored), a string when the table names none.</summary>
    public static Type ClrOf(string providerType)
        => ByName.GetValueOrDefault(providerType.Split('(')[0].Trim().ToLowerInvariant(), Default).Clr;

    /// <summary>
    /// What a column a target reports by this name does to a moment it holds, where the server moves one to the step the type
    /// keeps without a word, or null: a <c>datetime</c> keeps three-hundredths of a second, which read back at the millisecond,
    /// and a <c>smalldatetime</c> the minute.
    /// </summary>
    public static Func<object, object>? KeepOf(string column, string providerType) => providerType.ToLowerInvariant() switch
    {
        "datetime" => v => v is not DateTime moment || new SqlDateTime(moment).Value == moment
            ? v
            : throw new ValueNotKeptException(
                $"Column '{column}' is datetime, which keeps a second by steps of a three-hundredth, and the source sends a time " +
                "between two, which the writer does not move: round it in the query, or write it to a datetime2 column."),
        "smalldatetime" => v => v is not DateTime moment || moment.Ticks % TimeSpan.TicksPerMinute == 0
            ? v
            : throw new ValueNotKeptException(
                $"Column '{column}' is smalldatetime, which keeps the minute, and the source sends a time with seconds, which " +
                "the writer does not cut: round it in the query, or write it to a datetime2 column."),
        _ => null
    };

    /// <summary>
    /// The CLR type the reader announces for a column the driver reports as <paramref name="driverType"/> under
    /// <paramref name="dataTypeName"/>: the row's own when the table names that pair, else what the driver reports.
    /// </summary>
    public static Type Announced(Type? driverType, string? dataTypeName)
        => driverType is not null && dataTypeName is not null
           && ByAnnouncement.TryGetValue((driverType, dataTypeName.ToLowerInvariant()), out var row)
            ? row.Clr
            : driverType ?? typeof(object);

    /// <summary>The precision and scale a type fixes in its name, or null when it fixes none.</summary>
    public static (int Precision, int Scale)? FixedWidthOf(string? dataTypeName)
        => dataTypeName is not null && FixedWidths.TryGetValue(dataTypeName.ToLowerInvariant(), out var width) ? width : null;

    /// <summary>
    /// The way out of an integer column the table has no row for: SQL Server's only unsigned integer is TINYINT and it has no
    /// signed 8-bit one (<see cref="ColumnTypeRefusals.UnheldInteger"/>).
    /// </summary>
    public static IReadOnlyList<IArrowType>? Refusal(Field field) => ColumnTypeRefusals.UnheldInteger(field, ByClr.ContainsKey);

    private static Row RowOf(Type clrType) => ByClr.GetValueOrDefault(Nullable.GetUnderlyingType(clrType) ?? clrType, Default);
}
