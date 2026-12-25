using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using MySqlConnector;

namespace DtPipe.Adapters.MySql;

/// <summary>
/// The correspondence between MySQL column types and dtpipe's columns, in both directions, and the one place a MySQL
/// type is declared. A column's Arrow field reaches a row through the CLR type the engine derives from it
/// (<see cref="ArrowTypeMapper.GetClrTypeFromField"/>). The table answers the type a <c>CREATE TABLE</c> spells, the CLR
/// type of a column the target reports, what the reader announces for a date or a time, and the instant the writer refuses
/// for want of a type.
/// </summary>
/// <remarks>
/// A CLR type with no row is created as <c>LONGTEXT</c>, the default, and written as text: a list or a struct reaches the
/// writer as JSON, and the gate has already refused what no column can hold.
/// </remarks>
internal static class MySqlColumns
{
    /// <summary>How a declared decimal is spelled, and the widest one the server holds.</summary>
    public static readonly DecimalSpelling Decimal = new("DECIMAL", 65, 30);

    /// <summary>
    /// One MySQL type. <see cref="Keyword"/> is what a <c>CREATE TABLE</c> spells for the CLR type and <see cref="Names"/>
    /// the lower-case base names a target's column reports (the unsigned form of an integer spells <c>" unsigned"</c> after
    /// its name). <see cref="Spelled"/> is a full <c>COLUMN_TYPE</c> that means this type whatever its base name: a
    /// <c>TINYINT(1)</c> is how MySQL spells a boolean and a <c>CHAR(36)</c> a UUID. <see cref="DriverClr"/> and
    /// <see cref="Reports"/> are the CLR type and the types the driver reports for a column the reader announces as
    /// <see cref="Clr"/> (a date arrives as a <see cref="DateTime"/>, a time as a <see cref="TimeSpan"/>).
    /// </summary>
    internal sealed record Row(string Keyword, Type Clr, params string[] Names)
    {
        public string? Spelled { get; init; }

        public Type? DriverClr { get; init; }

        public IReadOnlyList<MySqlDbType> Reports { get; init; } = [];
    }

    private static readonly Row[] Rows =
    [
        new("LONGTEXT", typeof(string)),
        new("CHAR(1)", typeof(char)),
        // TINYINT(1) is the shape MySqlConnector reads back as bool; a plain TINYINT would round-trip as sbyte and quietly
        // change the column's CLR type across a copy.
        new("TINYINT(1)", typeof(bool), "bool", "boolean", "bit") { Spelled = "tinyint(1)" },
        new("TINYINT UNSIGNED", typeof(byte), "tinyint unsigned"),
        new("TINYINT", typeof(sbyte), "tinyint"),
        new("SMALLINT", typeof(short), "smallint", "year"),
        new("SMALLINT UNSIGNED", typeof(ushort), "smallint unsigned"),
        new("INT", typeof(int), "mediumint", "int", "integer"),
        new("INT UNSIGNED", typeof(uint), "mediumint unsigned", "int unsigned", "integer unsigned"),
        new("BIGINT", typeof(long), "bigint"),
        new("BIGINT UNSIGNED", typeof(ulong), "bigint unsigned"),
        new("FLOAT", typeof(float), "float"),
        new("DOUBLE", typeof(double), "double", "double precision", "real"),
        new(Decimal.Undeclared, typeof(decimal), "decimal", "numeric"),
        new("DATETIME(6)", typeof(DateTime), "datetime", "timestamp"),
        new("DATE", typeof(DateOnly), "date") { DriverClr = typeof(DateTime), Reports = [MySqlDbType.Date, MySqlDbType.Newdate] },
        new("TIME(6)", typeof(TimeSpan), "time"),
        new("TIME(6)", typeof(TimeOnly)) { DriverClr = typeof(TimeSpan), Reports = [MySqlDbType.Time] },
        // MySQL has no UUID type. CHAR(36) is the form MySqlConnector reads back as Guid under its default GuidFormat, which
        // keeps the round trip lossless.
        new("CHAR(36)", typeof(Guid)) { Spelled = "char(36)" },
        // The spatial types cross as the bytes the driver reads of them, the SRID then the WKB, which the server takes back.
        new("LONGBLOB", typeof(byte[]), "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob",
            "geometry", "point", "linestring", "polygon", "multipoint", "multilinestring", "multipolygon", "geomcollection", "geometrycollection"),
    ];

    // A type declared twice is a fault the table cannot answer, so each index refuses a repeated key as it is built.
    private static readonly Dictionary<Type, Row> ByClr = Rows.ToDictionary(r => r.Clr);
    private static readonly Dictionary<string, Row> ByName = Rows.SelectMany(r => r.Names.Select(n => (n, r))).ToDictionary(p => p.n, p => p.r);
    private static readonly Row[] BySpelling = Rows.Where(r => r.Spelled is not null).ToArray();
    private static readonly Dictionary<(Type Driver, MySqlDbType Reported), Row> ByAnnouncement = Rows
        .Where(r => r.DriverClr is not null)
        .SelectMany(r => r.Reports.Select(t => (Key: (r.DriverClr!, t), Row: r)))
        .ToDictionary(p => p.Key, p => p.Row);

    private static readonly Row Default = ByClr[typeof(string)];

    /// <summary>The spelling a <c>CREATE TABLE</c> gives a column of this CLR type; text when the table names none.</summary>
    public static string KeywordOf(Type clrType) => RowOf(clrType).Keyword;

    /// <summary>
    /// The CLR type of a column a target reports by its <c>COLUMN_TYPE</c> (a width ignored, but for the two that carry
    /// meaning, and the <c>unsigned</c> and <c>zerofill</c> attributes read wherever they trail), a string when the table
    /// names none.
    /// </summary>
    public static Type ClrOf(string providerType)
    {
        var normalized = providerType.Trim().ToLowerInvariant();

        // Both widths are matched before the parenthesised part is discarded; callers pass COLUMN_TYPE, so the width survives.
        foreach (var row in BySpelling)
            if (normalized.StartsWith(row.Spelled!, StringComparison.Ordinal)) return row.Clr;

        var isUnsigned = normalized.Contains("unsigned", StringComparison.Ordinal);
        // The attributes trail the type name and may arrive without a width ("int unsigned"), so stripping them happens
        // independently of the parenthesised part.
        var baseType = normalized.Split('(')[0]
            .Replace("unsigned", string.Empty, StringComparison.Ordinal)
            .Replace("zerofill", string.Empty, StringComparison.Ordinal)
            .Trim();

        if (isUnsigned && ByName.TryGetValue(baseType + " unsigned", out var unsigned)) return unsigned.Clr;
        return ByName.GetValueOrDefault(baseType, Default).Clr;
    }

    /// <summary>
    /// What a column a target reports by its <c>COLUMN_TYPE</c> does to a value it holds, where the server changes one without
    /// a word, or null: a <c>YEAR</c> reads a number under 100 as a year of two digits, and a <c>FLOAT</c> or <c>DOUBLE</c>
    /// declared with a <paramref name="scale"/> rounds to it.
    /// </summary>
    public static Func<object, object>? KeepOf(string column, string providerType, int? scale)
    {
        var clr = ClrOf(providerType);
        if (providerType.StartsWith("year", StringComparison.OrdinalIgnoreCase))
        {
            return v => v is not (short and >= 0 and < 100)
                ? v
                : throw new ValueNotKeptException(
                    $"Column '{column}' is {providerType}, which takes a number under 100 for a year of two digits, and the source " +
                    "sends one: write the year in full, or write it to a smallint column.");
        }

        // The digits a double can be rounded at: a wider scale keeps all of its own.
        if ((clr != typeof(float) && clr != typeof(double)) || scale is not (>= 0 and <= 15 and int digits)) return null;
        return v => (v is float single ? (float)Math.Round(single, digits) == single : v is not double number || Math.Round(number, digits) == number)
            ? v
            : throw new ValueNotKeptException(
                $"Column '{column}' is {providerType}, which keeps {digits} decimals, and the source sends a number with more, " +
                "which the writer does not round: round it in the query.");
    }

    /// <summary>
    /// The CLR type the reader announces for a column the driver reports as <paramref name="driverType"/> under
    /// <paramref name="reported"/>: the row's own when the table names that pair, else what the driver reports.
    /// </summary>
    public static Type Announced(Type? driverType, MySqlDbType reported)
        => driverType is not null && ByAnnouncement.TryGetValue((driverType, reported), out var row)
            ? row.Clr
            : driverType ?? typeof(object);

    /// <summary>
    /// The way out of an instant, which the table has no row for: DATETIME is a wall clock and TIMESTAMP stops at 2038, so
    /// the column is refused and the wall clock of its choice is the person's to make.
    /// </summary>
    public static IReadOnlyList<IArrowType>? Refusal(Field field)
        => field.DataType is TimestampType { Timezone.Length: > 0 } timestamp
           && !ByClr.ContainsKey(ArrowTypeMapper.GetClrType(field.DataType))
            ? [new TimestampType(timestamp.Unit, (string?)null)]
            : null;

    private static Row RowOf(Type clrType) => ByClr.GetValueOrDefault(Nullable.GetUnderlyingType(clrType) ?? clrType, Default);
}
