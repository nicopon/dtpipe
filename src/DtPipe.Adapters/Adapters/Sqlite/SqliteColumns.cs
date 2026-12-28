using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Adapters.Sqlite;

/// <summary>
/// The correspondence between SQLite's declared types and dtpipe's columns, in both directions, and the one place a SQLite
/// type is declared. A column's Arrow field reaches a row through the CLR type the engine derives from it
/// (<see cref="ArrowTypeMapper.GetClrTypeFromField"/>). The table answers the type a <c>CREATE TABLE</c> spells, the CLR type of
/// a column the target declares, and the integer column the writer refuses for want of a row.
/// </summary>
/// <remarks>
/// SQLite types a value, never a column: the declared name only picks an affinity, by the substrings SQLite itself looks for, in
/// its order. <see cref="Row.Contains"/> holds those substrings, and the order of <see cref="Rows"/> is the order the affinity
/// rules are tried in. A CLR type with no row is created as <c>TEXT</c>, the default: a date, a list or a struct reaches the
/// writer as text, and the gate has already refused what no column can hold.
/// </remarks>
internal static class SqliteColumns
{
    /// <summary>
    /// One SQLite type. <see cref="Keyword"/> is what a <c>CREATE TABLE</c> spells for the CLR type, and <see cref="Contains"/> the
    /// upper-case substrings of a declared name that read as this CLR type.
    /// </summary>
    internal sealed record Row(string Keyword, Type Clr, params string[] Contains);

    private static readonly Row[] Rows =
    [
        // The rows that read a declared name come first, in the order of SQLite's affinity rules.
        new("INTEGER", typeof(long), "INT"),
        new("TEXT", typeof(string), "CHAR", "TEXT", "CLOB"),
        new("BLOB", typeof(byte[]), "BLOB"),
        new("REAL", typeof(double), "REAL", "FLOA", "DOUB"),
        new("INTEGER", typeof(bool), "BOOL"),
        new("TEXT", typeof(DateTime), "DATE", "TIME"),
        new("REAL", typeof(decimal), "DECIMAL", "NUMERIC"),
        new("INTEGER", typeof(int)),
        new("INTEGER", typeof(short)),
        new("INTEGER", typeof(byte)),
        new("INTEGER", typeof(sbyte)),
        new("INTEGER", typeof(ushort)),
        new("INTEGER", typeof(uint)),
        new("REAL", typeof(float)),
        new("TEXT", typeof(DateTimeOffset)),
        new("TEXT", typeof(Guid)),
    ];

    // A type declared twice is a fault the table cannot answer, so the index refuses a repeated key as it is built.
    private static readonly Dictionary<Type, Row> ByClr = Rows.ToDictionary(r => r.Clr);

    private static readonly Row Default = ByClr[typeof(string)];

    /// <summary>The spelling a <c>CREATE TABLE</c> gives a column of this CLR type; text when the table names none.</summary>
    public static string KeywordOf(Type clrType) => RowOf(clrType).Keyword;

    /// <summary>
    /// The CLR type of a column a target declares under this name (what follows its first parenthesis ignored): the first row,
    /// in the order of SQLite's affinity rules, one of whose substrings the name contains; a string when none does.
    /// </summary>
    public static Type ClrOf(string providerType) => (Declared(providerType) ?? Default).Clr;

    /// <summary>
    /// Whether a column declared under this name turns what it stores into its type: SQLite does so of an integer, a text and a
    /// real column. Any other one, and an expression, keeps each value in the type it came in, so its type is that of its rows.
    /// </summary>
    public static bool TypesItsValues(string providerType)
        => Declared(providerType)?.Clr is { } clr && (clr == typeof(long) || clr == typeof(string) || clr == typeof(double));

    private static Row? Declared(string providerType)
    {
        var upper = providerType.Split('(')[0].Trim().ToUpperInvariant();
        return Rows.FirstOrDefault(row => row.Contains.Any(part => upper.Contains(part, StringComparison.Ordinal)));
    }

    /// <summary>
    /// The way out of an integer column the table has no row for: SQLite's INTEGER is a signed 64-bit value, so an unsigned
    /// 64-bit column is refused, never widened.
    /// </summary>
    public static IReadOnlyList<IArrowType>? Refusal(Field field)
        => field.DataType is IntegerType && !ByClr.ContainsKey(ArrowTypeMapper.GetClrType(field.DataType))
            ? [StringType.Default]
            : null;

    private static Row RowOf(Type clrType) => ByClr.GetValueOrDefault(Nullable.GetUnderlyingType(clrType) ?? clrType, Default);
}
