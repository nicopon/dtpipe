using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using Oracle.ManagedDataAccess.Client;

namespace DtPipe.Adapters.Oracle;

/// <summary>
/// The correspondence between Oracle column types and dtpipe's columns, in both directions, and the one place an Oracle
/// type is declared. A column's Arrow field reaches a row through the CLR type the engine derives from it
/// (<see cref="ArrowTypeMapper.GetClrTypeFromField"/>). The table answers the type a <c>CREATE TABLE</c> spells, the type a
/// value is bound under, the CLR type and the bind type of a column the target reports, the length and precision a target
/// column's native type is rebuilt with, and the column the writer refuses for want of a type.
/// </summary>
/// <remarks>
/// A CLR type with no row is created as <c>VARCHAR2(4000)</c> and bound as text, the default: a list or a struct reaches the
/// writer as JSON, and the gate has already refused what no column can hold.
/// </remarks>
internal static partial class OracleColumns
{
    /// <summary>How a declared decimal is spelled, and the widest one the server holds.</summary>
    public static readonly DecimalSpelling Number = new("NUMBER", 38, 38, BareIsExact: true);

    /// <summary>What a name's length or precision, when a target reports one, is spelled back with.</summary>
    internal enum Shape
    {
        /// <summary>The name stands alone.</summary>
        Bare,

        /// <summary>The name takes the column's character length: <c>VARCHAR2(30)</c>.</summary>
        CharLength,

        /// <summary>The name takes the column's byte length: <c>RAW(16)</c>.</summary>
        ByteLength,

        /// <summary>The name takes the column's precision, and its scale when it has one: <c>NUMBER(10,2)</c>.</summary>
        PrecisionScale,
    }

    /// <summary>
    /// A name a target reports (its <c>DATA_TYPE</c>, upper-case). <see cref="Bind"/> is the type a value is bound under when the
    /// target column is of this name, null when the name tells none; <see cref="Spelling"/> how its length or precision is spelled.
    /// </summary>
    internal readonly record struct Name(string Text, OracleDbType? Bind = null, Shape Spelling = Shape.Bare)
    {
        public static implicit operator Name(string text) => new(text);
    }

    /// <summary>
    /// One Oracle type. <see cref="Keyword"/> is what a <c>CREATE TABLE</c> spells for the CLR type, <see cref="Db"/> the type a
    /// value of the CLR type is bound under, <see cref="Names"/> the names a target's column reports that read as this CLR type.
    /// </summary>
    internal sealed record Row(string Keyword, OracleDbType Db, Type Clr, params Name[] Names);

    private static readonly Row[] Rows =
    [
        // NUMBER(p) is Oracle's only integer type: every width, signed or not, is one.
        new("NUMBER(10)", OracleDbType.Int32, typeof(int), "INTEGER"),
        new("NUMBER(19)", OracleDbType.Int64, typeof(long)),
        new("NUMBER(5)", OracleDbType.Int32, typeof(short)),
        new("NUMBER(3)", OracleDbType.Int32, typeof(byte)),
        new("NUMBER(3)", OracleDbType.Int32, typeof(sbyte)),
        new("NUMBER(5)", OracleDbType.Int32, typeof(ushort)),
        new("NUMBER(10)", OracleDbType.Int64, typeof(uint)),
        new("NUMBER(20)", OracleDbType.Decimal, typeof(ulong)),
        new("DATE", OracleDbType.Date, typeof(DateOnly)),
        new("NUMBER(1)", OracleDbType.Int16, typeof(bool)),
        new("FLOAT", OracleDbType.Single, typeof(float), new Name("BINARY_FLOAT", OracleDbType.BinaryFloat)),
        new("FLOAT", OracleDbType.Double, typeof(double),
            new Name("FLOAT", OracleDbType.BinaryDouble), new Name("BINARY_DOUBLE", OracleDbType.BinaryDouble)),
        new(Number.Undeclared, OracleDbType.Decimal, typeof(decimal),
            new Name("NUMBER", OracleDbType.Decimal, Shape.PrecisionScale)),
        new("TIMESTAMP", OracleDbType.Date, typeof(DateTime),
            new Name("DATE", OracleDbType.Date), new Name("TIMESTAMP", OracleDbType.TimeStamp)),
        new("TIMESTAMP WITH TIME ZONE", OracleDbType.TimeStampTZ, typeof(DateTimeOffset),
            new Name("TIMESTAMP WITH TIME ZONE", OracleDbType.TimeStampTZ),
            new Name("TIMESTAMP WITH LOCAL TIME ZONE", OracleDbType.TimeStampLTZ)),
        new("RAW(16)", OracleDbType.Raw, typeof(Guid)),
        new("BLOB", OracleDbType.Blob, typeof(byte[]),
            new Name("RAW", OracleDbType.Raw, Shape.ByteLength), new Name("BLOB", OracleDbType.Blob)),
        new("VARCHAR2(4000)", OracleDbType.Varchar2, typeof(string),
            new Name("VARCHAR2", OracleDbType.Varchar2, Shape.CharLength),
            new Name("NVARCHAR2", OracleDbType.NVarchar2, Shape.CharLength),
            new Name("CHAR", OracleDbType.Char, Shape.CharLength),
            new Name("NCHAR", OracleDbType.NChar, Shape.CharLength),
            new Name("CLOB", OracleDbType.Clob), new Name("NCLOB", OracleDbType.NClob),
            // Spelled and bound, never read as themselves: a column of an interval reads as text.
            new Name("INTERVAL YEAR TO MONTH", OracleDbType.IntervalYM),
            new Name("INTERVAL DAY TO SECOND", OracleDbType.IntervalDS)),
    ];

    // A type declared twice is a fault the table cannot answer, so each index refuses a repeated key as it is built.
    private static readonly Dictionary<Type, Row> ByClr = Rows.ToDictionary(r => r.Clr);
    private static readonly Dictionary<string, (Row Row, Name Name)> ByName = Rows
        .SelectMany(r => r.Names.Select(n => (n.Text, (r, n)))).ToDictionary(p => p.Text, p => p.Item2);

    private static readonly Row Default = ByClr[typeof(string)];

    /// <summary>The spelling a <c>CREATE TABLE</c> gives a column of this CLR type; text when the table names none.</summary>
    public static string KeywordOf(Type clrType) => RowOf(clrType).Keyword;

    /// <summary>The type a value of this CLR type is bound under; text when the table names none.</summary>
    public static OracleDbType BindTypeOf(Type clrType) => RowOf(clrType).Db;

    /// <summary>
    /// The CLR type of a column a target reports by this <c>DATA_TYPE</c> (what follows its first parenthesis ignored), a string
    /// when the table names none.
    /// </summary>
    public static Type ClrOf(string providerType)
    {
        var parenIndex = providerType.IndexOf('(');
        var baseType = parenIndex > 0 ? providerType[..parenIndex].Trim() : providerType.Trim();
        return ByName.TryGetValue(baseType.ToUpperInvariant(), out var found) ? found.Row.Clr : Default.Clr;
    }

    /// <summary>
    /// The type a value is bound under for a target column of this native type (every parenthesised precision dropped, so a
    /// <c>TIMESTAMP(6) WITH TIME ZONE</c> keeps its zone), or null when the table names none.
    /// </summary>
    public static OracleDbType? BindTypeOfNative(string nativeType)
    {
        var baseType = Parenthesised().Replace(nativeType, "").Trim();
        return ByName.TryGetValue(baseType.ToUpperInvariant(), out var found) ? found.Name.Bind : null;
    }

    /// <summary>
    /// The native type of a target column rebuilt from the parts its dictionary view reports: the name, with its length or
    /// precision where the name takes one.
    /// </summary>
    public static string NativeTypeOf(string dataType, int? dataLength, int? precision, int? scale, int? charLength)
    {
        var upper = dataType.ToUpperInvariant();
        if (!ByName.TryGetValue(upper, out var found)) return upper;

        return found.Name.Spelling switch
        {
            Shape.CharLength when charLength.HasValue => $"{upper}({charLength})",
            Shape.ByteLength when dataLength.HasValue => $"{upper}({dataLength})",
            Shape.PrecisionScale when precision.HasValue && scale.HasValue && scale > 0 => $"{upper}({precision},{scale})",
            Shape.PrecisionScale when precision.HasValue => $"{upper}({precision})",
            _ => upper
        };
    }

    /// <summary>The way out of a time of day, which the table has no row for: Oracle has no such type, and INTERVAL is a duration.</summary>
    public static IReadOnlyList<IArrowType>? Refusal(Field field)
        => field.DataType is Time32Type or Time64Type && !ByClr.ContainsKey(ArrowTypeMapper.GetClrType(field.DataType))
            ? [StringType.Default]
            : null;

    private static Row RowOf(Type clrType) => ByClr.GetValueOrDefault(Nullable.GetUnderlyingType(clrType) ?? clrType, Default);

    [GeneratedRegex(@"\s*\([^)]*\)")]
    private static partial Regex Parenthesised();
}
