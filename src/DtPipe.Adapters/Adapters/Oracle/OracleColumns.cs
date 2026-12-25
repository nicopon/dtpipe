using System.Text;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Oracle.ManagedDataAccess.Client;

namespace DtPipe.Adapters.Oracle;

/// <summary>
/// The correspondence between Oracle column types and dtpipe's columns, in both directions, and the one place an Oracle
/// type is declared. A column's Arrow field reaches a row through the CLR type the engine derives from it
/// (<see cref="ArrowTypeMapper.GetClrTypeFromField"/>). The table answers the type a <c>CREATE TABLE</c> spells,
/// the CLR type and the bind type of a column the target reports, the length and precision a target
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
    /// target column is of this name; <see cref="Spelling"/> how its length or precision is spelled.
    /// </summary>
    internal readonly record struct Name(string Text, OracleDbType Bind, Shape Spelling = Shape.Bare);

    /// <summary>
    /// One Oracle type. <see cref="Keyword"/> is what a <c>CREATE TABLE</c> spells for the CLR type,
    /// <see cref="Names"/> the names a target's column reports that read as this CLR type.
    /// </summary>
    internal sealed record Row(string Keyword, Type Clr, params Name[] Names);

    private static readonly Row[] Rows =
    [
        // NUMBER(p) is Oracle's only integer type: every width, signed or not, is one.
        new("NUMBER(10)", typeof(int), new Name("INTEGER", OracleDbType.Decimal)),
        new("NUMBER(19)", typeof(long)),
        new("NUMBER(5)", typeof(short)),
        new("NUMBER(3)", typeof(byte)),
        new("NUMBER(3)", typeof(sbyte)),
        new("NUMBER(5)", typeof(ushort)),
        new("NUMBER(10)", typeof(uint)),
        new("NUMBER(20)", typeof(ulong)),
        new("DATE", typeof(DateOnly)),
        new("NUMBER(1)", typeof(bool)),
        new("FLOAT", typeof(float), new Name("BINARY_FLOAT", OracleDbType.BinaryFloat)),
        new("FLOAT", typeof(double),
            new Name("FLOAT", OracleDbType.BinaryDouble), new Name("BINARY_DOUBLE", OracleDbType.BinaryDouble)),
        new(Number.Undeclared, typeof(decimal),
            new Name("NUMBER", OracleDbType.Decimal, Shape.PrecisionScale)),
        new("TIMESTAMP", typeof(DateTime),
            new Name("DATE", OracleDbType.Date), new Name("TIMESTAMP", OracleDbType.TimeStamp)),
        new("TIMESTAMP WITH TIME ZONE", typeof(DateTimeOffset),
            new Name("TIMESTAMP WITH TIME ZONE", OracleDbType.TimeStampTZ),
            new Name("TIMESTAMP WITH LOCAL TIME ZONE", OracleDbType.TimeStampLTZ)),
        new("RAW(16)", typeof(Guid)),
        new("BLOB", typeof(byte[]),
            new Name("RAW", OracleDbType.Raw, Shape.ByteLength), new Name("BLOB", OracleDbType.Blob)),
        new("VARCHAR2(4000)", typeof(string),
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
    /// What a cell of a column a target reports by this name is. An <c>INTEGER</c> and a <c>NUMBER(*,s)</c> report a scale and no
    /// precision, which is then the widest; a scale past the precision keeps as many decimals.
    /// </summary>
    public static Field FieldOf(string name, string providerType, int? precision, int? scale, bool nullable)
        => scale is int decimals and >= 0
            ? TargetField.Of(name, ClrOf(providerType), Math.Max(precision ?? Number.MaxPrecision, decimals), decimals, nullable)
            : TargetField.Of(name, ClrOf(providerType), precision, scale, nullable);

    /// <summary>
    /// What a column does to a value of its type, where Oracle changes one without a word, or null: a <c>NUMBER</c> of a negative
    /// scale rounds left of the point, and the bulk load (<paramref name="bulk"/>) cuts a text or bytes longer than the column.
    /// </summary>
    public static Func<object, object>? KeepOf(string column, TargetColumnInfo target, bool bulk)
    {
        if (target.Scale is < 0 and var scale && ClrOf(target.NativeType) == typeof(decimal))
        {
            var step = 1m;
            for (var i = scale; i < 0 && step < 1e27m; i++) step *= 10m;
            return v => v is not decimal number || number % step == 0
                ? v
                : throw new ValueNotKeptException(
                    $"Column '{column}' is {target.NativeType}, which keeps multiples of {step}, and the source sends a number between two, " +
                    "which the writer does not round: round it in the query.");
        }

        if (!bulk || !ByName.TryGetValue(BareName(target.NativeType), out var found) || found.Name.Spelling is not (Shape.CharLength or Shape.ByteLength)) return null;
        var characters = found.Name.Spelling == Shape.CharLength ? target.MaxLength : null;
        return v => (v is string text && (text.Length > characters || Encoding.UTF8.GetByteCount(text) > target.MaxBytes))
                || (v is byte[] bytes && bytes.Length > target.MaxBytes)
            ? throw new ValueNotKeptException(
                $"Column '{column}' is {target.NativeType} and the source sends a longer value, which the bulk load would cut: " +
                "write it to a wider column.")
            : v;
    }

    /// <summary>
    /// Whether the length in bytes the dictionary reports of a column of this <c>DATA_TYPE</c> binds it: a RAW, and a text of the
    /// database's character set when that set takes more than a byte for some characters. A set of one byte a character is
    /// named by its bits, then its own name (<c>WE8ISO8859P1</c>); a text of another is counted in UTF-8, which takes as many
    /// bytes or more.
    /// </summary>
    public static bool CountsBytes(string dataType, string characterSet)
        => dataType is "RAW" || (dataType is "VARCHAR2" or "CHAR" && !SingleByteSet().IsMatch(characterSet));

    /// <summary>
    /// The type a value is bound under for a target column of this native type (every parenthesised precision dropped, so a
    /// <c>TIMESTAMP(6) WITH TIME ZONE</c> keeps its zone), text when the table names none.
    /// </summary>
    public static OracleDbType BindTypeOf(string nativeType)
        => ByName.TryGetValue(BareName(nativeType), out var found) ? found.Name.Bind : OracleDbType.Varchar2;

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

    [GeneratedRegex("^[A-Z]+[78][A-Z]")]
    private static partial Regex SingleByteSet();

    private static string BareName(string nativeType) => Parenthesised().Replace(nativeType, "").Trim().ToUpperInvariant();
}
